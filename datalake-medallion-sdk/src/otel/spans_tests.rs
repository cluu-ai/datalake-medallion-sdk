use super::common::Column;
use super::spans::COLUMNS as SPAN_COLUMNS;
use super::*;
use crate::contracts::ContractRegistry;
use arrow::array::{Array, AsArray};
use arrow::datatypes::{Float64Type, Int64Type};
use proptest::prelude::*;

/// Three tenants: on the resource, on the span, and none (events and links
/// carry a tenant attribute that must not decide).
fn request() -> Value {
    json!({"resourceSpans": [
        {"resource": {"attributes": [
            {"key": "service.name", "value": {"stringValue": "api"}},
            {"key": "tenant.id", "value": {"stringValue": "acme-001"}}]},
         "scopeSpans": [{"scope": {"name": "fastapi", "version": "0.1"}, "spans": [
            {"traceId": "5B8EFFF798038103D269B633813FC60C", "spanId": "EEE19B7EC3C1B174",
             "parentSpanId": "", "traceState": "rojo=00f067aa0ba902b7", "flags": 769,
             "name": "GET /scans", "kind": 2,
             "startTimeUnixNano": "1772359200000000000", "endTimeUnixNano": "1772359200012345678",
             "attributes": [{"key": "http.route", "value": {"stringValue": "/scans"}},
                            {"key": "http.status_code", "value": {"intValue": "500"}}],
             "droppedAttributesCount": 2,
             "events": [{"timeUnixNano": "1772359200005000000", "name": "exception",
                         "attributes": [{"key": "exception.type", "value": {"stringValue": "ValueError"}}]}],
             "links": [{"traceId": "0102030405060708090a0b0c0d0e0f10", "spanId": "a1a2a3a4a5a6a7a8",
                        "attributes": [{"key": "tenant.id", "value": {"stringValue": "beta-002"}}],
                        "flags": 1}],
             "status": {"message": "boom", "code": 2}},
            {"traceId": "5b8efff798038103d269b633813fc60c", "spanId": "1111111111111111",
             "parentSpanId": "eee19b7ec3c1b174", "name": "SELECT", "kind": "SPAN_KIND_CLIENT",
             "startTimeUnixNano": "1772359200001000000", "endTimeUnixNano": "1772359200002000000",
             "status": {"code": "STATUS_CODE_OK"}}]}]},
        {"resource": {}, "scope_spans": [{"spans": [
            {"trace_id": "00000000000000000000000000000000", "span_id": "2222222222222222",
             "name": "job", "kind": 9,
             "start_time_unix_nano": "1772359201000000000", "end_time_unix_nano": "1772359200000000000",
             "attributes": [{"key": "tenant.id", "value": {"stringValue": "beta-002"}}]},
            {"spanId": "3333333333333333", "startTimeUnixNano": "1772359202000000000",
             "droppedEventsCount": 1, "droppedLinksCount": "3",
             "events": [{"attributes": [{"key": "tenant.id", "value": {"stringValue": "beta-002"}}],
                         "droppedAttributesCount": 4}],
             "links": [{"attributes": [{"key": "tenant.id", "value": {"stringValue": "beta-002"}}]}]}]}]}
    ]})
}

fn protobuf(json: &Value) -> Vec<u8> {
    transcode::spans_request(json)
}

fn gzip(data: &[u8]) -> Vec<u8> {
    let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    encoder.write_all(data).unwrap();
    encoder.finish().unwrap()
}

fn zstd(data: &[u8]) -> Vec<u8> {
    zstd::encode_all(data, 3).unwrap()
}

fn flatten(body: &[u8]) -> Result<Vec<TenantSpans>, DatalakeError> {
    flatten_spans(body, &OtlpOptions::default())
}

fn texts(batch: &RecordBatch, name: &str) -> Vec<Option<String>> {
    batch
        .column_by_name(name)
        .unwrap()
        .as_string::<i32>()
        .iter()
        .map(|v| v.map(str::to_owned))
        .collect()
}

fn ints(batch: &RecordBatch, name: &str) -> Vec<Option<i64>> {
    let array = batch
        .column_by_name(name)
        .unwrap()
        .as_primitive::<Int64Type>();
    (0..array.len())
        .map(|i| array.is_valid(i).then(|| array.value(i)))
        .collect()
}

fn floats(batch: &RecordBatch, name: &str) -> Vec<Option<f64>> {
    let array = batch
        .column_by_name(name)
        .unwrap()
        .as_primitive::<Float64Type>();
    (0..array.len())
        .map(|i| array.is_valid(i).then(|| array.value(i)))
        .collect()
}

fn some(values: &[&str]) -> Vec<Option<String>> {
    values.iter().map(|v| Some((*v).to_owned())).collect()
}

fn same(a: &[TenantSpans], b: &[TenantSpans]) {
    assert_eq!(a.len(), b.len());
    for (a, b) in a.iter().zip(b) {
        assert_eq!(a.tenant, b.tenant);
        for (name, _) in SPAN_COLUMNS {
            assert_eq!(
                a.batch.column_by_name(name).unwrap().as_ref(),
                b.batch.column_by_name(name).unwrap().as_ref(),
                "column {name} of tenant {:?}",
                a.tenant
            );
        }
    }
}

#[test]
fn spans_are_flattened_by_tenant() {
    let groups = flatten(request().to_string().as_bytes()).unwrap();
    let tenants: Vec<_> = groups.iter().map(|g| g.tenant.as_deref()).collect();
    assert_eq!(tenants, [None, Some("acme-001"), Some("beta-002")]);

    let acme = &groups[1].batch;
    assert_eq!(
        texts(acme, "start_time"),
        some(&["2026-03-01T10:00:00.000000Z", "2026-03-01T10:00:00.001000Z"])
    );
    assert_eq!(
        texts(acme, "end_time"),
        some(&["2026-03-01T10:00:00.012345Z", "2026-03-01T10:00:00.002000Z"])
    );
    assert_eq!(floats(acme, "duration_ms"), [Some(12.345_678), Some(1.0)]);
    assert_eq!(
        texts(acme, "trace_id"),
        some(&[
            "5b8efff798038103d269b633813fc60c",
            "5b8efff798038103d269b633813fc60c"
        ])
    );
    assert_eq!(
        texts(acme, "span_id"),
        some(&["eee19b7ec3c1b174", "1111111111111111"])
    );
    assert_eq!(
        texts(acme, "parent_span_id"),
        [None, Some("eee19b7ec3c1b174".into())]
    );
    assert_eq!(
        texts(acme, "trace_state"),
        [Some("rojo=00f067aa0ba902b7".into()), None]
    );
    assert_eq!(ints(acme, "flags"), [Some(769), None]);
    assert_eq!(texts(acme, "name"), some(&["GET /scans", "SELECT"]));
    assert_eq!(texts(acme, "kind"), some(&["SERVER", "CLIENT"]));
    assert_eq!(texts(acme, "status_code"), some(&["ERROR", "OK"]));
    assert_eq!(texts(acme, "status_message"), [Some("boom".into()), None]);
    assert_eq!(texts(acme, "service_name"), some(&["api", "api"]));
    assert_eq!(texts(acme, "scope_name"), some(&["fastapi", "fastapi"]));
    assert_eq!(texts(acme, "scope_version"), some(&["0.1", "0.1"]));
    assert_eq!(
        texts(acme, "attributes"),
        [
            Some(
                r#"{"http.route":"/scans","http.status_code":500,"otel.dropped_attributes_count":2}"#
                    .into()
            ),
            None
        ]
    );
    assert_eq!(
        texts(acme, "resource_attributes"),
        some(&[
            r#"{"service.name":"api","tenant.id":"acme-001"}"#,
            r#"{"service.name":"api","tenant.id":"acme-001"}"#
        ])
    );
    assert_eq!(
        texts(acme, "events"),
        [
            Some(
                r#"[{"time":"2026-03-01T10:00:00.005000Z","name":"exception","attributes":{"exception.type":"ValueError"}}]"#
                    .into()
            ),
            None
        ]
    );
    assert_eq!(
        texts(acme, "links"),
        [
            Some(
                r#"[{"trace_id":"0102030405060708090a0b0c0d0e0f10","span_id":"a1a2a3a4a5a6a7a8","trace_state":null,"flags":1,"attributes":{"tenant.id":"beta-002"}}]"#
                    .into()
            ),
            None
        ]
    );
}

#[test]
fn unset_values_are_null_and_unknown_enums_kept() {
    let groups = flatten(request().to_string().as_bytes()).unwrap();
    let beta = &groups[2].batch;
    assert_eq!(texts(beta, "trace_id"), [None], "an all-zero id is invalid");
    assert_eq!(texts(beta, "kind"), [Some("9".into())]);
    assert_eq!(texts(beta, "status_code"), [None]);
    assert_eq!(
        floats(beta, "duration_ms"),
        [None],
        "an end before the start has no duration"
    );
    assert_eq!(
        texts(beta, "attributes"),
        [Some(r#"{"tenant.id":"beta-002"}"#.into())]
    );

    let none = &groups[0].batch;
    assert_eq!(texts(none, "end_time"), [None]);
    assert_eq!(floats(none, "duration_ms"), [None]);
    assert_eq!(texts(none, "name"), [None]);
    assert_eq!(texts(none, "kind"), [None]);
    assert_eq!(texts(none, "resource_attributes"), [None]);
    assert_eq!(
        texts(none, "attributes"),
        [Some(
            r#"{"otel.dropped_events_count":1,"otel.dropped_links_count":3}"#.into()
        )]
    );
    assert_eq!(
        texts(none, "events"),
        [Some(
            r#"[{"time":null,"name":null,"attributes":{"tenant.id":"beta-002","otel.dropped_attributes_count":4}}]"#
                .into()
        )]
    );
    assert_eq!(
        texts(none, "links"),
        [Some(
            r#"[{"trace_id":null,"span_id":null,"trace_state":null,"flags":null,"attributes":{"tenant.id":"beta-002"}}]"#
                .into()
        )]
    );
}

#[test]
fn protobuf_and_json_give_the_same_rows() {
    let json = request();
    let from_json = flatten(json.to_string().as_bytes()).unwrap();
    let pb = protobuf(&json);
    for body in [
        pb.clone(),
        gzip(&pb),
        zstd(&pb),
        zstd(json.to_string().as_bytes()),
    ] {
        same(&from_json, &flatten(&body).unwrap());
    }
}

#[test]
fn malformed_requests_name_the_traces_signal() {
    let not_object = flatten_spans(
        b"[1]",
        &OtlpOptions::default().with_encoding(OtlpEncoding::Json),
    )
    .unwrap_err()
    .to_string();
    assert!(
        not_object.contains("OTLP traces request must be a JSON object"),
        "{not_object}"
    );
    let truncated = flatten(&protobuf(&request())[..40])
        .unwrap_err()
        .to_string();
    assert!(
        truncated.contains("OTLP traces request is not valid OTLP/protobuf"),
        "{truncated}"
    );
    let deep = (0..=MAX_VALUE_DEPTH).fold(
        json!({"stringValue": "x"}),
        |inner, _| json!({"arrayValue": {"values": [inner]}}),
    );
    let body = json!({"resourceSpans": [{"scopeSpans": [{"spans": [
        {"attributes": [{"key": "deep", "value": deep}]}]}]}]});
    let error = flatten(body.to_string().as_bytes())
        .unwrap_err()
        .to_string();
    assert!(
        error.contains("OTLP traces request nests values deeper"),
        "{error}"
    );
    assert!(flatten(b"{}").unwrap().is_empty());
    assert!(flatten(b"").unwrap().is_empty());
}

#[test]
fn several_requests_merge_by_tenant() {
    let json = request().to_string();
    let pb = protobuf(&request());
    let bodies: [&[u8]; 3] = [json.as_bytes(), b"\x0b", &pb];
    let out = flatten_spans_many(&bodies, &OtlpOptions::default()).unwrap();
    let rows: Vec<_> = out.tenants.iter().map(|g| g.batch.num_rows()).collect();
    assert_eq!(rows, [2, 4, 2]);
    assert!(out.tenants.iter().all(|g| g.sources == [0, 2]));
    assert_eq!(out.malformed.len(), 1);
    assert_eq!(out.malformed[0].0, 1);
}

#[test]
fn contract_matches_the_columns() {
    let contract = spans_contract("otel", "spans", "1.0.0", "zstd", true);
    let properties = contract["properties"].as_object().unwrap();
    let names: Vec<_> = SPAN_COLUMNS.iter().map(|(n, _)| *n).collect();
    assert_eq!(properties.len(), names.len());
    for (name, column) in SPAN_COLUMNS {
        let property = &properties[*name];
        let expected = match column {
            Column::Float => "number",
            Column::Int => "integer",
            Column::Time | Column::Text | Column::Json => "string",
        };
        assert_eq!(property["type"], expected, "{name}");
    }
    assert_eq!(properties["parent_span_id"]["pattern"], "^[0-9a-f]{16}$");
    assert_eq!(contract["required"], json!(["start_time"]));
    assert_eq!(contract["x-dl-partition_by"], "start_time");
    let mut registry = ContractRegistry::default();
    registry.register(&contract).unwrap();
    assert!(
        registry
            .get("otel/spans/1.0.0")
            .unwrap()
            .columnar()
            .is_some(),
        "the contract keeps the columnar path"
    );
}

#[tokio::test]
async fn flattened_spans_ingest_with_typed_times() {
    use crate::pipeline::{BronzePipeline, IngestRequest, PipelineConfig, RecordSource};
    use crate::storage::InMemoryStorage;
    use crate::tenant::{TenantId, TenantProfile};
    use arrow::datatypes::TimeUnit;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

    let mut registry = ContractRegistry::default();
    registry
        .register(&spans_contract("otel", "spans", "1.0.0", "zstd", false))
        .unwrap();
    let storage = InMemoryStorage::new();
    let config = PipelineConfig {
        max_future_skew: None,
        ..PipelineConfig::default()
    };
    let pipeline =
        BronzePipeline::new(Arc::new(registry), Arc::new(storage.clone()), config).unwrap();
    let groups = flatten(&zstd(&protobuf(&request()))).unwrap();
    let acme = groups
        .into_iter()
        .find(|g| g.tenant.as_deref() == Some("acme-001"))
        .unwrap();
    let tenant = Arc::new(
        TenantProfile::for_bucket(TenantId::new("acme-001").unwrap(), "lake")
            .unwrap()
            .build()
            .unwrap(),
    );
    let report = pipeline
        .ingest(IngestRequest::new(
            tenant,
            "otel/spans/1.0.0",
            RecordSource::Arrow(vec![acme.batch]),
        ))
        .await
        .unwrap();
    assert_eq!((report.records_ok, report.records_quarantined), (2, 0));
    let uri = report.data_uri.unwrap();
    let body = storage
        .get(uri.strip_prefix("s3://").unwrap())
        .unwrap()
        .body;
    let stored = ParquetRecordBatchReaderBuilder::try_new(body)
        .unwrap()
        .build()
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    for name in ["start_time", "end_time"] {
        assert_eq!(
            stored.column_by_name(name).unwrap().data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            "{name}"
        );
    }
    assert_eq!(
        stored.column_by_name("duration_ms").unwrap().data_type(),
        &DataType::Float64
    );
}

static PROTOBUF: std::sync::LazyLock<Vec<u8>> = std::sync::LazyLock::new(|| protobuf(&request()));

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    /// Edited requests (bytes overwritten, inserted or cut) are read or
    /// rejected, never a panic.
    #[test]
    fn edited_requests_never_panic(
        edits in proptest::collection::vec((any::<usize>(), any::<u8>(), 0u8..3), 1..8),
        json in any::<bool>(),
        compress in 0u8..3,
    ) {
        let mut body = if json {
            request().to_string().into_bytes()
        } else {
            PROTOBUF.clone()
        };
        for (at, byte, op) in edits {
            let at = at % (body.len() + 1);
            match op {
                0 if at < body.len() => body[at] = byte,
                1 => body.insert(at, byte),
                _ => body.truncate(at),
            }
        }
        let body = match compress {
            1 => gzip(&body),
            2 => zstd(&body),
            _ => body,
        };
        let _ = flatten(&body);
    }
}
