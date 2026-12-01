//! OpenTelemetry logs: `ExportLogsServiceRequest` (OTLP/protobuf) and its
//! OTLP/JSON mapping, flattened into one row per log record.

use std::borrow::Cow;

use serde::Deserialize;
use serde_json::Value;

use super::common::{
    as_text, attributes_json, contract, first_non_blank, flatten_many, flatten_request, hex_id,
    int, malformed, nanos, non_empty, push_any, string_attribute, time_text, AnyValue, Attributes,
    Column, Columns, FlattenedRequests, Groups, Int, KeyValue, Nanos, Origin, OtlpEncoding,
    OtlpOptions, Scope, TenantBatch, REQUEST,
};
use super::protobuf::{
    self, any, bytes, fixed32, fixed64, push_entry, read_resource, read_scope, string,
    string_value, varint, Any, Fields,
};
use crate::error::DatalakeError;

/// Log records of one tenant.
pub type TenantLogs = TenantBatch;

/// Name of the signal in messages about a request's content.
const NAME: &str = "OTLP logs request";

/// Columns of a flattened log record, in order. The contract and the
/// flattener both come from this list.
pub(super) const COLUMNS: Columns = &[
    ("timestamp", Column::Time),
    ("observed_timestamp", Column::Time),
    ("severity_number", Column::Int),
    ("severity_text", Column::Text),
    ("body", Column::Text),
    ("attributes", Column::Json),
    ("trace_id", Column::Text),
    ("span_id", Column::Text),
    ("flags", Column::Int),
    ("event_name", Column::Text),
    ("service_name", Column::Text),
    ("scope_name", Column::Text),
    ("scope_version", Column::Text),
    ("resource_attributes", Column::Json),
];

// Positions of the text and integer builders, in [`COLUMNS`] order.
const T_TIME: usize = 0;
const T_OBSERVED: usize = 1;
const T_SEVERITY: usize = 2;
const T_BODY: usize = 3;
const T_ATTRIBUTES: usize = 4;
const T_TRACE: usize = 5;
const T_SPAN: usize = 6;
const T_EVENT: usize = 7;
const T_SERVICE: usize = 8;
const T_SCOPE_NAME: usize = 9;
const T_SCOPE_VERSION: usize = 10;
const T_RESOURCE: usize = 11;
const I_SEVERITY: usize = 0;
const I_FLAGS: usize = 1;

/// JSON Schema contract for flattened `OpenTelemetry` logs: event time typed as a
/// timestamp, zstd unless `compression` says otherwise, and event-day
/// partitions only when `partition_by_event_time` (see the README guidance).
#[must_use]
pub fn logs_contract(
    domain: &str,
    datatype: &str,
    schema_version: &str,
    compression: &str,
    partition_by_event_time: bool,
) -> Value {
    contract(
        COLUMNS,
        "timestamp",
        domain,
        datatype,
        schema_version,
        compression,
        partition_by_event_time,
    )
}

/// One log record as read from either encoding; zero and empty mean unset.
#[derive(Default)]
struct Record<'a> {
    time: u64,
    observed: u64,
    severity_number: i64,
    severity_text: &'a str,
    /// Text, or JSON text for structured bodies.
    body: Option<&'a str>,
    /// Attributes as JSON text.
    attributes: Option<&'a str>,
    /// Lowercase hex.
    trace_id: Option<&'a str>,
    span_id: Option<&'a str>,
    flags: i64,
    event_name: &'a str,
}

/// Rows of a request by tenant, with the buffers of the record times.
struct LogGroups {
    groups: Groups,
    time: String,
    observed: String,
}

impl LogGroups {
    fn new() -> Self {
        Self {
            groups: Groups::new(COLUMNS),
            time: String::new(),
            observed: String::new(),
        }
    }

    fn push(&mut self, tenant: Option<&str>, origin: &Origin<'_>, record: &Record<'_>) {
        let rows = self.groups.rows(tenant);
        let has_observed = time_text(&mut self.observed, record.observed);
        // The record's time, or when it was observed if unset.
        if time_text(&mut self.time, record.time) {
            rows.text[T_TIME].append_value(&self.time);
        } else if has_observed {
            rows.text[T_TIME].append_value(&self.observed);
        } else {
            rows.text[T_TIME].append_null();
        }
        rows.text[T_OBSERVED].append_option(has_observed.then_some(self.observed.as_str()));
        rows.text[T_SEVERITY].append_option(non_empty(record.severity_text));
        rows.text[T_BODY].append_option(record.body);
        rows.text[T_ATTRIBUTES].append_option(record.attributes);
        rows.text[T_TRACE].append_option(record.trace_id);
        rows.text[T_SPAN].append_option(record.span_id);
        rows.text[T_EVENT].append_option(non_empty(record.event_name));
        rows.text[T_SERVICE].append_option(origin.service);
        rows.text[T_SCOPE_NAME].append_option(origin.scope_name);
        rows.text[T_SCOPE_VERSION].append_option(origin.scope_version);
        rows.text[T_RESOURCE].append_option(origin.resource);
        rows.ints[I_SEVERITY]
            .append_option((record.severity_number != 0).then_some(record.severity_number));
        rows.ints[I_FLAGS].append_option((record.flags != 0).then_some(record.flags));
    }
}

#[derive(Deserialize, Default)]
struct Request<'a> {
    #[serde(borrow, default, rename = "resourceLogs", alias = "resource_logs")]
    resource_logs: Vec<ResourceLogs<'a>>,
}

#[derive(Deserialize, Default)]
struct ResourceLogs<'a> {
    #[serde(borrow, default)]
    resource: Option<Attributes<'a>>,
    #[serde(borrow, default, rename = "scopeLogs", alias = "scope_logs")]
    scope_logs: Vec<ScopeLogs<'a>>,
}

#[derive(Deserialize, Default)]
struct ScopeLogs<'a> {
    #[serde(borrow, default)]
    scope: Option<Scope<'a>>,
    #[serde(borrow, default, rename = "logRecords", alias = "log_records")]
    log_records: Vec<LogRecord<'a>>,
}

#[derive(Deserialize, Default)]
struct LogRecord<'a> {
    #[serde(default, rename = "timeUnixNano", alias = "time_unix_nano")]
    time: Option<Nanos>,
    #[serde(
        default,
        rename = "observedTimeUnixNano",
        alias = "observed_time_unix_nano"
    )]
    observed: Option<Nanos>,
    #[serde(default, rename = "severityNumber", alias = "severity_number")]
    severity_number: Option<Int>,
    #[serde(borrow, default, rename = "severityText", alias = "severity_text")]
    severity_text: Option<Cow<'a, str>>,
    #[serde(borrow, default)]
    body: Option<AnyValue<'a>>,
    #[serde(borrow, default)]
    attributes: Vec<KeyValue<'a>>,
    #[serde(borrow, default, rename = "traceId", alias = "trace_id")]
    trace_id: Option<Cow<'a, str>>,
    #[serde(borrow, default, rename = "spanId", alias = "span_id")]
    span_id: Option<Cow<'a, str>>,
    #[serde(default)]
    flags: Option<Int>,
    #[serde(borrow, default, rename = "eventName", alias = "event_name")]
    event_name: Option<Cow<'a, str>>,
}

/// Reads an OTLP/JSON request into `groups`.
fn read_json(
    body: &[u8],
    tenant_attribute: &str,
    groups: &mut LogGroups,
) -> Result<(), DatalakeError> {
    if first_non_blank(body) != Some(b'{') {
        return Err(malformed(format!("{REQUEST} must be a JSON object")));
    }
    let request: Request<'_> = serde_json::from_slice(body)
        .map_err(|e| malformed(format!("{REQUEST} is not valid OTLP/JSON: {e}")))?;
    let (mut trace, mut span) = (String::new(), String::new());
    let (mut json, mut resource_json, mut body_json) = (Vec::new(), Vec::new(), Vec::new());
    for resource_logs in &request.resource_logs {
        let resource: &[KeyValue<'_>] = resource_logs
            .resource
            .as_ref()
            .map_or(&[], |r| r.attributes.as_slice());
        let resource_tenant = string_attribute(resource, tenant_attribute);
        let has_resource = attributes_json(&mut resource_json, resource)?;
        for scope_logs in &resource_logs.scope_logs {
            let scope = scope_logs.scope.as_ref();
            let origin = Origin {
                service: string_attribute(resource, "service.name"),
                resource: has_resource.then(|| as_text(&resource_json)),
                scope_name: scope.and_then(|s| s.name.as_deref()).and_then(non_empty),
                scope_version: scope.and_then(|s| s.version.as_deref()).and_then(non_empty),
            };
            for log in &scope_logs.log_records {
                let tenant =
                    resource_tenant.or_else(|| string_attribute(&log.attributes, tenant_attribute));
                let body = match &log.body {
                    Some(b) if b.string.is_some() => b.string.as_deref(),
                    Some(b) => {
                        body_json.clear();
                        push_any(&mut body_json, b, 1)?;
                        let text = as_text(&body_json);
                        (text != "null").then_some(text)
                    }
                    None => None,
                };
                let has_attributes = attributes_json(&mut json, &log.attributes)?;
                let record = Record {
                    time: nanos(log.time),
                    observed: nanos(log.observed),
                    severity_number: int(log.severity_number),
                    severity_text: log.severity_text.as_deref().unwrap_or_default(),
                    body,
                    attributes: has_attributes.then(|| as_text(&json)),
                    trace_id: hex_id(log.trace_id.as_deref(), &mut trace),
                    span_id: hex_id(log.span_id.as_deref(), &mut span),
                    flags: int(log.flags),
                    event_name: log.event_name.as_deref().unwrap_or_default(),
                };
                groups.push(tenant, &origin, &record);
            }
        }
    }
    Ok(())
}

/// Buffers reused across records.
#[derive(Default)]
struct Scratch {
    resource: Vec<u8>,
    attributes: Vec<u8>,
    body: Vec<u8>,
    trace: String,
    span: String,
}

/// Reads an `ExportLogsServiceRequest` into `groups`.
fn read_protobuf(
    data: &[u8],
    tenant_attribute: &str,
    groups: &mut LogGroups,
) -> Result<(), DatalakeError> {
    let mut scratch = Scratch::default();
    let mut fields = Fields::new(data);
    while let Some((number, value)) = fields.next()? {
        if number == 1 {
            let resource_logs = bytes(value, "ExportLogsServiceRequest.resource_logs")?;
            read_resource_logs(resource_logs, tenant_attribute, groups, &mut scratch)?;
        }
    }
    Ok(())
}

fn read_resource_logs(
    data: &[u8],
    tenant_attribute: &str,
    groups: &mut LogGroups,
    scratch: &mut Scratch,
) -> Result<(), DatalakeError> {
    // Encoders write the resource first, but fields may come in any order.
    let mut resource: &[u8] = &[];
    let mut fields = Fields::new(data);
    while let Some((number, value)) = fields.next()? {
        if number == 1 {
            resource = bytes(value, "ResourceLogs.resource")?;
        }
    }
    let Scratch {
        resource: resource_json,
        attributes,
        body,
        trace,
        span,
    } = scratch;
    let (resource_tenant, service) = read_resource(resource, tenant_attribute, resource_json)?;
    let mut scope_logs = Fields::new(data);
    while let Some((number, value)) = scope_logs.next()? {
        if number != 2 {
            continue;
        }
        let data = bytes(value, "ResourceLogs.scope_logs")?;
        let mut scope: &[u8] = &[];
        let mut fields = Fields::new(data);
        while let Some((number, value)) = fields.next()? {
            if number == 1 {
                scope = bytes(value, "ScopeLogs.scope")?;
            }
        }
        let (name, version) = read_scope(scope)?;
        let origin = Origin {
            service,
            resource: non_empty(as_text(resource_json)),
            scope_name: non_empty(name),
            scope_version: non_empty(version),
        };
        let mut records = Fields::new(data);
        while let Some((number, value)) = records.next()? {
            if number != 2 {
                continue;
            }
            let record = bytes(value, "ScopeLogs.log_records")?;
            let mut buffers = RecordBuffers {
                attributes: &mut *attributes,
                body: &mut *body,
                trace: &mut *trace,
                span: &mut *span,
            };
            read_record(
                record,
                tenant_attribute,
                resource_tenant,
                &origin,
                groups,
                &mut buffers,
            )?;
        }
    }
    Ok(())
}

struct RecordBuffers<'s> {
    attributes: &'s mut Vec<u8>,
    body: &'s mut Vec<u8>,
    trace: &'s mut String,
    span: &'s mut String,
}

fn read_record(
    data: &[u8],
    tenant_attribute: &str,
    resource_tenant: Option<&str>,
    origin: &Origin<'_>,
    groups: &mut LogGroups,
    buffers: &mut RecordBuffers<'_>,
) -> Result<(), DatalakeError> {
    let mut record = Record::default();
    let (mut body, mut trace, mut span): (Option<&[u8]>, &[u8], &[u8]) = (None, &[], &[]);
    let mut record_tenant = None;
    let attributes = &mut *buffers.attributes;
    attributes.clear();
    let mut fields = Fields::new(data);
    while let Some((number, value)) = fields.next()? {
        match number {
            1 => record.time = fixed64(value, "LogRecord.time_unix_nano")?,
            2 => {
                record.severity_number = varint(value, "LogRecord.severity_number")?.cast_signed();
            }
            3 => record.severity_text = string(value, "LogRecord.severity_text")?,
            5 => body = Some(bytes(value, "LogRecord.body")?),
            6 => {
                attributes.push(if attributes.is_empty() { b'{' } else { b',' });
                let (key, value) =
                    push_entry(attributes, bytes(value, "LogRecord.attributes")?, 1)?;
                if record_tenant.is_none() && key == tenant_attribute {
                    record_tenant = Some(string_value(value)?);
                }
            }
            8 => record.flags = i64::from(fixed32(value, "LogRecord.flags")?),
            9 => trace = bytes(value, "LogRecord.trace_id")?,
            10 => span = bytes(value, "LogRecord.span_id")?,
            11 => record.observed = fixed64(value, "LogRecord.observed_time_unix_nano")?,
            12 => record.event_name = string(value, "LogRecord.event_name")?,
            _ => {}
        }
    }
    if !attributes.is_empty() {
        attributes.push(b'}');
    }
    record.body = match body.map(any).transpose()? {
        None | Some(Any::Null) => None,
        Some(Any::Str(s)) => Some(s),
        Some(value) => {
            buffers.body.clear();
            protobuf::push_any(buffers.body, value, 1)?;
            let text = as_text(buffers.body);
            (text != "null").then_some(text)
        }
    };
    record.attributes = non_empty(as_text(attributes));
    record.trace_id = super::common::hex_byte_id(trace, buffers.trace);
    record.span_id = super::common::hex_byte_id(span, buffers.span);
    let tenant = resource_tenant.or(record_tenant.flatten());
    groups.push(tenant, origin, &record);
    Ok(())
}

/// One request: its groups and the encoding it was read in.
fn flatten_logs_request(
    body: &[u8],
    options: &OtlpOptions,
) -> Result<(Vec<TenantLogs>, OtlpEncoding), DatalakeError> {
    flatten_request(body, options, NAME, |data, encoding| {
        let mut groups = LogGroups::new();
        if encoding == OtlpEncoding::Json {
            read_json(data, &options.tenant_attribute, &mut groups)?;
        } else {
            read_protobuf(data, &options.tenant_attribute, &mut groups)?;
        }
        groups.groups.finish()
    })
}

/// Flattens an OTLP logs export request (protobuf or JSON, optionally
/// compressed, as `options` says) into one row per log record, grouped by
/// the string value of the resource attribute `options.tenant_attribute`
/// (a record attribute of that name is used when the resource has none).
/// Groups come in tenant order, records in request order.
///
/// # Errors
///
/// [`DatalakeError::MalformedPayload`] when `body` cannot be decompressed or
/// is not a valid request in its encoding, or nests values deeper than
/// [`MAX_VALUE_DEPTH`](super::MAX_VALUE_DEPTH); [`DatalakeError::PayloadTooLarge`]
/// when it expands beyond `options.max_decompressed_bytes`.
pub fn flatten_logs(body: &[u8], options: &OtlpOptions) -> Result<Vec<TenantLogs>, DatalakeError> {
    flatten_logs_request(body, options).map(|(groups, _)| groups)
}

/// [`flatten_logs`] for an uncompressed OTLP/JSON request.
///
/// # Errors
///
/// [`DatalakeError::MalformedPayload`] when `body` is not a JSON object.
pub fn flatten_logs_json(
    body: &[u8],
    tenant_attribute: &str,
) -> Result<Vec<TenantLogs>, DatalakeError> {
    flatten_logs(body, &OtlpOptions::json(tenant_attribute))
}

/// Flattens several requests (for example the records of one queue batch;
/// each may have its own encoding and compression when `options` says
/// `Auto`) and merges their rows by tenant, in request order, so each tenant
/// is ingested once.
///
/// # Errors
///
/// [`DatalakeError::Storage`] if merging Arrow batches fails; unreadable
/// requests are reported in [`FlattenedRequests::malformed`] instead.
pub fn flatten_logs_many(
    bodies: &[&[u8]],
    options: &OtlpOptions,
) -> Result<FlattenedRequests, DatalakeError> {
    flatten_many(bodies, |body| flatten_logs_request(body, options))
}

/// [`flatten_logs_many`] for uncompressed OTLP/JSON requests.
///
/// # Errors
///
/// As [`flatten_logs_many`].
pub fn flatten_logs_json_many(
    bodies: &[&[u8]],
    tenant_attribute: &str,
) -> Result<FlattenedRequests, DatalakeError> {
    flatten_logs_many(bodies, &OtlpOptions::json(tenant_attribute))
}
