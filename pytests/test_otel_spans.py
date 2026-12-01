"""OpenTelemetry traces: OTLP requests flattened and ingested per tenant (moto S3),
and the protobuf reader checked against the reference encoder."""

from __future__ import annotations

import gzip
import json
from collections.abc import Callable
from typing import Any

import pytest
from datalake_medallion_sdk import (
    BronzeIngestionClient,
    ContractRegistry,
    MalformedPayloadError,
    TenantViolationError,
)
from datalake_medallion_sdk.otel import flatten_spans, spans_contract

from .conftest import Bucket
from .test_otel import ulid_now

pa = pytest.importorskip("pyarrow")
pytest.importorskip("opentelemetry.proto")
from google.protobuf.json_format import MessageToDict  # noqa: E402
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import (  # noqa: E402
    ExportTraceServiceRequest,
)
from opentelemetry.proto.common.v1.common_pb2 import (  # noqa: E402
    AnyValue,
    ArrayValue,
    InstrumentationScope,
    KeyValue,
    KeyValueList,
)
from opentelemetry.proto.resource.v1.resource_pb2 import Resource  # noqa: E402
from opentelemetry.proto.trace.v1.trace_pb2 import (  # noqa: E402
    ResourceSpans,
    ScopeSpans,
    Span,
    Status,
)

MakeClient = Callable[..., BronzeIngestionClient]
CONTRACT = "otel/spans/1.0.0"
NS = 1_772_359_200_000_000_000
ULID = ulid_now("9K2N4P6R8T0W2Y4A")
TRACE = bytes.fromhex("5b8efff798038103d269b633813fc60c")


def s(value: str) -> AnyValue:
    return AnyValue(string_value=value)


def kv(key: str, value: AnyValue) -> KeyValue:
    return KeyValue(key=key, value=value)


def span(i: int, *, tenant: str | None = None, root: bool = False) -> Span:
    attributes = [
        kv("http.route", s("/v1/scans")),
        kv("http.status_code", AnyValue(int_value=200 + i)),
        kv(
            "nested",
            AnyValue(
                kvlist_value=KeyValueList(
                    values=[
                        kv(
                            "list",
                            AnyValue(
                                array_value=ArrayValue(
                                    values=[AnyValue(bool_value=True), AnyValue(double_value=0.5)]
                                )
                            ),
                        )
                    ]
                )
            ),
        ),
    ]
    if tenant:
        attributes.append(kv("tenant.id", s(tenant)))
    return Span(
        trace_id=TRACE,
        span_id=(i + 1).to_bytes(8, "big"),
        parent_span_id=b"" if root else (i).to_bytes(8, "big"),
        name="GET /v1/scans" if root else f"step-{i}",
        kind=Span.SPAN_KIND_SERVER if root else Span.SPAN_KIND_INTERNAL,
        start_time_unix_nano=NS + i * 1_000_000,
        end_time_unix_nano=NS + i * 1_000_000 + 1_500_000,
        attributes=attributes,
        dropped_attributes_count=1 if i == 2 else 0,
        events=[
            Span.Event(
                time_unix_nano=NS + i * 1_000_000 + 10,
                name="retry",
                attributes=[kv("tenant.id", s("must-not-decide"))],
            )
        ],
        links=[
            Span.Link(
                trace_id=TRACE,
                span_id=(9).to_bytes(8, "big"),
                attributes=[kv("messaging.system", s("aws_sqs"))],
            )
        ],
        status=Status(
            code=Status.STATUS_CODE_ERROR if i == 1 else Status.STATUS_CODE_UNSET,
            message="boom" if i == 1 else "",
        ),
        flags=0x301,
    )


def resource(tenant: str | None, spans: list[Span]) -> ResourceSpans:
    attributes = [kv("service.name", s("api"))]
    if tenant:
        attributes.append(kv("tenant.id", s(tenant)))
    return ResourceSpans(
        resource=Resource(attributes=attributes),
        scope_spans=[
            ScopeSpans(scope=InstrumentationScope(name="fastapi", version="1.0"), spans=spans)
        ],
    )


def request() -> ExportTraceServiceRequest:
    """acme-001 on the resource; tenant-a on a span of a shared resource (a
    multi-tenant API); a span with no tenant at all."""
    return ExportTraceServiceRequest(
        resource_spans=[
            resource("acme-001", [span(0, root=True), span(1), span(2)]),
            resource(None, [span(3, tenant="tenant-a", root=True), span(4)]),
        ]
    )


def client(make_client: MakeClient) -> BronzeIngestionClient:
    return make_client(registry=ContractRegistry.from_schemas([spans_contract()]))


def as_json(message: ExportTraceServiceRequest) -> bytes:
    """The OTLP/JSON of a request: ids in hex, as the OTLP/JSON encoding
    requires (protobuf's JSON mapping writes them in base64)."""
    doc = MessageToDict(message)

    def fix(node: Any) -> None:
        if isinstance(node, dict):
            for key in ("traceId", "spanId", "parentSpanId"):
                if key in node:
                    import base64

                    node[key] = base64.b64decode(node[key]).hex()
            for value in node.values():
                fix(value)
        elif isinstance(node, list):
            for value in node:
                fix(value)

    fix(doc)
    return json.dumps(doc).encode()


def test_contract_defaults() -> None:
    c = spans_contract()
    assert (c["x-dl-domain"], c["x-dl-datatype"], c["x-dl-compression"]) == (
        "otel",
        "spans",
        "zstd",
    )
    assert c["required"] == ["start_time"] and "x-dl-partition_by" not in c
    assert spans_contract(partition_by_event_time=True)["x-dl-partition_by"] == "start_time"


def test_protobuf_and_json_give_the_same_rows() -> None:
    message = request()
    from_pb = flatten_spans(message.SerializeToString())
    from_json = flatten_spans(as_json(message))
    from_gzip = flatten_spans(gzip.compress(message.SerializeToString()))
    assert from_pb.keys() == from_json.keys() == from_gzip.keys() == {None, "acme-001", "tenant-a"}
    for tenant, batch in from_pb.items():
        assert batch.equals(from_json[tenant]), tenant
        assert batch.equals(from_gzip[tenant]), tenant


def test_span_values() -> None:
    acme = flatten_spans(request().SerializeToString())["acme-001"].to_pylist()
    root, failed, dropped = acme
    assert root["parent_span_id"] is None and root["kind"] == "SERVER"
    assert root["trace_id"] == TRACE.hex() and root["span_id"] == "0000000000000001"
    assert root["duration_ms"] == 1.5 and root["start_time"] == "2026-03-01T10:00:00.000000Z"
    assert root["status_code"] is None, "unset status is null"
    assert failed["status_code"] == "ERROR" and failed["status_message"] == "boom"
    assert failed["kind"] == "INTERNAL" and failed["flags"] == 0x301
    assert json.loads(root["attributes"]) == {
        "http.route": "/v1/scans",
        "http.status_code": 200,
        "nested": {"list": [True, 0.5]},
    }
    assert json.loads(dropped["attributes"])["otel.dropped_attributes_count"] == 1
    assert json.loads(root["events"]) == [
        {
            "time": "2026-03-01T10:00:00.000000Z",
            "name": "retry",
            "attributes": {"tenant.id": "must-not-decide"},
        }
    ]
    assert json.loads(root["links"]) == [
        {
            "trace_id": TRACE.hex(),
            "span_id": "0000000000000009",
            "trace_state": None,
            "flags": None,
            "attributes": {"messaging.system": "aws_sqs"},
        }
    ]
    assert root["service_name"] == "api" and root["scope_name"] == "fastapi"


async def test_every_tenant_is_ingested(make_client: MakeClient, store: Bucket) -> None:
    body = request().SerializeToString()
    reports = await client(make_client).ingest_otel_spans(
        body, contract=CONTRACT, default_tenant="tenant-b", batch_id=ULID
    )
    assert {t: r.records_ok for t, r in reports.items()} == {
        "acme-001": 3,
        "tenant-a": 1,
        "tenant-b": 1,
    }
    table = store.parquet(reports["acme-001"].data_uri)
    assert table.column("start_time").type == pa.timestamp("us", tz="UTC")
    assert table.column("duration_ms").type == pa.float64()
    assert "/data_type=spans/" in reports["acme-001"].data_uri
    keys = store.keys()
    again = await client(make_client).ingest_otel_spans(
        body, contract=CONTRACT, default_tenant="tenant-b", batch_id=ULID
    )
    assert {t: r.data_uri for t, r in again.items()} == {t: r.data_uri for t, r in reports.items()}
    assert store.keys() == keys, "a redelivered request rewrites the same keys"


async def test_batches_report_per_tenant_and_request(make_client: MakeClient) -> None:
    good = request().SerializeToString()
    outcomes = await client(make_client).ingest_otel_span_batch(
        [good, b"\x0a\x12\x08", as_json(request())], contract=CONTRACT, batch_id=ULID
    )
    by_tenant = {o.tenant_id: o for o in outcomes if o.tenant_id is not None}
    assert by_tenant["acme-001"].report is not None
    assert by_tenant["acme-001"].report.records_ok == 6, "two requests merged per tenant"
    assert by_tenant["acme-001"].requests == [0, 2]
    errors = [o for o in outcomes if o.error is not None]
    assert any(isinstance(o.error, MalformedPayloadError) and o.requests == [1] for o in errors)
    assert any(
        isinstance(o.error, TenantViolationError) and "spans without" in str(o.error)
        for o in errors
    ), "spans with no tenant and no default_tenant fail alone"


async def test_invalid_spans_are_quarantined_and_errors_name_traces(
    make_client: MakeClient,
) -> None:
    body = {
        "resourceSpans": [
            {
                "resource": {
                    "attributes": [{"key": "tenant.id", "value": {"stringValue": "acme-001"}}]
                },
                "scopeSpans": [
                    {
                        "spans": [
                            {
                                "traceId": TRACE.hex(),
                                "spanId": "0000000000000001",
                                "startTimeUnixNano": str(NS),
                            },
                            {
                                "traceId": "not-hex",
                                "spanId": "0000000000000002",
                                "startTimeUnixNano": str(NS),
                            },
                            {"spanId": "0000000000000003"},
                        ]
                    }
                ],
            }
        ]
    }
    reports = await client(make_client).ingest_otel_spans(body, contract=CONTRACT)
    r = reports["acme-001"]
    assert (r.records_ok, r.records_quarantined) == (1, 2), "bad id; no start time"
    with pytest.raises(MalformedPayloadError, match="OTLP traces request"):
        await client(make_client).ingest_otel_spans(b"\x0a\x12\x08", contract=CONTRACT)
    with pytest.raises(MalformedPayloadError, match="OTLP traces request must be a JSON object"):
        await client(make_client).ingest_otel_spans(b"[1]", contract=CONTRACT, encoding="json")
