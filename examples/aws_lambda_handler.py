"""Recipe: an AWS Lambda that ingests Kinesis, SQS, S3 or CloudWatch Logs batches into Bronze.

Not part of the SDK API: copy this file next to your handler and adapt it.
It only uses public SDK calls (``ingest_otel_log_batch``,
``ingest_otel_span_batch``, ``ingest``, ``batch_id_for`` and
``validate_tenant_id``), which give the guarantees that matter:

* **One write per tenant per batch**, not one object per message (per S3
  object for S3 notifications).
* **Idempotent redelivery**: the batch id comes from the message ids, so a
  batch delivered again (a timeout, a crash) rewrites the same objects. Each S3
  object is a batch of its own named by its key and ETag, so it is rewritten in
  place however SQS groups its notifications.
* **Partial failures**: only the messages that carried a failed tenant's
  records are reported in ``batchItemFailures`` (enable
  ``ReportBatchItemFailures`` on the event source mapping).

Handler::

    from datalake_medallion_sdk import BronzeIngestionClient, ContractRegistry, TenantRegistry
    from datalake_medallion_sdk.otel import logs_contract, spans_contract
    from aws_lambda_handler import LambdaIngestor

    client = BronzeIngestionClient(                 # once per container
        ContractRegistry.from_schemas([logs_contract(), spans_contract()]),
        tenants=TenantRegistry.from_config(...),
    )
    ingest = LambdaIngestor(
        client,
        contract="otel/logs/1.0.0",                 # the default signal: logs
        contracts={"traces": "otel/spans/1.0.0"},
        routes={"otel/traces/": "traces"},          # S3 keys under this prefix
        tenant="platform",                          # records without a tenant
    )

    def handler(event, context):
        return ingest(event)

Payloads: ``"otlp"`` (each message an OTLP request) or ``"json"`` (each
message a JSON object, an array of objects or JSON Lines, with the tenant in
``tenant_field``, removed from the record because the tenant is stored in
``_dl_tenant_id``, or fixed by ``tenant``). OTLP requests may be protobuf or
JSON, gzip or zstd compressed; the SDK detects them:

* **Kinesis**: the record data as written (raw protobuf, JSON or compressed).
* **SQS**: JSON text, or binary requests in base64. A ``content-type``
  message attribute (``application/x-protobuf`` or ``application/json``)
  says which; without it, a body that does not start with ``{`` is decoded
  from base64.
* **S3 through SQS**: ``ObjectCreated`` notifications of a landing bucket
  (for example where the Collector's ``awss3exporter`` writes one request per
  object, ``marshaler: otlp_proto``). Each object is downloaded and ingested
  as a batch of its own, with the batch id from its key and ETag.

**Signals.** An OTLP request is logs or traces (``signal``, logs by
default); the bytes alone cannot tell protobuf logs from protobuf traces, so
the signal is configured, never guessed. S3 objects follow ``routes`` (the
longest matching key prefix decides, for example ``otel/traces/`` next to
``otel/logs/`` when the Collector writes both to one landing bucket); an SQS
message may carry an ``otlp.signal`` attribute (``logs`` or ``traces``).
Each signal has its contract: ``contract`` for ``signal``, ``contracts`` for
the others.

CloudWatch Logs subscription data (direct, or gzip-compressed through
Kinesis) is detected and mapped to the OpenTelemetry logs contract. A line
that is a JSON object (structured logging) becomes a full record:

* ``timestamp`` (ISO 8601, or milliseconds since the epoch) is the record
  time, the CloudWatch event time the observed time;
* ``level`` the severity (``TRACE``, ``DEBUG``, ``INFO``, ``WARN``/``WARNING``,
  ``ERROR``, ``FATAL``/``CRITICAL``), ``message`` the body, ``logger`` the
  instrumentation scope and ``service.name`` the service;
* ``trace_id`` and ``span_id`` (32 and 16 hex digits) the trace context; ids
  that are not valid stay as attributes of that name;
* the tenant attribute (``tenant.id``) the tenant **of that line**, ahead of
  ``cloudwatch_tenant``; an invalid id sends the line to the default tenant
  (``tenant``) with the attribute ``tenant.rejected``, so it can never land in
  another tenant;
* every other field an attribute, with its JSON type.

Other lines keep the whole line as the body and the tenant of the log group.

Delivery is at-least-once when only some tenants fail: Kinesis retries from
the first failed record, so later records of that batch may be written again
under a new batch id (deduplicate in Silver). Messages that can never be read
are reported too: configure an on-failure destination (SQS redrive policy,
Kinesis on-failure destination) so they are set aside after a few attempts.
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import json
import logging
import math
import re
import time
import zlib
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, Literal
from urllib.parse import unquote_plus

from datalake_medallion_sdk import (
    BronzeIngestionClient,
    ConfigurationError,
    IngestReport,
    TenantProfile,
    TenantViolationError,
    batch_id_for,
    validate_tenant_id,
)

_log = logging.getLogger(__name__)
_GZIP = b"\x1f\x8b"
_MIB = 1024 * 1024
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_PROTOBUF_TYPES = ("application/x-protobuf", "application/protobuf")
Signal = Literal["logs", "traces"]
_SIGNALS: tuple[Signal, ...] = ("logs", "traces")


@dataclass(frozen=True, slots=True)
class Message:
    """One message of the event batch."""

    id: str  # Kinesis sequence number or SQS message id (the itemIdentifier)
    data: bytes  # as delivered: possibly compressed
    arrival_ms: int
    objects: list[tuple[str, str, str, int]] = field(default_factory=list)
    """S3 objects the message announces: (bucket, key, etag, size)."""
    notification: bool = False
    """An S3 notification: its content is in ``objects`` (none for test events)."""
    signal: str | None = None
    """The ``otlp.signal`` attribute of an SQS message, if any."""


@dataclass(frozen=True, slots=True)
class LambdaResult:
    batch_id: str
    """Batch id of the Kinesis or SQS messages (S3 objects have their own)."""
    reports: list[IngestReport]
    """One per tenant and batch (a tenant may appear in several S3 objects)."""
    failed: list[str]

    def response(self) -> dict[str, Any]:
        """Partial-batch response for Kinesis and SQS."""
        return {"batchItemFailures": [{"itemIdentifier": i} for i in self.failed]}


def _inflate(data: bytes, limit: int) -> bytes:
    """gzip data decompressed, at most ``limit`` bytes; other data unchanged."""
    if data[:2] != _GZIP:
        return data
    inflater = zlib.decompressobj(wbits=31)
    out = inflater.decompress(data, limit)
    if inflater.unconsumed_tail:
        raise ValueError(f"message expands beyond {limit} bytes")
    return out


def _head(data: bytes, size: int = 4096) -> bytes:
    """The first bytes of the message, decompressing only what they need."""
    if data[:2] != _GZIP:
        return data[:size]
    try:
        return zlib.decompressobj(wbits=31).decompress(data, size)
    except zlib.error:
        return b""


def _event_ms(value: str | None) -> int:
    if not value:
        return int(time.time() * 1000)
    return int(datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp() * 1000)


def _s3_notice(body: str) -> tuple[list[tuple[str, str, str, int]], int | None] | None:
    """The created objects of an S3 notification and its latest event time
    (no objects for a test event or other events), or ``None`` if the body is
    not one."""
    head = body[:4096]
    if not body.startswith("{") or ('"aws:s3"' not in head and "s3:TestEvent" not in head):
        return None
    try:
        notice = json.loads(body)
    except json.JSONDecodeError:
        return None
    if notice.get("Event") == "s3:TestEvent":
        return [], None
    records = notice.get("Records")
    if not isinstance(records, list) or not records:
        return None
    if not all(isinstance(r, dict) and r.get("eventSource") == "aws:s3" for r in records):
        return None
    created = [r for r in records if str(r.get("eventName", "")).startswith("ObjectCreated")]
    objects = [
        (
            r["s3"]["bucket"]["name"],
            unquote_plus(r["s3"]["object"]["key"]),
            r["s3"]["object"].get("eTag", ""),
            int(r["s3"]["object"].get("size", 0)),
        )
        for r in created
    ]
    return objects, max((_event_ms(r.get("eventTime")) for r in created), default=None)


def _sqs_data(record: Mapping[str, Any]) -> bytes:
    """The SQS body as bytes: text as is, binary requests decoded from base64."""
    body: str = record["body"]
    attributes = {k.lower(): v for k, v in record.get("messageAttributes", {}).items()}
    content_type = str(attributes.get("content-type", {}).get("stringValue", "")).lower()
    if content_type.startswith(_PROTOBUF_TYPES):
        return base64.b64decode(body, validate=True)
    if content_type or body.lstrip().startswith("{"):
        return body.encode()
    try:
        return base64.b64decode(body, validate=True)
    except binascii.Error:
        return body.encode()


def _sqs_signal(record: Mapping[str, Any]) -> str | None:
    attributes = {k.lower(): v for k, v in record.get("messageAttributes", {}).items()}
    value = attributes.get("otlp.signal", {}).get("stringValue")
    return str(value).lower() if value is not None else None


def messages(event: Mapping[str, Any]) -> tuple[str, list[Message]]:
    """The messages of a Kinesis, SQS or CloudWatch Logs event."""
    if "awslogs" in event:
        data = base64.b64decode(event["awslogs"]["data"])
        return "cloudwatch", [Message("awslogs", data, int(time.time() * 1000))]
    records = event.get("Records")
    if not isinstance(records, list):
        raise ConfigurationError("not a Kinesis, SQS or CloudWatch Logs event")
    out: list[Message] = []
    sources = set()
    for r in records:
        source = r.get("eventSource")
        sources.add(source)
        if source == "aws:kinesis":
            k = r["kinesis"]
            arrival = int(float(k.get("approximateArrivalTimestamp", time.time())) * 1000)
            out.append(Message(k["sequenceNumber"], base64.b64decode(k["data"]), arrival))
        elif source == "aws:sqs":
            sent = r.get("attributes", {}).get("SentTimestamp")
            arrival = int(sent) if sent else int(time.time() * 1000)
            notice = _s3_notice(r["body"])
            if notice is not None:
                objects, event_ms = notice
                out.append(Message(r["messageId"], b"", event_ms or arrival, objects, True))
            else:
                out.append(Message(r["messageId"], _sqs_data(r), arrival, signal=_sqs_signal(r)))
        else:
            raise ConfigurationError(f"unsupported event source {source!r}")
    if len(sources) > 1:
        raise ConfigurationError("mixed event sources in one batch")
    return (sources.pop() if sources else "aws:sqs"), out


def is_cloudwatch(data: bytes) -> bool:
    head = _head(data)
    return head[:1] == b"{" and b'"logEvents"' in head and b'"messageType"' in head


_SEVERITY = {
    "TRACE": 1,
    "DEBUG": 5,
    "INFO": 9,
    "WARN": 13,
    "WARNING": 13,
    "ERROR": 17,
    "FATAL": 21,
    "CRITICAL": 21,
}
_TRACE_ID = re.compile(r"[0-9a-fA-F]{32}")
_SPAN_ID = re.compile(r"[0-9a-fA-F]{16}")
# Deeper values are kept as JSON text: the SDK rejects a request nested
# beyond 24 levels, and one line must not make the whole delivery unreadable.
_MAX_LINE_DEPTH = 16


def _any_value(value: Any, depth: int = 0) -> dict[str, Any]:
    """A JSON value as an OTLP ``AnyValue``."""
    if isinstance(value, bool):
        return {"boolValue": value}
    if isinstance(value, int):
        return {"intValue": str(value)}
    if isinstance(value, float):
        if math.isfinite(value):
            return {"doubleValue": value}
        return {
            "doubleValue": "NaN"
            if math.isnan(value)
            else ("Infinity" if value > 0 else "-Infinity")
        }
    if isinstance(value, str):
        return {"stringValue": value}
    if isinstance(value, dict | list) and depth >= _MAX_LINE_DEPTH:
        return {"stringValue": json.dumps(value, separators=(",", ":"))}
    if isinstance(value, dict):
        return {
            "kvlistValue": {
                "values": [
                    {"key": str(k), "value": _any_value(v, depth + 1)} for k, v in value.items()
                ]
            }
        }
    if isinstance(value, list):
        return {"arrayValue": {"values": [_any_value(v, depth + 1) for v in value]}}
    return {}


def _line_ns(value: Any, fallback_ns: int) -> int:
    """A line's ``timestamp`` (ISO 8601, or milliseconds since the epoch) in
    nanoseconds; ``fallback_ns`` when it is missing or unreadable."""
    if isinstance(value, bool):
        return fallback_ns
    if isinstance(value, int | float) and math.isfinite(value) and value > 0:
        return int(value * 1_000_000)
    if isinstance(value, str):
        try:
            t = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return fallback_ns
        if t.tzinfo is None:
            t = t.replace(tzinfo=UTC)
        micros = (t - _EPOCH) // timedelta(microseconds=1)
        return micros * 1000 if micros > 0 else fallback_ns
    return fallback_ns


def _structured(message: str) -> dict[str, Any] | None:
    """The line as a JSON object, or ``None`` when it is not one."""
    if not message.lstrip().startswith("{"):
        return None
    try:
        line = json.loads(message)
    except ValueError:
        return None
    return line if isinstance(line, dict) else None


def cloudwatch_to_otlp(
    data: bytes, tenant_attribute: str, tenant_of: Callable[[str], str | None] | None
) -> dict[str, Any] | None:
    """A CloudWatch Logs subscription payload as an OTLP/JSON logs request
    (``None`` for control messages), one resource per tenant and service.

    JSON-object lines are mapped field by field (see the module docs); other
    lines keep the whole line as the body and the log group's tenant."""
    payload = json.loads(data)
    if payload.get("messageType") != "DATA_MESSAGE":
        return None
    group, stream = payload.get("logGroup", ""), payload.get("logStream", "")
    group_tenant = tenant_of(group) if tenant_of else None

    def attr(key: str, value: str) -> dict[str, Any]:
        return {"key": key, "value": {"stringValue": value}}

    # (tenant, service) -> scope name -> records
    resources: dict[tuple[str | None, str], dict[str, list[dict[str, Any]]]] = {}
    rejected = 0
    for e in payload.get("logEvents", []):
        event_ns = int(e["timestamp"]) * 1_000_000
        message = e.get("message", "")
        event_id = attr("aws.log.event.id", str(e.get("id", "")))
        line = _structured(message)
        if line is None:
            record = {
                "timeUnixNano": str(event_ns),
                "body": {"stringValue": message},
                "attributes": [event_id],
            }
            resources.setdefault((group_tenant, group), {}).setdefault("", []).append(record)
            continue
        tenant = group_tenant
        attributes = [event_id]
        if tenant_attribute in line:
            claimed = line.pop(tenant_attribute)
            try:
                tenant = validate_tenant_id(claimed) if isinstance(claimed, str) else None
                if tenant is None:
                    raise TenantViolationError(f"{tenant_attribute} is not a string")
            except TenantViolationError:
                # Never another tenant's data: the default tenant, flagged.
                tenant = None
                rejected += 1
                attributes.append({"key": "tenant.rejected", "value": _any_value(claimed)})
        service = line.pop("service.name", None)
        service = service if isinstance(service, str) and service else group
        logger = line.pop("logger", None)
        record: dict[str, Any] = {
            "timeUnixNano": str(_line_ns(line.pop("timestamp", None), event_ns)),
            "observedTimeUnixNano": str(event_ns),
        }
        level = line.pop("level", None)
        if isinstance(level, str) and level:
            record["severityText"] = level.upper()
            if level.upper() in _SEVERITY:
                record["severityNumber"] = _SEVERITY[level.upper()]
        if "message" in line:
            body = line.pop("message")
            record["body"] = {"stringValue": body} if isinstance(body, str) else _any_value(body)
        for key, pattern, field_name in (
            ("trace_id", _TRACE_ID, "traceId"),
            ("span_id", _SPAN_ID, "spanId"),
        ):
            value = line.get(key)
            if isinstance(value, str) and pattern.fullmatch(value):
                record[field_name] = line.pop(key).lower()
        attributes.extend({"key": str(k), "value": _any_value(v)} for k, v in line.items())
        record["attributes"] = attributes
        scope = logger if isinstance(logger, str) else ""
        resources.setdefault((tenant, service), {}).setdefault(scope, []).append(record)
    if rejected:
        _log.warning("%d CloudWatch lines of %s had an invalid tenant id", rejected, group)
    resource_logs = []
    for (tenant, service), scopes in resources.items():
        resource = [
            attr("cloud.provider", "aws"),
            attr("service.name", service),
            attr("aws.log.group.names", group),
            attr("aws.log.stream.names", stream),
        ]
        if tenant:
            resource.append(attr(tenant_attribute, tenant))
        scope_logs = [
            {"scope": {"name": name}, "logRecords": records} if name else {"logRecords": records}
            for name, records in scopes.items()
        ]
        resource_logs.append({"resource": {"attributes": resource}, "scopeLogs": scope_logs})
    return {"resourceLogs": resource_logs}


def json_records(data: bytes) -> list[Any]:
    text = data.strip()
    if text[:1] == b"[":
        loaded = json.loads(text)
        return loaded if isinstance(loaded, list) else [loaded]
    try:
        return [json.loads(text)]
    except json.JSONDecodeError:
        return [json.loads(line) for line in text.splitlines() if line.strip()]


class LambdaIngestor:
    """``ingest(event)`` returns the Lambda response; see the module docs.

    ``s3`` is the boto3 S3 client used for S3 notifications (created on first
    use when not given). ``max_object_mb`` bounds an S3 object and a
    decompressed message. ``signal`` is the OTLP signal of messages and S3
    objects that say nothing else; ``routes`` maps S3 key prefixes to a
    signal and ``contracts`` gives the contract of each signal other than
    ``signal`` (whose contract is ``contract``).
    """

    def __init__(
        self,
        client: BronzeIngestionClient,
        *,
        contract: str,
        payload: Literal["otlp", "json"] = "otlp",
        tenant: TenantProfile | str | None = None,
        tenant_attribute: str = "tenant.id",
        tenant_field: str | None = None,
        cloudwatch_tenant: Callable[[str], str | None] | None = None,
        s3: Any = None,
        max_object_mb: int = 64,
        signal: Signal = "logs",
        routes: Mapping[str, Signal] | None = None,
        contracts: Mapping[Signal, str] | None = None,
    ) -> None:
        if payload == "json" and tenant is None and tenant_field is None:
            raise ConfigurationError("payload='json' needs tenant= or tenant_field=")
        self.signal: Signal = signal
        self.routes = dict(routes or {})
        self.contracts: dict[str, str] = {**(contracts or {}), signal: contract}
        for name in {signal, *self.routes.values()}:
            if name not in _SIGNALS:
                raise ConfigurationError(f"unknown OTLP signal {name!r}: use 'logs' or 'traces'")
            if name not in self.contracts:
                raise ConfigurationError(f"no contract for the {name!r} signal: pass contracts=")
        self.client = client
        self.contract = contract
        self.payload = payload
        self.tenant = tenant
        self.tenant_attribute = tenant_attribute
        self.tenant_field = tenant_field
        self.cloudwatch_tenant = cloudwatch_tenant
        self.max_object_mb = max_object_mb
        self._s3 = s3

    def __call__(self, event: Mapping[str, Any], context: Any = None) -> dict[str, Any]:
        return asyncio.run(self.ingest(event)).response()

    @property
    def s3(self) -> Any:
        if self._s3 is None:
            import boto3

            self._s3 = boto3.client("s3")
        return self._s3

    def _download(self, bucket: str, key: str, _etag: str, size: int) -> bytes:
        if size > self.max_object_mb * _MIB:
            raise ValueError(f"object is larger than {self.max_object_mb} MiB")
        body: bytes = self.s3.get_object(Bucket=bucket, Key=key)["Body"].read()
        return body

    def _route(self, key: str) -> str:
        """The signal of an S3 object: the longest matching prefix in ``routes``."""
        matches = [p for p in self.routes if key.startswith(p)]
        return self.routes[max(matches, key=len)] if matches else self.signal

    async def _objects(
        self, batch: list[Message], failed: set[int]
    ) -> list[tuple[int, str, str, bytes]]:
        """The S3 objects announced in the batch: (message index, object id,
        signal, content)."""
        wanted = [(i, o) for i, m in enumerate(batch) for o in m.objects]
        results = await asyncio.gather(
            *(asyncio.to_thread(self._download, *o) for _, o in wanted), return_exceptions=True
        )
        out: list[tuple[int, str, str, bytes]] = []
        for (index, (bucket, key, etag, _)), result in zip(wanted, results, strict=True):
            if isinstance(result, BaseException):
                _log.warning("s3://%s/%s cannot be read: %s", bucket, key, type(result).__name__)
                failed.add(index)
            else:
                out.append((index, f"s3://{bucket}/{key}@{etag}", self._route(key), result))
        return out

    async def ingest(self, event: Mapping[str, Any]) -> LambdaResult:
        source, batch = messages(event)
        failed: set[int] = set()
        direct = [
            (i, m.data, m.signal or self.signal) for i, m in enumerate(batch) if not m.notification
        ]
        batch_id = ""
        # (batch id, [(message, content, signal)])
        jobs: list[tuple[str, list[tuple[int, bytes, str]]]] = []
        if direct:
            batch_id = batch_id_for(
                [batch[i].id for i, _, _ in direct],
                time_ms=max(batch[i].arrival_ms for i, _, _ in direct),
            )
            jobs.append((batch_id, direct))
        # Each S3 object is a batch of its own, named by its key and ETag: the
        # same object announced again rewrites the same Bronze objects, however
        # SQS groups the notifications.
        for index, object_id, signal, data in await self._objects(batch, failed):
            object_batch = batch_id_for([object_id], time_ms=batch[index].arrival_ms)
            jobs.append((object_batch, [(index, data, signal)]))
        results = await asyncio.gather(
            *(self._ingest(source, batch, job_id, contents, failed) for job_id, contents in jobs)
        )
        reports = [r for job in results for r in job]
        return LambdaResult(batch_id, reports, [batch[i].id for i in sorted(failed)])

    async def _ingest(
        self,
        source: str,
        batch: list[Message],
        batch_id: str,
        contents: list[tuple[int, bytes, str]],
        failed: set[int],
    ) -> list[IngestReport]:
        """Ingests the contents of some messages as one batch; adds failures to ``failed``."""
        limit = self.max_object_mb * _MIB
        # signal -> (OTLP requests, message of each request)
        otlp: dict[str, tuple[list[bytes], list[int]]] = {}
        groups: dict[str, tuple[list[Any], set[int]]] = {}
        for index, data, signal in contents:
            try:
                if source == "cloudwatch" or is_cloudwatch(data):
                    request = cloudwatch_to_otlp(
                        _inflate(data, limit), self.tenant_attribute, self.cloudwatch_tenant
                    )
                    if request is not None:
                        bodies, owners = otlp.setdefault("logs", ([], []))
                        bodies.append(json.dumps(request, separators=(",", ":")).encode())
                        owners.append(index)
                elif self.payload == "otlp":
                    if signal not in self.contracts:
                        raise ValueError(f"no contract for the OTLP signal {signal!r}")
                    # Any encoding and compression: the SDK detects them.
                    bodies, owners = otlp.setdefault(signal, ([], []))
                    bodies.append(data)
                    owners.append(index)
                else:
                    for record in json_records(_inflate(data, limit)):
                        tenant = self._tenant_of(record)
                        if self.tenant_field is not None and isinstance(record, dict):
                            # The tenant is stored in _dl_tenant_id; the
                            # routing field is not part of the contract.
                            record = {k: v for k, v in record.items() if k != self.tenant_field}
                        records, sources = groups.setdefault(tenant, ([], set()))
                        records.append(record)
                        sources.add(index)
            except (ValueError, KeyError, TypeError, zlib.error, TenantViolationError) as e:
                _log.warning("message %s cannot be ingested: %s", batch[index].id, type(e).__name__)
                failed.add(index)
        reports: list[IngestReport] = []
        for signal, (bodies, owners) in otlp.items():
            ingest = (
                self.client.ingest_otel_span_batch
                if signal == "traces"
                else self.client.ingest_otel_log_batch
            )
            outcomes = await ingest(
                bodies,
                contract=self.contracts[signal],
                tenant_attribute=self.tenant_attribute,
                default_tenant=self.tenant,
                batch_id=batch_id,
                max_decompressed_mb=self.max_object_mb,
            )
            for o in outcomes:
                if o.report is not None:
                    reports.append(o.report)
                else:
                    _log.error("tenant %s of batch %s failed: %r", o.tenant_id, batch_id, o.error)
                    failed.update(owners[i] for i in o.requests)
        if groups:
            tenants = list(groups)
            results = await asyncio.gather(
                *(
                    self.client.ingest(
                        json.dumps(groups[t][0], separators=(",", ":")).encode(),
                        tenant=t,
                        contract=self.contract,
                        batch_id=batch_id,
                    )
                    for t in tenants
                ),
                return_exceptions=True,
            )
            for tenant, result in zip(tenants, results, strict=True):
                if isinstance(result, BaseException):
                    _log.error("tenant %s of batch %s failed: %r", tenant, batch_id, result)
                    failed.update(groups[tenant][1])
                else:
                    reports.append(result)
        return reports

    def _tenant_of(self, record: Any) -> str:
        if self.tenant_field is not None and isinstance(record, dict):
            value = record.get(self.tenant_field)
            if isinstance(value, str) and value:
                return value
        if isinstance(self.tenant, TenantProfile):
            return self.tenant.tenant_id
        if isinstance(self.tenant, str):
            return self.tenant
        raise TenantViolationError(f"record without {self.tenant_field!r} and no default tenant")
