//! OpenTelemetry traces: `ExportTraceServiceRequest` (OTLP/protobuf) and its
//! OTLP/JSON mapping, flattened into one row per span.
//!
//! Span kind and status code are text (`SERVER`, `ERROR`...), null when
//! unspecified or unset. Events and links are JSON arrays; counts of
//! attributes, events or links that the sender dropped become the attributes
//! `otel.dropped_attributes_count`, `otel.dropped_events_count` and
//! `otel.dropped_links_count` when above zero.

use std::borrow::Cow;
use std::fmt::Write as _;
use std::io::Write as _;

use serde::de::{self, Deserializer, Visitor};
use serde::Deserialize;
use serde_json::Value;

use super::common::{
    as_text, attributes_json, contract, first_non_blank, flatten_many, flatten_request,
    hex_byte_id, hex_id, int, malformed, nanos, non_empty, push_counts, push_json_str,
    string_attribute, time_text, Attributes, Column, Columns, FlattenedRequests, Groups, Int,
    KeyValue, Nanos, Origin, OtlpEncoding, OtlpOptions, Scope, TenantBatch, REQUEST,
};
use super::protobuf::{
    bytes, fixed32, fixed64, push_entry, read_resource, read_scope, string, string_value, varint,
    Fields,
};
use crate::error::DatalakeError;

/// Spans of one tenant.
pub type TenantSpans = TenantBatch;

/// Name of the signal in messages about a request's content.
const NAME: &str = "OTLP traces request";

/// Columns of a flattened span, in order. The contract and the flattener
/// both come from this list.
pub(super) const COLUMNS: Columns = &[
    ("start_time", Column::Time),
    ("end_time", Column::Time),
    ("duration_ms", Column::Float),
    ("trace_id", Column::Text),
    ("span_id", Column::Text),
    ("parent_span_id", Column::Text),
    ("trace_state", Column::Text),
    ("flags", Column::Int),
    ("name", Column::Text),
    ("kind", Column::Text),
    ("status_code", Column::Text),
    ("status_message", Column::Text),
    ("service_name", Column::Text),
    ("scope_name", Column::Text),
    ("scope_version", Column::Text),
    ("attributes", Column::Json),
    ("resource_attributes", Column::Json),
    ("events", Column::Json),
    ("links", Column::Json),
];

// Positions of the text, integer and float builders, in [`COLUMNS`] order.
const T_START: usize = 0;
const T_END: usize = 1;
const T_TRACE: usize = 2;
const T_SPAN: usize = 3;
const T_PARENT: usize = 4;
const T_STATE: usize = 5;
const T_NAME: usize = 6;
const T_KIND: usize = 7;
const T_STATUS: usize = 8;
const T_STATUS_MESSAGE: usize = 9;
const T_SERVICE: usize = 10;
const T_SCOPE_NAME: usize = 11;
const T_SCOPE_VERSION: usize = 12;
const T_ATTRIBUTES: usize = 13;
const T_RESOURCE: usize = 14;
const T_EVENTS: usize = 15;
const T_LINKS: usize = 16;
const I_FLAGS: usize = 0;
const F_DURATION: usize = 0;

/// Names of `SpanKind` values 1 to 5 (0 is unspecified).
const KINDS: [&str; 5] = ["INTERNAL", "SERVER", "CLIENT", "PRODUCER", "CONSUMER"];
/// Names of `Status.StatusCode` values 1 and 2 (0 is unset).
const STATUS_CODES: [&str; 2] = ["OK", "ERROR"];

/// JSON Schema contract for flattened `OpenTelemetry` spans: start and end
/// times typed as timestamps, zstd unless `compression` says otherwise, and
/// partitions by the day of `start_time` only when `partition_by_event_time`.
#[must_use]
pub fn spans_contract(
    domain: &str,
    datatype: &str,
    schema_version: &str,
    compression: &str,
    partition_by_event_time: bool,
) -> Value {
    contract(
        COLUMNS,
        "start_time",
        domain,
        datatype,
        schema_version,
        compression,
        partition_by_event_time,
    )
}

/// One span as read from either encoding; zero and empty mean unset.
#[derive(Default)]
struct SpanRow<'a> {
    start: u64,
    end: u64,
    /// Lowercase hex.
    trace_id: Option<&'a str>,
    span_id: Option<&'a str>,
    parent_span_id: Option<&'a str>,
    trace_state: &'a str,
    flags: i64,
    name: &'a str,
    kind: i64,
    status_code: i64,
    status_message: &'a str,
    /// JSON text.
    attributes: Option<&'a str>,
    events: Option<&'a str>,
    links: Option<&'a str>,
}

/// The name of enum `value` in `names` (which start at 1); `None` for 0 and
/// the number as text for values this version does not know.
fn enum_text<'b>(value: i64, names: &[&'static str], buf: &'b mut String) -> Option<&'b str> {
    if value == 0 {
        return None;
    }
    if let Some(name) = usize::try_from(value - 1).ok().and_then(|i| names.get(i)) {
        return Some(name);
    }
    buf.clear();
    let _ = write!(buf, "{value}");
    Some(buf.as_str())
}

/// Rows of a request by tenant, with the buffers of the span times and enums.
struct SpanGroups {
    groups: Groups,
    start: String,
    end: String,
    kind: String,
    status: String,
}

impl SpanGroups {
    fn new() -> Self {
        Self {
            groups: Groups::new(COLUMNS),
            start: String::new(),
            end: String::new(),
            kind: String::new(),
            status: String::new(),
        }
    }

    fn push(&mut self, tenant: Option<&str>, origin: &Origin<'_>, span: &SpanRow<'_>) {
        let rows = self.groups.rows(tenant);
        let has_start = time_text(&mut self.start, span.start);
        let has_end = time_text(&mut self.end, span.end);
        rows.text[T_START].append_option(has_start.then_some(self.start.as_str()));
        rows.text[T_END].append_option(has_end.then_some(self.end.as_str()));
        // Exact to the nanosecond: from the raw times, not the microsecond text.
        #[allow(clippy::cast_precision_loss)] // Below 2^53 ns (104 days) it is exact.
        let duration = (span.start != 0 && span.end >= span.start)
            .then(|| (span.end - span.start) as f64 / 1e6);
        rows.floats[F_DURATION].append_option(duration);
        rows.text[T_TRACE].append_option(span.trace_id);
        rows.text[T_SPAN].append_option(span.span_id);
        rows.text[T_PARENT].append_option(span.parent_span_id);
        rows.text[T_STATE].append_option(non_empty(span.trace_state));
        rows.ints[I_FLAGS].append_option((span.flags != 0).then_some(span.flags));
        rows.text[T_NAME].append_option(non_empty(span.name));
        rows.text[T_KIND].append_option(enum_text(span.kind, &KINDS, &mut self.kind));
        rows.text[T_STATUS].append_option(enum_text(
            span.status_code,
            &STATUS_CODES,
            &mut self.status,
        ));
        rows.text[T_STATUS_MESSAGE].append_option(non_empty(span.status_message));
        rows.text[T_SERVICE].append_option(origin.service);
        rows.text[T_SCOPE_NAME].append_option(origin.scope_name);
        rows.text[T_SCOPE_VERSION].append_option(origin.scope_version);
        rows.text[T_ATTRIBUTES].append_option(span.attributes);
        rows.text[T_RESOURCE].append_option(origin.resource);
        rows.text[T_EVENTS].append_option(span.events);
        rows.text[T_LINKS].append_option(span.links);
    }
}

/// An enum written as a number, a string of digits or its protobuf name
/// (`SPAN_KIND_SERVER`, `STATUS_CODE_ERROR`), as the protobuf JSON mapping
/// allows; anything else reads as absent.
#[derive(Debug, Clone, Copy)]
struct Enum(Option<i64>);

impl<'de> Deserialize<'de> for Enum {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct EnumVisitor;
        impl Visitor<'_> for EnumVisitor {
            type Value = Enum;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("an enum number or name")
            }
            fn visit_i64<E: de::Error>(self, v: i64) -> Result<Enum, E> {
                Ok(Enum(Some(v)))
            }
            fn visit_u64<E: de::Error>(self, v: u64) -> Result<Enum, E> {
                Ok(Enum(i64::try_from(v).ok()))
            }
            fn visit_f64<E: de::Error>(self, _: f64) -> Result<Enum, E> {
                Ok(Enum(None))
            }
            fn visit_bool<E: de::Error>(self, _: bool) -> Result<Enum, E> {
                Ok(Enum(None))
            }
            fn visit_str<E: de::Error>(self, v: &str) -> Result<Enum, E> {
                let named = match v {
                    "SPAN_KIND_UNSPECIFIED" | "STATUS_CODE_UNSET" => Some(0),
                    "SPAN_KIND_INTERNAL" | "STATUS_CODE_OK" => Some(1),
                    "SPAN_KIND_SERVER" | "STATUS_CODE_ERROR" => Some(2),
                    "SPAN_KIND_CLIENT" => Some(3),
                    "SPAN_KIND_PRODUCER" => Some(4),
                    "SPAN_KIND_CONSUMER" => Some(5),
                    _ => v.parse().ok(),
                };
                Ok(Enum(named))
            }
        }
        d.deserialize_any(EnumVisitor)
    }
}

fn enum_value(v: Option<Enum>) -> i64 {
    v.and_then(|Enum(v)| v).unwrap_or(0)
}

/// A count of dropped items; negative or absent reads as zero.
fn count(v: Option<Int>) -> u64 {
    u64::try_from(int(v)).unwrap_or(0)
}

#[derive(Deserialize, Default)]
struct Request<'a> {
    #[serde(borrow, default, rename = "resourceSpans", alias = "resource_spans")]
    resource_spans: Vec<ResourceSpans<'a>>,
}

#[derive(Deserialize, Default)]
struct ResourceSpans<'a> {
    #[serde(borrow, default)]
    resource: Option<Attributes<'a>>,
    #[serde(borrow, default, rename = "scopeSpans", alias = "scope_spans")]
    scope_spans: Vec<ScopeSpans<'a>>,
}

#[derive(Deserialize, Default)]
struct ScopeSpans<'a> {
    #[serde(borrow, default)]
    scope: Option<Scope<'a>>,
    #[serde(borrow, default)]
    spans: Vec<JsonSpan<'a>>,
}

#[derive(Deserialize, Default)]
struct JsonSpan<'a> {
    #[serde(borrow, default, rename = "traceId", alias = "trace_id")]
    trace_id: Option<Cow<'a, str>>,
    #[serde(borrow, default, rename = "spanId", alias = "span_id")]
    span_id: Option<Cow<'a, str>>,
    #[serde(borrow, default, rename = "traceState", alias = "trace_state")]
    trace_state: Option<Cow<'a, str>>,
    #[serde(borrow, default, rename = "parentSpanId", alias = "parent_span_id")]
    parent_span_id: Option<Cow<'a, str>>,
    #[serde(default)]
    flags: Option<Int>,
    #[serde(borrow, default)]
    name: Option<Cow<'a, str>>,
    #[serde(default)]
    kind: Option<Enum>,
    #[serde(default, rename = "startTimeUnixNano", alias = "start_time_unix_nano")]
    start: Option<Nanos>,
    #[serde(default, rename = "endTimeUnixNano", alias = "end_time_unix_nano")]
    end: Option<Nanos>,
    #[serde(borrow, default)]
    attributes: Vec<KeyValue<'a>>,
    #[serde(
        default,
        rename = "droppedAttributesCount",
        alias = "dropped_attributes_count"
    )]
    dropped_attributes: Option<Int>,
    #[serde(borrow, default)]
    events: Vec<JsonEvent<'a>>,
    #[serde(default, rename = "droppedEventsCount", alias = "dropped_events_count")]
    dropped_events: Option<Int>,
    #[serde(borrow, default)]
    links: Vec<JsonLink<'a>>,
    #[serde(default, rename = "droppedLinksCount", alias = "dropped_links_count")]
    dropped_links: Option<Int>,
    #[serde(borrow, default)]
    status: Option<JsonStatus<'a>>,
}

#[derive(Deserialize, Default)]
struct JsonEvent<'a> {
    #[serde(default, rename = "timeUnixNano", alias = "time_unix_nano")]
    time: Option<Nanos>,
    #[serde(borrow, default)]
    name: Option<Cow<'a, str>>,
    #[serde(borrow, default)]
    attributes: Vec<KeyValue<'a>>,
    #[serde(
        default,
        rename = "droppedAttributesCount",
        alias = "dropped_attributes_count"
    )]
    dropped_attributes: Option<Int>,
}

#[derive(Deserialize, Default)]
struct JsonLink<'a> {
    #[serde(borrow, default, rename = "traceId", alias = "trace_id")]
    trace_id: Option<Cow<'a, str>>,
    #[serde(borrow, default, rename = "spanId", alias = "span_id")]
    span_id: Option<Cow<'a, str>>,
    #[serde(borrow, default, rename = "traceState", alias = "trace_state")]
    trace_state: Option<Cow<'a, str>>,
    #[serde(borrow, default)]
    attributes: Vec<KeyValue<'a>>,
    #[serde(
        default,
        rename = "droppedAttributesCount",
        alias = "dropped_attributes_count"
    )]
    dropped_attributes: Option<Int>,
    #[serde(default)]
    flags: Option<Int>,
}

#[derive(Deserialize, Default)]
struct JsonStatus<'a> {
    #[serde(borrow, default)]
    message: Option<Cow<'a, str>>,
    #[serde(default)]
    code: Option<Enum>,
}

/// Writes one event object (`{"time":..,"name":..,"attributes":{..}}`) to
/// `out`; `attributes` is the event's attributes as a JSON object or empty.
fn push_event(out: &mut Vec<u8>, time: u64, name: &str, attributes: &[u8], scratch: &mut String) {
    out.extend_from_slice(b"{\"time\":");
    if time_text(scratch, time) {
        push_json_str(out, scratch);
    } else {
        out.extend_from_slice(b"null");
    }
    out.extend_from_slice(b",\"name\":");
    match non_empty(name) {
        Some(name) => push_json_str(out, name),
        None => out.extend_from_slice(b"null"),
    }
    out.extend_from_slice(b",\"attributes\":");
    push_object(out, attributes);
    out.push(b'}');
}

/// Writes one link object (`{"trace_id":..,"span_id":..,"trace_state":..,
/// "flags":..,"attributes":{..}}`) to `out`.
fn push_link(
    out: &mut Vec<u8>,
    trace_id: Option<&str>,
    span_id: Option<&str>,
    trace_state: &str,
    flags: i64,
    attributes: &[u8],
) {
    let text = |out: &mut Vec<u8>, value: Option<&str>| match value {
        Some(v) => push_json_str(out, v),
        None => out.extend_from_slice(b"null"),
    };
    out.extend_from_slice(b"{\"trace_id\":");
    text(out, trace_id);
    out.extend_from_slice(b",\"span_id\":");
    text(out, span_id);
    out.extend_from_slice(b",\"trace_state\":");
    text(out, non_empty(trace_state));
    out.extend_from_slice(b",\"flags\":");
    if flags == 0 {
        out.extend_from_slice(b"null");
    } else {
        let _ = write!(out, "{flags}");
    }
    out.extend_from_slice(b",\"attributes\":");
    push_object(out, attributes);
    out.push(b'}');
}

/// A JSON object, `{}` when `object` is empty.
fn push_object(out: &mut Vec<u8>, object: &[u8]) {
    if object.is_empty() {
        out.extend_from_slice(b"{}");
    } else {
        out.extend_from_slice(object);
    }
}

/// Opens the next element of a JSON array in `out`.
fn next_element(out: &mut Vec<u8>) {
    out.push(if out.is_empty() { b'[' } else { b',' });
}

/// Closes a JSON array in `out`, if it has elements.
fn close_array(out: &mut Vec<u8>) {
    if !out.is_empty() {
        out.push(b']');
    }
}

/// Buffers reused across spans.
#[derive(Default)]
struct Scratch {
    resource: Vec<u8>,
    attributes: Vec<u8>,
    events: Vec<u8>,
    links: Vec<u8>,
    /// Attributes of one event or link.
    item: Vec<u8>,
    time: String,
    trace: String,
    span: String,
    parent: String,
    link_trace: String,
    link_span: String,
}

/// The events and links of an OTLP/JSON span as JSON arrays in
/// `s.events` and `s.links` (empty when there are none).
fn json_events_and_links(span: &JsonSpan<'_>, s: &mut Scratch) -> Result<(), DatalakeError> {
    s.events.clear();
    for event in &span.events {
        attributes_json(&mut s.item, &event.attributes)?;
        push_counts(
            &mut s.item,
            &[(
                "otel.dropped_attributes_count",
                count(event.dropped_attributes),
            )],
        );
        next_element(&mut s.events);
        push_event(
            &mut s.events,
            nanos(event.time),
            event.name.as_deref().unwrap_or_default(),
            &s.item,
            &mut s.time,
        );
    }
    close_array(&mut s.events);
    s.links.clear();
    for link in &span.links {
        attributes_json(&mut s.item, &link.attributes)?;
        push_counts(
            &mut s.item,
            &[(
                "otel.dropped_attributes_count",
                count(link.dropped_attributes),
            )],
        );
        next_element(&mut s.links);
        push_link(
            &mut s.links,
            hex_id(link.trace_id.as_deref(), &mut s.link_trace),
            hex_id(link.span_id.as_deref(), &mut s.link_span),
            link.trace_state.as_deref().unwrap_or_default(),
            int(link.flags),
            &s.item,
        );
    }
    close_array(&mut s.links);
    Ok(())
}

/// Reads an OTLP/JSON request into `groups`.
fn read_json(
    body: &[u8],
    tenant_attribute: &str,
    groups: &mut SpanGroups,
) -> Result<(), DatalakeError> {
    if first_non_blank(body) != Some(b'{') {
        return Err(malformed(format!("{REQUEST} must be a JSON object")));
    }
    let request: Request<'_> = serde_json::from_slice(body)
        .map_err(|e| malformed(format!("{REQUEST} is not valid OTLP/JSON: {e}")))?;
    let mut s = Scratch::default();
    // Outside the scratch: the origin borrows it while each span uses `s`.
    let mut resource_json = Vec::new();
    for resource_spans in &request.resource_spans {
        let resource: &[KeyValue<'_>] = resource_spans
            .resource
            .as_ref()
            .map_or(&[], |r| r.attributes.as_slice());
        let resource_tenant = string_attribute(resource, tenant_attribute);
        let has_resource = attributes_json(&mut resource_json, resource)?;
        for scope_spans in &resource_spans.scope_spans {
            let scope = scope_spans.scope.as_ref();
            let origin = Origin {
                service: string_attribute(resource, "service.name"),
                resource: has_resource.then(|| as_text(&resource_json)),
                scope_name: scope.and_then(|s| s.name.as_deref()).and_then(non_empty),
                scope_version: scope.and_then(|s| s.version.as_deref()).and_then(non_empty),
            };
            for span in &scope_spans.spans {
                let tenant = resource_tenant
                    .or_else(|| string_attribute(&span.attributes, tenant_attribute));
                attributes_json(&mut s.attributes, &span.attributes)?;
                push_counts(
                    &mut s.attributes,
                    &[
                        (
                            "otel.dropped_attributes_count",
                            count(span.dropped_attributes),
                        ),
                        ("otel.dropped_events_count", count(span.dropped_events)),
                        ("otel.dropped_links_count", count(span.dropped_links)),
                    ],
                );
                json_events_and_links(span, &mut s)?;
                let status = span.status.as_ref();
                let row = SpanRow {
                    start: nanos(span.start),
                    end: nanos(span.end),
                    trace_id: hex_id(span.trace_id.as_deref(), &mut s.trace),
                    span_id: hex_id(span.span_id.as_deref(), &mut s.span),
                    parent_span_id: hex_id(span.parent_span_id.as_deref(), &mut s.parent),
                    trace_state: span.trace_state.as_deref().unwrap_or_default(),
                    flags: int(span.flags),
                    name: span.name.as_deref().unwrap_or_default(),
                    kind: enum_value(span.kind),
                    status_code: enum_value(status.and_then(|st| st.code)),
                    status_message: status
                        .and_then(|st| st.message.as_deref())
                        .unwrap_or_default(),
                    attributes: non_empty(as_text(&s.attributes)),
                    events: non_empty(as_text(&s.events)),
                    links: non_empty(as_text(&s.links)),
                };
                groups.push(tenant, &origin, &row);
            }
        }
    }
    Ok(())
}

/// Reads an `ExportTraceServiceRequest` into `groups`.
fn read_protobuf(
    data: &[u8],
    tenant_attribute: &str,
    groups: &mut SpanGroups,
) -> Result<(), DatalakeError> {
    let mut scratch = Scratch::default();
    let mut fields = Fields::new(data);
    while let Some((number, value)) = fields.next()? {
        if number == 1 {
            let resource_spans = bytes(value, "ExportTraceServiceRequest.resource_spans")?;
            read_resource_spans(resource_spans, tenant_attribute, groups, &mut scratch)?;
        }
    }
    Ok(())
}

fn read_resource_spans(
    data: &[u8],
    tenant_attribute: &str,
    groups: &mut SpanGroups,
    scratch: &mut Scratch,
) -> Result<(), DatalakeError> {
    // Encoders write the resource first, but fields may come in any order.
    let mut resource: &[u8] = &[];
    let mut fields = Fields::new(data);
    while let Some((number, value)) = fields.next()? {
        if number == 1 {
            resource = bytes(value, "ResourceSpans.resource")?;
        }
    }
    let mut resource_json = std::mem::take(&mut scratch.resource);
    let (resource_tenant, service) = read_resource(resource, tenant_attribute, &mut resource_json)?;
    let mut scope_spans = Fields::new(data);
    while let Some((number, value)) = scope_spans.next()? {
        if number != 2 {
            continue;
        }
        let data = bytes(value, "ResourceSpans.scope_spans")?;
        let mut scope: &[u8] = &[];
        let mut fields = Fields::new(data);
        while let Some((number, value)) = fields.next()? {
            if number == 1 {
                scope = bytes(value, "ScopeSpans.scope")?;
            }
        }
        let (name, version) = read_scope(scope)?;
        let origin = Origin {
            service,
            resource: non_empty(as_text(&resource_json)),
            scope_name: non_empty(name),
            scope_version: non_empty(version),
        };
        let mut spans = Fields::new(data);
        while let Some((number, value)) = spans.next()? {
            if number == 2 {
                let span = bytes(value, "ScopeSpans.spans")?;
                read_span(
                    span,
                    tenant_attribute,
                    resource_tenant,
                    &origin,
                    groups,
                    scratch,
                )?;
            }
        }
    }
    scratch.resource = resource_json;
    Ok(())
}

fn read_span(
    data: &[u8],
    tenant_attribute: &str,
    resource_tenant: Option<&str>,
    origin: &Origin<'_>,
    groups: &mut SpanGroups,
    s: &mut Scratch,
) -> Result<(), DatalakeError> {
    let mut row = SpanRow::default();
    let (mut trace, mut span, mut parent): (&[u8], &[u8], &[u8]) = (&[], &[], &[]);
    let (mut dropped_attributes, mut dropped_events, mut dropped_links) = (0, 0, 0);
    let mut span_tenant = None;
    s.attributes.clear();
    s.events.clear();
    s.links.clear();
    let mut fields = Fields::new(data);
    while let Some((number, value)) = fields.next()? {
        match number {
            1 => trace = bytes(value, "Span.trace_id")?,
            2 => span = bytes(value, "Span.span_id")?,
            3 => row.trace_state = string(value, "Span.trace_state")?,
            4 => parent = bytes(value, "Span.parent_span_id")?,
            5 => row.name = string(value, "Span.name")?,
            6 => row.kind = varint(value, "Span.kind")?.cast_signed(),
            7 => row.start = fixed64(value, "Span.start_time_unix_nano")?,
            8 => row.end = fixed64(value, "Span.end_time_unix_nano")?,
            9 => {
                let attributes = &mut s.attributes;
                attributes.push(if attributes.is_empty() { b'{' } else { b',' });
                let (key, value) = push_entry(attributes, bytes(value, "Span.attributes")?, 1)?;
                if span_tenant.is_none() && key == tenant_attribute {
                    span_tenant = Some(string_value(value)?);
                }
            }
            10 => dropped_attributes = varint(value, "Span.dropped_attributes_count")?,
            11 => read_event(bytes(value, "Span.events")?, s)?,
            12 => dropped_events = varint(value, "Span.dropped_events_count")?,
            13 => read_link(bytes(value, "Span.links")?, s)?,
            14 => dropped_links = varint(value, "Span.dropped_links_count")?,
            15 => read_status(bytes(value, "Span.status")?, &mut row)?,
            16 => row.flags = i64::from(fixed32(value, "Span.flags")?),
            _ => {}
        }
    }
    if !s.attributes.is_empty() {
        s.attributes.push(b'}');
    }
    push_counts(
        &mut s.attributes,
        &[
            ("otel.dropped_attributes_count", dropped_attributes),
            ("otel.dropped_events_count", dropped_events),
            ("otel.dropped_links_count", dropped_links),
        ],
    );
    close_array(&mut s.events);
    close_array(&mut s.links);
    row.attributes = non_empty(as_text(&s.attributes));
    row.events = non_empty(as_text(&s.events));
    row.links = non_empty(as_text(&s.links));
    row.trace_id = hex_byte_id(trace, &mut s.trace);
    row.span_id = hex_byte_id(span, &mut s.span);
    row.parent_span_id = hex_byte_id(parent, &mut s.parent);
    let tenant = resource_tenant.or(span_tenant.flatten());
    groups.push(tenant, origin, &row);
    Ok(())
}

/// Appends one `Span.Event` to the events array in `s.events`.
fn read_event(data: &[u8], s: &mut Scratch) -> Result<(), DatalakeError> {
    let (mut time, mut name, mut dropped) = (0, "", 0);
    s.item.clear();
    let mut fields = Fields::new(data);
    while let Some((number, value)) = fields.next()? {
        match number {
            1 => time = fixed64(value, "Span.Event.time_unix_nano")?,
            2 => name = string(value, "Span.Event.name")?,
            3 => {
                s.item.push(if s.item.is_empty() { b'{' } else { b',' });
                push_entry(&mut s.item, bytes(value, "Span.Event.attributes")?, 1)?;
            }
            4 => dropped = varint(value, "Span.Event.dropped_attributes_count")?,
            _ => {}
        }
    }
    if !s.item.is_empty() {
        s.item.push(b'}');
    }
    push_counts(&mut s.item, &[("otel.dropped_attributes_count", dropped)]);
    next_element(&mut s.events);
    push_event(&mut s.events, time, name, &s.item, &mut s.time);
    Ok(())
}

/// Appends one `Span.Link` to the links array in `s.links`.
fn read_link(data: &[u8], s: &mut Scratch) -> Result<(), DatalakeError> {
    let (mut trace, mut span, mut state): (&[u8], &[u8], &str) = (&[], &[], "");
    let (mut flags, mut dropped) = (0, 0);
    s.item.clear();
    let mut fields = Fields::new(data);
    while let Some((number, value)) = fields.next()? {
        match number {
            1 => trace = bytes(value, "Span.Link.trace_id")?,
            2 => span = bytes(value, "Span.Link.span_id")?,
            3 => state = string(value, "Span.Link.trace_state")?,
            4 => {
                s.item.push(if s.item.is_empty() { b'{' } else { b',' });
                push_entry(&mut s.item, bytes(value, "Span.Link.attributes")?, 1)?;
            }
            5 => dropped = varint(value, "Span.Link.dropped_attributes_count")?,
            6 => flags = i64::from(fixed32(value, "Span.Link.flags")?),
            _ => {}
        }
    }
    if !s.item.is_empty() {
        s.item.push(b'}');
    }
    push_counts(&mut s.item, &[("otel.dropped_attributes_count", dropped)]);
    next_element(&mut s.links);
    push_link(
        &mut s.links,
        hex_byte_id(trace, &mut s.link_trace),
        hex_byte_id(span, &mut s.link_span),
        state,
        flags,
        &s.item,
    );
    Ok(())
}

/// `Status`: field 1 is reserved (the deprecated code), 2 the message, 3 the code.
fn read_status<'a>(data: &'a [u8], row: &mut SpanRow<'a>) -> Result<(), DatalakeError> {
    let mut fields = Fields::new(data);
    while let Some((number, value)) = fields.next()? {
        match number {
            2 => row.status_message = string(value, "Status.message")?,
            3 => row.status_code = varint(value, "Status.code")?.cast_signed(),
            _ => {}
        }
    }
    Ok(())
}

/// One request: its groups and the encoding it was read in.
fn flatten_spans_request(
    body: &[u8],
    options: &OtlpOptions,
) -> Result<(Vec<TenantSpans>, OtlpEncoding), DatalakeError> {
    flatten_request(body, options, NAME, |data, encoding| {
        let mut groups = SpanGroups::new();
        if encoding == OtlpEncoding::Json {
            read_json(data, &options.tenant_attribute, &mut groups)?;
        } else {
            read_protobuf(data, &options.tenant_attribute, &mut groups)?;
        }
        groups.groups.finish()
    })
}

/// Flattens an OTLP traces export request (protobuf or JSON, optionally
/// compressed, as `options` says) into one row per span, grouped by the
/// string value of the resource attribute `options.tenant_attribute` (a span
/// attribute of that name is used when the resource has none; events and
/// links never decide the tenant). Groups come in tenant order, spans in
/// request order.
///
/// # Errors
///
/// [`DatalakeError::MalformedPayload`] when `body` cannot be decompressed or
/// is not a valid request in its encoding, or nests values deeper than
/// [`MAX_VALUE_DEPTH`](super::MAX_VALUE_DEPTH); [`DatalakeError::PayloadTooLarge`]
/// when it expands beyond `options.max_decompressed_bytes`.
pub fn flatten_spans(
    body: &[u8],
    options: &OtlpOptions,
) -> Result<Vec<TenantSpans>, DatalakeError> {
    flatten_spans_request(body, options).map(|(groups, _)| groups)
}

/// Flattens several traces requests (for example the records of one queue
/// batch) and merges their rows by tenant, in request order, so each tenant
/// is ingested once.
///
/// # Errors
///
/// [`DatalakeError::Storage`] if merging Arrow batches fails; unreadable
/// requests are reported in [`FlattenedRequests::malformed`] instead.
pub fn flatten_spans_many(
    bodies: &[&[u8]],
    options: &OtlpOptions,
) -> Result<FlattenedRequests, DatalakeError> {
    flatten_many(bodies, |body| flatten_spans_request(body, options))
}
