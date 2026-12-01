//! What every OTLP signal shares: request options and decompression, the
//! `AnyValue`/`KeyValue` model of OTLP/JSON, ids and times as text, tenant
//! grouping into Arrow rows, the contract generator, and the drivers that
//! read one request or merge many.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::{Read, Write as _};
use std::str::FromStr;
use std::sync::Arc;

use arrow::array::{ArrayRef, Float64Builder, Int64Builder, StringBuilder};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use chrono::{DateTime, Datelike, Timelike};
use serde::de::{self, Deserializer, Visitor};
use serde::Deserialize;
use serde_json::{json, Map, Value};

use crate::error::DatalakeError;

/// Deepest nesting of values (arrays and key-value lists inside attributes
/// or bodies) that a request may have, in either encoding. Deeper requests
/// are malformed.
pub const MAX_VALUE_DEPTH: usize = 24;

/// Default of [`OtlpOptions::max_decompressed_bytes`]: 64 MiB.
pub const DEFAULT_MAX_DECOMPRESSED_BYTES: usize = 64 << 20;

/// Encoding of an OTLP export request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum OtlpEncoding {
    /// JSON when the first non-blank byte (after decompression) is `{`,
    /// protobuf otherwise.
    #[default]
    Auto,
    /// OTLP/JSON (`application/json`).
    Json,
    /// OTLP/protobuf (`application/x-protobuf`): a serialized export request
    /// such as `ExportLogsServiceRequest`.
    Protobuf,
}

impl OtlpEncoding {
    /// `"auto"`, `"json"` or `"protobuf"`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Json => "json",
            Self::Protobuf => "protobuf",
        }
    }
}

impl FromStr for OtlpEncoding {
    type Err = DatalakeError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "auto" => Ok(Self::Auto),
            "json" => Ok(Self::Json),
            "protobuf" => Ok(Self::Protobuf),
            _ => Err(DatalakeError::config(format!(
                "OTLP encoding {s:?} is not one of 'auto', 'json', 'protobuf'"
            ))),
        }
    }
}

/// Compression of an OTLP export request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum OtlpCompression {
    /// gzip or zstd when the request starts with their magic bytes,
    /// uncompressed otherwise.
    #[default]
    Auto,
    /// Uncompressed.
    None,
    /// gzip (one or more members), as `Content-Encoding: gzip`.
    Gzip,
    /// zstd (one or more frames).
    Zstd,
}

impl OtlpCompression {
    /// `"auto"`, `"none"`, `"gzip"` or `"zstd"`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::None => "none",
            Self::Gzip => "gzip",
            Self::Zstd => "zstd",
        }
    }
}

impl FromStr for OtlpCompression {
    type Err = DatalakeError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "auto" => Ok(Self::Auto),
            "none" => Ok(Self::None),
            "gzip" => Ok(Self::Gzip),
            "zstd" => Ok(Self::Zstd),
            _ => Err(DatalakeError::config(format!(
                "OTLP compression {s:?} is not one of 'auto', 'none', 'gzip', 'zstd'"
            ))),
        }
    }
}

/// How [`flatten_logs`](super::flatten_logs) reads a request.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct OtlpOptions {
    /// Attribute that names the tenant: on the resource, or on the record
    /// when the resource has none. Default `tenant.id`.
    pub tenant_attribute: String,
    /// Default [`OtlpEncoding::Auto`].
    pub encoding: OtlpEncoding,
    /// Default [`OtlpCompression::Auto`].
    pub compression: OtlpCompression,
    /// Largest size a compressed request may expand to; above it the request
    /// fails with [`DatalakeError::PayloadTooLarge`] (a guard against
    /// compression bombs). Default [`DEFAULT_MAX_DECOMPRESSED_BYTES`].
    pub max_decompressed_bytes: usize,
}

impl OtlpOptions {
    /// Defaults, with the tenant in `tenant_attribute`.
    pub fn new(tenant_attribute: impl Into<String>) -> Self {
        Self {
            tenant_attribute: tenant_attribute.into(),
            encoding: OtlpEncoding::Auto,
            compression: OtlpCompression::Auto,
            max_decompressed_bytes: DEFAULT_MAX_DECOMPRESSED_BYTES,
        }
    }

    /// Reads requests in `encoding`.
    #[must_use]
    pub fn with_encoding(mut self, encoding: OtlpEncoding) -> Self {
        self.encoding = encoding;
        self
    }

    /// Reads requests compressed with `compression`.
    #[must_use]
    pub fn with_compression(mut self, compression: OtlpCompression) -> Self {
        self.compression = compression;
        self
    }

    /// Limits the size of a decompressed request.
    #[must_use]
    pub fn with_max_decompressed_bytes(mut self, bytes: usize) -> Self {
        self.max_decompressed_bytes = bytes;
        self
    }

    /// Strict OTLP/JSON, uncompressed: what the `*_json` functions read.
    pub(super) fn json(tenant_attribute: &str) -> Self {
        Self::new(tenant_attribute)
            .with_encoding(OtlpEncoding::Json)
            .with_compression(OtlpCompression::None)
    }
}

impl Default for OtlpOptions {
    fn default() -> Self {
        Self::new("tenant.id")
    }
}

/// Rows of one tenant, from one request or merged across several.
#[derive(Debug, Clone)]
pub struct TenantBatch {
    /// Value of the tenant attribute, `None` when a resource has none.
    pub tenant: Option<String>,
    /// One row per record, columns as in the signal's contract.
    pub batch: RecordBatch,
    /// Indices of the requests that contributed rows (always `[0]` for a
    /// single request).
    pub sources: Vec<usize>,
}

/// Outcome of flattening several requests, such as
/// [`flatten_logs_many`](super::flatten_logs_many).
#[derive(Debug)]
pub struct FlattenedRequests {
    /// Rows by tenant, merged across requests.
    pub tenants: Vec<TenantBatch>,
    /// Requests that could not be read, with their index and error; the
    /// other requests are flattened anyway.
    pub malformed: Vec<(usize, DatalakeError)>,
    /// Encoding each request was read in (`None` for unreadable ones).
    pub encodings: Vec<Option<OtlpEncoding>>,
}

/// Column type of a flattened record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Column {
    /// RFC 3339 text, stored as `timestamp(µs, UTC)` by the contract.
    Time,
    Text,
    /// JSON text (structured values and attribute maps).
    Json,
    Int,
    /// 64-bit float (`number` in the contract).
    Float,
}

/// Columns of a signal, in order: its contract and its rows come from them.
pub(super) type Columns = &'static [(&'static str, Column)];

/// JSON Schema properties of `columns`.
pub(super) fn properties(columns: Columns) -> Map<String, Value> {
    let mut properties = Map::new();
    for &(name, column) in columns {
        let property = match (name, column) {
            (_, Column::Time) => {
                json!({"type": "string", "format": "date-time", "x-dl-type": "timestamp"})
            }
            (_, Column::Int) => json!({"type": "integer"}),
            (_, Column::Float) => json!({"type": "number"}),
            (_, Column::Json) => json!({"type": "string", "contentMediaType": "application/json"}),
            ("trace_id", _) => json!({"type": "string", "pattern": "^[0-9a-f]{32}$"}),
            ("span_id" | "parent_span_id", _) => {
                json!({"type": "string", "pattern": "^[0-9a-f]{16}$"})
            }
            _ => json!({"type": "string"}),
        };
        properties.insert(name.to_owned(), property);
    }
    properties
}

/// A Bronze contract on draft 2020-12 (the columnar path) with `time`
/// required and, when `partition_by_event_time`, event-day partitions by it.
pub(super) fn contract(
    columns: Columns,
    time: &str,
    domain: &str,
    datatype: &str,
    schema_version: &str,
    compression: &str,
    partition_by_event_time: bool,
) -> Value {
    let mut contract = json!({
        "$schema": "https://json-schema.org/draft/2020-12/schema",
        "type": "object",
        "x-dl-domain": domain,
        "x-dl-datatype": datatype,
        "x-dl-schema_version": schema_version,
        "x-dl-compression": compression,
        "required": [time],
        "properties": properties(columns),
    });
    if partition_by_event_time {
        contract["x-dl-partition_by"] = json!(time);
    }
    contract
}

/// Builders of one tenant's rows: text columns (time, text and JSON),
/// integer and float columns, each in column order.
pub(super) struct Rows {
    columns: Columns,
    pub(super) text: Vec<StringBuilder>,
    pub(super) ints: Vec<Int64Builder>,
    pub(super) floats: Vec<Float64Builder>,
}

impl Rows {
    fn new(columns: Columns) -> Self {
        let count = |kind: fn(Column) -> bool| columns.iter().filter(|(_, c)| kind(*c)).count();
        Self {
            columns,
            text: (0..count(|c| !matches!(c, Column::Int | Column::Float)))
                .map(|_| StringBuilder::new())
                .collect(),
            ints: (0..count(|c| c == Column::Int))
                .map(|_| Int64Builder::new())
                .collect(),
            floats: (0..count(|c| c == Column::Float))
                .map(|_| Float64Builder::new())
                .collect(),
        }
    }

    fn finish(mut self) -> Result<RecordBatch, DatalakeError> {
        let (mut t, mut i, mut f) = (0, 0, 0);
        let mut fields = Vec::with_capacity(self.columns.len());
        let mut arrays: Vec<ArrayRef> = Vec::with_capacity(self.columns.len());
        for &(name, column) in self.columns {
            match column {
                Column::Int => {
                    fields.push(Field::new(name, DataType::Int64, true));
                    arrays.push(Arc::new(self.ints[i].finish()));
                    i += 1;
                }
                Column::Float => {
                    fields.push(Field::new(name, DataType::Float64, true));
                    arrays.push(Arc::new(self.floats[f].finish()));
                    f += 1;
                }
                Column::Time | Column::Text | Column::Json => {
                    fields.push(Field::new(name, DataType::Utf8, true));
                    arrays.push(Arc::new(self.text[t].finish()));
                    t += 1;
                }
            }
        }
        RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays)
            .map_err(|e| DatalakeError::storage("arrow", e.to_string()))
    }
}

/// Rows of a request by tenant, in order of first appearance.
pub(super) struct Groups {
    columns: Columns,
    tenants: Vec<(Option<String>, Rows)>,
    last: Option<usize>,
}

impl Groups {
    pub(super) fn new(columns: Columns) -> Self {
        Self {
            columns,
            tenants: Vec::new(),
            last: None,
        }
    }

    /// The rows of `tenant`, created on first use.
    pub(super) fn rows(&mut self, tenant: Option<&str>) -> &mut Rows {
        // Few tenants per request: a linear search beats hashing owned keys.
        let i = if let Some(i) = self
            .last
            .filter(|&i| self.tenants[i].0.as_deref() == tenant)
        {
            i
        } else if let Some(i) = self
            .tenants
            .iter()
            .position(|(t, _)| t.as_deref() == tenant)
        {
            i
        } else {
            self.tenants
                .push((tenant.map(str::to_owned), Rows::new(self.columns)));
            self.tenants.len() - 1
        };
        self.last = Some(i);
        &mut self.tenants[i].1
    }

    /// Groups in tenant order.
    pub(super) fn finish(mut self) -> Result<Vec<TenantBatch>, DatalakeError> {
        self.tenants.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        self.tenants
            .into_iter()
            .map(|(tenant, rows)| {
                Ok(TenantBatch {
                    tenant,
                    batch: rows.finish()?,
                    sources: vec![0],
                })
            })
            .collect()
    }
}

/// Resource and scope of the records being read.
pub(super) struct Origin<'a> {
    pub(super) service: Option<&'a str>,
    /// Resource attributes as JSON text.
    pub(super) resource: Option<&'a str>,
    pub(super) scope_name: Option<&'a str>,
    pub(super) scope_version: Option<&'a str>,
}

/// A 64-bit integer written as a JSON number or a string, as OTLP/JSON
/// allows; anything else reads as absent.
#[derive(Debug, Clone, Copy)]
pub(super) struct Int(pub(super) Option<i64>);

impl<'de> Deserialize<'de> for Int {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct IntVisitor;
        impl Visitor<'_> for IntVisitor {
            type Value = Int;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("an integer, or a string of digits")
            }
            fn visit_i64<E: de::Error>(self, v: i64) -> Result<Int, E> {
                Ok(Int(Some(v)))
            }
            fn visit_u64<E: de::Error>(self, v: u64) -> Result<Int, E> {
                Ok(Int(i64::try_from(v).ok()))
            }
            fn visit_f64<E: de::Error>(self, _: f64) -> Result<Int, E> {
                Ok(Int(None))
            }
            fn visit_bool<E: de::Error>(self, _: bool) -> Result<Int, E> {
                Ok(Int(None))
            }
            fn visit_str<E: de::Error>(self, v: &str) -> Result<Int, E> {
                Ok(Int(v.parse().ok()))
            }
        }
        d.deserialize_any(IntVisitor)
    }
}

pub(super) fn int(v: Option<Int>) -> i64 {
    v.and_then(|Int(v)| v).unwrap_or(0)
}

/// Unsigned nanoseconds since the epoch, as a number or a string.
#[derive(Debug, Clone, Copy)]
pub(super) struct Nanos(Option<u64>);

impl<'de> Deserialize<'de> for Nanos {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Int::deserialize(d).map(|Int(v)| Nanos(v.and_then(|n| u64::try_from(n).ok())))
    }
}

pub(super) fn nanos(v: Option<Nanos>) -> u64 {
    v.and_then(|Nanos(v)| v).unwrap_or(0)
}

/// A double written as a JSON number, or as a string (`"NaN"`, `"Infinity"`,
/// `"-Infinity"` or digits) as the protobuf JSON mapping allows.
#[derive(Debug, Clone, Copy)]
pub(super) struct Double(f64);

impl<'de> Deserialize<'de> for Double {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct DoubleVisitor;
        impl Visitor<'_> for DoubleVisitor {
            type Value = Double;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a number, or a string")
            }
            fn visit_f64<E: de::Error>(self, v: f64) -> Result<Double, E> {
                Ok(Double(v))
            }
            #[allow(clippy::cast_precision_loss)] // As JSON number parsing does.
            fn visit_i64<E: de::Error>(self, v: i64) -> Result<Double, E> {
                Ok(Double(v as f64))
            }
            #[allow(clippy::cast_precision_loss)]
            fn visit_u64<E: de::Error>(self, v: u64) -> Result<Double, E> {
                Ok(Double(v as f64))
            }
            fn visit_str<E: de::Error>(self, v: &str) -> Result<Double, E> {
                Ok(Double(match v {
                    "Infinity" => f64::INFINITY,
                    "-Infinity" => f64::NEG_INFINITY,
                    _ => v.parse().unwrap_or(f64::NAN),
                }))
            }
        }
        d.deserialize_any(DoubleVisitor)
    }
}

#[derive(Deserialize, Default)]
pub(super) struct Attributes<'a> {
    #[serde(borrow, default)]
    pub(super) attributes: Vec<KeyValue<'a>>,
}

#[derive(Deserialize, Default)]
pub(super) struct Scope<'a> {
    #[serde(borrow, default)]
    pub(super) name: Option<Cow<'a, str>>,
    #[serde(borrow, default)]
    pub(super) version: Option<Cow<'a, str>>,
}

#[derive(Deserialize)]
pub(super) struct KeyValue<'a> {
    #[serde(borrow)]
    key: Cow<'a, str>,
    #[serde(borrow, default)]
    value: Option<AnyValue<'a>>,
}

#[derive(Deserialize, Default)]
pub(super) struct AnyValue<'a> {
    #[serde(borrow, default, rename = "stringValue", alias = "string_value")]
    pub(super) string: Option<Cow<'a, str>>,
    #[serde(default, rename = "boolValue", alias = "bool_value")]
    boolean: Option<bool>,
    #[serde(default, rename = "intValue", alias = "int_value")]
    int: Option<Int>,
    #[serde(default, rename = "doubleValue", alias = "double_value")]
    double: Option<Double>,
    #[serde(borrow, default, rename = "arrayValue", alias = "array_value")]
    array: Option<Values<'a, AnyValue<'a>>>,
    #[serde(borrow, default, rename = "kvlistValue", alias = "kvlist_value")]
    kvlist: Option<Values<'a, KeyValue<'a>>>,
    #[serde(borrow, default, rename = "bytesValue", alias = "bytes_value")]
    bytes: Option<Cow<'a, str>>,
}

#[derive(Deserialize)]
#[serde(bound(deserialize = "T: Deserialize<'de>"))]
struct Values<'a, T> {
    #[serde(default = "Vec::new")]
    values: Vec<T>,
    #[serde(skip)]
    _borrow: std::marker::PhantomData<&'a ()>,
}

/// Start of every message about a request's content. The readers do not
/// know the signal: [`flatten_request`] names it (`OTLP logs request ...`).
pub(super) const REQUEST: &str = "OTLP request";

pub(super) fn malformed(reason: impl Into<String>) -> DatalakeError {
    DatalakeError::MalformedPayload {
        reason: reason.into(),
    }
}

pub(super) fn too_deep() -> DatalakeError {
    malformed(format!(
        "{REQUEST} nests values deeper than {MAX_VALUE_DEPTH} levels"
    ))
}

/// `error` with [`REQUEST`] at the start of its message replaced by the
/// signal's own name (`"OTLP logs request"`).
fn for_signal(error: DatalakeError, name: &str) -> DatalakeError {
    match error {
        DatalakeError::MalformedPayload { reason } => match reason.strip_prefix(REQUEST) {
            Some(rest) => malformed(format!("{name}{rest}")),
            None => DatalakeError::MalformedPayload { reason },
        },
        other => other,
    }
}

/// JSON text of a string, escaped. Writing to a `Vec` cannot fail.
pub(super) fn push_json_str(out: &mut Vec<u8>, s: &str) {
    let _ = serde_json::to_writer(&mut *out, s);
}

/// JSON text of a double; non-finite values are `null`.
pub(super) fn push_double(out: &mut Vec<u8>, d: f64) {
    let _ = serde_json::to_writer(&mut *out, &d);
}

/// An OTLP `AnyValue` at nesting `depth` as plain JSON (bytes stay base64 text).
pub(super) fn push_any(
    out: &mut Vec<u8>,
    v: &AnyValue<'_>,
    depth: usize,
) -> Result<(), DatalakeError> {
    if depth > MAX_VALUE_DEPTH {
        return Err(too_deep());
    }
    if let Some(s) = &v.string {
        push_json_str(out, s);
    } else if let Some(b) = v.boolean {
        out.extend_from_slice(if b { b"true" } else { b"false" });
    } else if let Some(Int(i)) = v.int {
        match i {
            Some(i) => {
                let _ = write!(out, "{i}");
            }
            None => out.extend_from_slice(b"null"),
        }
    } else if let Some(Double(d)) = v.double {
        push_double(out, d);
    } else if let Some(a) = &v.array {
        out.push(b'[');
        for (n, item) in a.values.iter().enumerate() {
            if n > 0 {
                out.push(b',');
            }
            push_any(out, item, depth + 1)?;
        }
        out.push(b']');
    } else if let Some(kv) = &v.kvlist {
        push_key_values(out, &kv.values, depth + 1)?;
    } else if let Some(b) = &v.bytes {
        push_json_str(out, b);
    } else {
        out.extend_from_slice(b"null");
    }
    Ok(())
}

fn push_key_values(
    out: &mut Vec<u8>,
    items: &[KeyValue<'_>],
    depth: usize,
) -> Result<(), DatalakeError> {
    out.push(b'{');
    for (n, kv) in items.iter().enumerate() {
        if n > 0 {
            out.push(b',');
        }
        push_json_str(out, &kv.key);
        out.push(b':');
        match &kv.value {
            Some(v) => push_any(out, v, depth)?,
            None => out.extend_from_slice(b"null"),
        }
    }
    out.push(b'}');
    Ok(())
}

/// Attributes as JSON text in `out` (cleared first); `false` when empty.
pub(super) fn attributes_json(
    out: &mut Vec<u8>,
    items: &[KeyValue<'_>],
) -> Result<bool, DatalakeError> {
    out.clear();
    if items.is_empty() {
        return Ok(false);
    }
    push_key_values(out, items, 1)?;
    Ok(true)
}

/// Adds `"key":count` members for the counts above zero to the JSON object
/// in `out` (an empty `out` has no object yet).
pub(super) fn push_counts(out: &mut Vec<u8>, counts: &[(&str, u64)]) {
    for &(key, count) in counts {
        if count == 0 {
            continue;
        }
        if out.is_empty() {
            out.push(b'{');
        } else {
            out.pop(); // the closing brace
            out.push(b',');
        }
        push_json_str(out, key);
        let _ = write!(out, ":{count}}}");
    }
}

/// The string value of attribute `key`.
pub(super) fn string_attribute<'a>(items: &'a [KeyValue<'_>], key: &str) -> Option<&'a str> {
    items
        .iter()
        .find(|kv| kv.key == key)
        .and_then(|kv| kv.value.as_ref()?.string.as_deref())
}

/// Nanoseconds as RFC 3339 text with microseconds in `out` (cleared first);
/// `false` for zero (unset) or out of range.
pub(super) fn time_text(out: &mut String, nanos: u64) -> bool {
    out.clear();
    if nanos == 0 {
        return false;
    }
    let (Ok(secs), Ok(sub)) = (
        i64::try_from(nanos / 1_000_000_000),
        u32::try_from(nanos % 1_000_000_000),
    ) else {
        return false;
    };
    let Some(t) = DateTime::from_timestamp(secs, sub) else {
        return false;
    };
    // Written field by field: much cheaper than interpreting a format
    // string twice per record.
    let _ = write!(
        out,
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:06}Z",
        t.year(),
        t.month(),
        t.day(),
        t.hour(),
        t.minute(),
        t.second(),
        t.timestamp_subsec_micros()
    );
    true
}

pub(super) fn non_empty(s: &str) -> Option<&str> {
    (!s.is_empty()).then_some(s)
}

/// Lowercase hex id (OTLP/JSON ids are hex; some exporters use uppercase);
/// `None` when empty or all zeros (an invalid id).
pub(super) fn hex_id<'a>(s: Option<&'a str>, buf: &'a mut String) -> Option<&'a str> {
    let s = s.filter(|s| s.bytes().any(|b| b != b'0'))?;
    if s.bytes().any(|b| b.is_ascii_uppercase()) {
        buf.clear();
        buf.extend(s.chars().map(|c| c.to_ascii_lowercase()));
        Some(buf.as_str())
    } else {
        Some(s)
    }
}

/// Lowercase hex of a binary id; `None` when empty or all zeros.
pub(super) fn hex_byte_id<'a>(id: &[u8], buf: &'a mut String) -> Option<&'a str> {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    if id.iter().all(|&b| b == 0) {
        return None;
    }
    buf.clear();
    for &b in id {
        buf.push(char::from(HEX[usize::from(b >> 4)]));
        buf.push(char::from(HEX[usize::from(b & 0x0f)]));
    }
    Some(buf.as_str())
}

pub(super) fn as_text(bytes: &[u8]) -> &str {
    // The JSON writers above only produce UTF-8.
    std::str::from_utf8(bytes).unwrap_or_default()
}

pub(super) fn first_non_blank(data: &[u8]) -> Option<u8> {
    data.iter().copied().find(|b| !b.is_ascii_whitespace())
}

const GZIP_MAGIC: [u8; 2] = [0x1f, 0x8b];
const ZSTD_MAGIC: [u8; 4] = [0x28, 0xb5, 0x2f, 0xfd];

/// The request decompressed, at most `limit` bytes.
fn decompress(
    body: &[u8],
    compression: OtlpCompression,
    limit: usize,
) -> Result<Cow<'_, [u8]>, DatalakeError> {
    let compression = match compression {
        OtlpCompression::Auto if body.starts_with(&GZIP_MAGIC) => OtlpCompression::Gzip,
        OtlpCompression::Auto if body.starts_with(&ZSTD_MAGIC) => OtlpCompression::Zstd,
        OtlpCompression::Auto => OtlpCompression::None,
        c => c,
    };
    // Start from the size the stream declares, bounded so that a forged size
    // cannot reserve much memory.
    let capacity = |declared: Option<u64>| {
        declared
            .and_then(|n| usize::try_from(n).ok())
            .unwrap_or(body.len().saturating_mul(4))
            .min(limit)
            .min(body.len().saturating_mul(64))
    };
    match compression {
        OtlpCompression::Gzip => {
            // ISIZE: the last member's size modulo 2^32.
            let declared = body
                .len()
                .checked_sub(4)
                .and_then(|start| body.get(start..))
                .and_then(|tail| <[u8; 4]>::try_from(tail).ok())
                .map(|size| u64::from(u32::from_le_bytes(size)));
            read_limited(
                flate2::read::MultiGzDecoder::new(body),
                capacity(declared),
                limit,
                "gzip",
            )
        }
        OtlpCompression::Zstd => {
            let declared = zstd::zstd_safe::get_frame_content_size(body).ok().flatten();
            let decoder = zstd::stream::read::Decoder::with_buffer(body)
                .map_err(|e| malformed(format!("cannot decompress the zstd OTLP request: {e}")))?;
            read_limited(decoder, capacity(declared), limit, "zstd")
        }
        OtlpCompression::Auto | OtlpCompression::None => Ok(Cow::Borrowed(body)),
    }
}

fn read_limited(
    reader: impl Read,
    capacity: usize,
    limit: usize,
    codec: &str,
) -> Result<Cow<'static, [u8]>, DatalakeError> {
    let mut out = Vec::with_capacity(capacity);
    let cap = u64::try_from(limit).unwrap_or(u64::MAX).saturating_add(1);
    reader
        .take(cap)
        .read_to_end(&mut out)
        .map_err(|e| malformed(format!("cannot decompress the {codec} OTLP request: {e}")))?;
    if out.len() > limit {
        return Err(DatalakeError::PayloadTooLarge { limit });
    }
    Ok(Cow::Owned(out))
}

/// One request of the signal called `name` (`"OTLP logs request"`): it is
/// decompressed, its encoding chosen, and `read` turns it into rows.
pub(super) fn flatten_request(
    body: &[u8],
    options: &OtlpOptions,
    name: &str,
    read: impl FnOnce(&[u8], OtlpEncoding) -> Result<Vec<TenantBatch>, DatalakeError>,
) -> Result<(Vec<TenantBatch>, OtlpEncoding), DatalakeError> {
    let data = decompress(body, options.compression, options.max_decompressed_bytes)?;
    let encoding = match options.encoding {
        OtlpEncoding::Auto if first_non_blank(&data) == Some(b'{') => OtlpEncoding::Json,
        OtlpEncoding::Auto => OtlpEncoding::Protobuf,
        e => e,
    };
    let groups = read(&data, encoding).map_err(|e| for_signal(e, name))?;
    Ok((groups, encoding))
}

/// Flattens independent requests on every core with `flatten`, then merges
/// their rows by tenant, in request order, so each tenant is ingested once.
pub(super) fn flatten_many(
    bodies: &[&[u8]],
    flatten: impl Fn(&[u8]) -> Result<(Vec<TenantBatch>, OtlpEncoding), DatalakeError> + Sync,
) -> Result<FlattenedRequests, DatalakeError> {
    use rayon::prelude::*;

    let flattened: Vec<_> = bodies.par_iter().map(|body| flatten(body)).collect();
    let mut groups: BTreeMap<Option<String>, (Vec<RecordBatch>, Vec<usize>)> = BTreeMap::new();
    let mut malformed = Vec::new();
    let mut encodings = Vec::with_capacity(bodies.len());
    for (index, result) in flattened.into_iter().enumerate() {
        match result {
            Ok((parts, encoding)) => {
                encodings.push(Some(encoding));
                for part in parts {
                    let (batches, sources) = groups.entry(part.tenant).or_default();
                    batches.push(part.batch);
                    sources.push(index);
                }
            }
            Err(e) => {
                encodings.push(None);
                malformed.push((index, e));
            }
        }
    }
    let tenants = groups
        .into_iter()
        .map(|(tenant, (batches, sources))| {
            let batch = if batches.len() == 1 {
                batches.into_iter().next().unwrap_or_else(|| unreachable!())
            } else {
                arrow::compute::concat_batches(&batches[0].schema(), &batches)
                    .map_err(|e| DatalakeError::storage("arrow", e.to_string()))?
            };
            Ok(TenantBatch {
                tenant,
                batch,
                sources,
            })
        })
        .collect::<Result<_, DatalakeError>>()?;
    Ok(FlattenedRequests {
        tenants,
        malformed,
        encodings,
    })
}
