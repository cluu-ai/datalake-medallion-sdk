//! OpenTelemetry logs and traces: OTLP export requests flattened into Arrow rows.
//!
//! An OTLP request nests its records under resources and scopes
//! (`resourceLogs → scopeLogs → logRecords`, `resourceSpans → scopeSpans →
//! spans`). [`flatten_logs`] turns a logs request into one row per log record,
//! with the columns of the
//! [OpenTelemetry Logs Data Model](https://opentelemetry.io/docs/specs/otel/logs/data-model/),
//! and [`flatten_spans`] a traces request into one row per span. Rows are
//! grouped by the tenant named in a resource attribute (or, when the resource
//! has none, in the record's or span's own attributes) and go straight into
//! the SDK's columnar path; [`logs_contract`] and [`spans_contract`] are the
//! matching contracts.
//!
//! Both OTLP encodings give the same rows: OTLP/protobuf (a serialized
//! `ExportLogsServiceRequest` or `ExportTraceServiceRequest`, what OTLP
//! exporters and the Collector's S3 exporter write by default) and OTLP/JSON,
//! each optionally gzip or zstd compressed ([`OtlpOptions`]). In JSON, field
//! names are read in the lowerCamelCase of the encoding and in the original
//! `snake_case` as the specification allows, trace and span ids are hex text,
//! 64-bit integers may be numbers or strings and enums numbers or names.
//!
//! Values that protobuf cannot tell apart from "unset" are null in both
//! encodings: a zero time, severity number, flags, span kind or status code;
//! an empty text, scope name or version; an empty or all-zero trace or span id.

mod common;
mod logs;
mod protobuf;
mod spans;
#[cfg(test)]
mod transcode;

pub use common::{
    FlattenedRequests, OtlpCompression, OtlpEncoding, OtlpOptions, TenantBatch,
    DEFAULT_MAX_DECOMPRESSED_BYTES, MAX_VALUE_DEPTH,
};
pub use logs::{
    flatten_logs, flatten_logs_json, flatten_logs_json_many, flatten_logs_many, logs_contract,
    TenantLogs,
};
pub use spans::{flatten_spans, flatten_spans_many, spans_contract, TenantSpans};

// What the tests reach through `use super::*`.
#[cfg(test)]
use {
    crate::error::DatalakeError,
    arrow::{array::ArrayRef, datatypes::DataType, record_batch::RecordBatch},
    logs::COLUMNS,
    serde_json::{json, Value},
    std::io::Write as _,
    std::sync::Arc,
};

#[cfg(test)]
mod spans_tests;
#[cfg(test)]
mod tests;
