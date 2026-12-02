//! Domain types, canonical ordering, Arrow schema, and error taxonomy.

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use ulid::Ulid;

pub type Result<T> = std::result::Result<T, KuraError>;

#[derive(Debug, Error)]
pub enum KuraError {
    #[error("invalid input: {0}")]
    InvalidInput(String),
    #[error("read-only replica: {0}")]
    ReadOnly(String),
    #[error("storage unavailable: {0}")]
    StorageUnavailable(String),
    #[error("manifest conflict: {0}")]
    ManifestConflict(String),
    #[error("corrupt data: {0}")]
    CorruptData(String),
    #[error("internal error: {0}")]
    Internal(String),
}

/// Canonical 128-bit TraceId rendered as 26-char Crockford Base32 ULID.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
pub struct TraceId(pub u128);

fn parse_hex_u128(s: &str, expected_bytes: usize) -> Option<u128> {
    if s.len() != expected_bytes * 2 {
        return None;
    }
    let bytes = s.as_bytes();
    let mut val = 0u128;
    for &b in bytes {
        let digit = match b {
            b'0'..=b'9' => (b - b'0') as u128,
            b'a'..=b'f' => (b - b'a' + 10) as u128,
            b'A'..=b'F' => (b - b'A' + 10) as u128,
            _ => return None,
        };
        val = (val << 4) | digit;
    }
    Some(val)
}

impl TraceId {
    /// Accepts either a 26-char Crockford Base32 ULID or a standard 32-char OTel hex trace ID.
    pub fn parse(s: &str) -> Result<Self> {
        if let Ok(u) = Ulid::from_string(s) {
            return Ok(Self(u.0));
        }
        if let Some(val) = parse_hex_u128(s, 16) {
            if val != 0 {
                return Ok(Self(val));
            }
        }
        Err(KuraError::InvalidInput(format!(
            "invalid trace_id '{s}' (expected 26-char ULID or 32-char hex)"
        )))
    }

    pub fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(u128::from_be_bytes(bytes))
    }

    pub fn to_ulid_string(self) -> String {
        Ulid(self.0).to_string()
    }
}

/// Canonical 128-bit SpanId rendered as 26-char Crockford Base32 ULID.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
pub struct SpanId(pub u128);

impl SpanId {
    /// Accepts either a 26-char Crockford Base32 ULID or a standard 16-char OTel hex span ID.
    pub fn parse(s: &str) -> Result<Self> {
        if let Ok(u) = Ulid::from_string(s) {
            return Ok(Self(u.0));
        }
        if let Some(val) = parse_hex_u128(s, 8) {
            if val != 0 {
                return Ok(Self(val));
            }
        }
        Err(KuraError::InvalidInput(format!(
            "invalid span_id '{s}' (expected 26-char ULID or 16-char hex)"
        )))
    }

    pub fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(u128::from_be_bytes(bytes))
    }

    /// Left-pad an 8-byte OTLP wire span ID into 16 bytes (matching Zenith/harness bijection).
    pub fn from_otlp_8(bytes: &[u8]) -> Self {
        let mut buf = [0u8; 16];
        let n = bytes.len().min(8);
        buf[16 - n..].copy_from_slice(&bytes[..n]);
        Self(u128::from_be_bytes(buf))
    }

    pub fn to_ulid_string(self) -> String {
        Ulid(self.0).to_string()
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, Serialize, Deserialize)]
pub struct ThreadId(pub String);

/// Canonical AI agent span matching the frozen Phase 1 generator and oracle schema.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Span {
    pub trace_id: TraceId,
    pub span_id: SpanId,
    pub parent_span_id: Option<SpanId>,
    pub thread_id: ThreadId,
    pub turn_index: i32,
    pub agent: String,
    pub name: String,
    pub span_type: String,
    pub status: String,
    pub model: Option<String>,
    pub provider: Option<String>,
    pub tool_name: Option<String>,
    pub start_time_ms: i64,
    pub end_time_ms: i64,
    pub arrival_time_ms: i64,
    pub input_tokens: i32,
    pub output_tokens: i32,
    pub cost_usd: f64,
    pub prompt: Option<String>,
    pub completion: Option<String>,
    pub tool_io_text: Option<String>,
    pub attributes_json: String,
}

impl Span {
    /// Single source of truth for thread-major physical row order (grafted from Candidate 1):
    /// keeps every trace contiguous inside its thread so Q(a) and Q(d) each read 1 row group.
    pub fn physical_sort_key(&self) -> (&str, i32, TraceId, i64, SpanId) {
        (
            self.thread_id.0.as_str(),
            self.turn_index,
            self.trace_id,
            self.start_time_ms,
            self.span_id,
        )
    }

    pub fn approx_raw_bytes(&self) -> usize {
        self.prompt.as_ref().map_or(0, String::len)
            + self.completion.as_ref().map_or(0, String::len)
            + self.tool_io_text.as_ref().map_or(0, String::len)
            + self.attributes_json.len()
            + 128
    }
}

/// Validated ingest batch. Optional `batch_id` enables idempotent retry receipts.
#[derive(Clone, Debug)]
pub struct SpanBatch {
    pub batch_id: Option<String>,
    pub spans: Vec<Span>,
}

/// Query (b) predicate.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct MetadataFilter {
    pub agent: String,
    pub status: String,
    pub window_start_ms: i64,
    pub window_end_ms: i64,
    pub top_k: usize,
}

/// Narrow projection for Query (b) — structurally omits wide payload fields.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct MetadataRow {
    pub trace_id: String,
    pub span_id: String,
    pub start_time_ms: i64,
    pub name: String,
    pub status: String,
    pub agent: String,
}

/// Projected span returned by trace (Query a) and thread (Query d) reads.
/// Distinct from `Span` so callers never observe invented default values for unprojected columns.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TraceSpan {
    pub trace_id: TraceId,
    pub span_id: SpanId,
    pub parent_span_id: Option<SpanId>,
    pub thread_id: ThreadId,
    pub turn_index: i32,
    pub agent: String,
    pub name: String,
    pub span_type: String,
    pub status: String,
    pub start_time_ms: i64,
    pub end_time_ms: i64,
    pub prompt: Option<String>,
    pub completion: Option<String>,
    pub tool_io_text: Option<String>,
}

/// Output row for Query (c) FTS + GROUP BY agent.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct AgentCount {
    pub agent: String,
    pub match_count: u64,
}

/// Summary row for listing recent conversation threads (`GET /v1/threads`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ThreadSummary {
    pub thread_id: String,
    pub agent: String,
    pub root_trace_id: String,
    pub trace_count: u32,
    pub span_count: u32,
    pub error_count: u32,
    pub first_start_ms: i64,
    pub last_start_ms: i64,
}

/// Matching span hit with centered text snippet (`GET /v1/search/spans`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SearchSpanHit {
    pub trace_id: String,
    pub span_id: String,
    pub thread_id: String,
    pub turn_index: i32,
    pub agent: String,
    pub name: String,
    pub span_type: String,
    pub status: String,
    pub start_time_ms: i64,
    pub end_time_ms: i64,
    pub matched_field: String,
    pub snippet: String,
}

/// Response for `GET /v1/search/spans?q=...`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SearchSpansResponse {
    pub query: String,
    pub total_matches: u64,
    pub by_agent: Vec<AgentCount>,
    pub hits: Vec<SearchSpanHit>,
}

/// Counting strategy for `POST /v1/search`.
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SearchCountMode {
    /// Verify all candidate rows so `total_matches` and `groups` are 100% exact.
    #[default]
    Exact,
    /// Verify only enough newest rows to fill `limit` and return an upper bound for remaining candidates.
    Bound,
    /// Stop as soon as `limit` newest verified hits are collected (fastest for interactive queries).
    None,
}

/// Return granularity for `POST /v1/search`.
#[derive(Copy, Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SearchReturnMode {
    #[default]
    Spans,
    Traces,
}

/// Request payload for `POST /v1/search`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SearchRequest {
    pub q: String,
    #[serde(default = "default_search_limit")]
    pub limit: usize,
    #[serde(default)]
    pub count: SearchCountMode,
    #[serde(default)]
    pub group_by: Option<String>,
    #[serde(default, rename = "return")]
    pub return_mode: SearchReturnMode,
}

fn default_search_limit() -> usize {
    50
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct GroupCount {
    pub key: String,
    pub match_count: u64,
}

/// Response for `POST /v1/search`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct SearchResponse {
    pub query: String,
    pub total_matches: u64,
    pub count_is_exact: bool,
    pub total_matches_upper_bound: u64,
    pub verified_rows: u64,
    pub group_by: String,
    pub groups: Vec<GroupCount>,
    pub hits: Vec<SearchSpanHit>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CommitReceipt {
    pub run_id: String,
    pub generation: u64,
    pub spans_accepted: usize,
    pub object_bytes: u64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct GcReport {
    pub runs_expired: usize,
    pub orphans_deleted: usize,
    #[serde(default)]
    pub delete_failures: usize,
}

/// Canonical Arrow schema matching `src/kura_bench/generator.py::SPAN_ARROW_SCHEMA`.
pub fn span_arrow_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("trace_id", DataType::Utf8, false),
        Field::new("span_id", DataType::Utf8, false),
        Field::new("parent_span_id", DataType::Utf8, true),
        Field::new("thread_id", DataType::Utf8, false),
        Field::new("turn_index", DataType::Int32, false),
        Field::new("agent", DataType::Utf8, false),
        Field::new("name", DataType::Utf8, false),
        Field::new("span_type", DataType::Utf8, false),
        Field::new("status", DataType::Utf8, false),
        Field::new("model", DataType::Utf8, true),
        Field::new("provider", DataType::Utf8, true),
        Field::new("tool_name", DataType::Utf8, true),
        Field::new("start_time_ms", DataType::Int64, false),
        Field::new("end_time_ms", DataType::Int64, false),
        Field::new("arrival_time_ms", DataType::Int64, false),
        Field::new("input_tokens", DataType::Int32, false),
        Field::new("output_tokens", DataType::Int32, false),
        Field::new("cost_usd", DataType::Float64, false),
        Field::new("prompt", DataType::LargeUtf8, true),
        Field::new("completion", DataType::LargeUtf8, true),
        Field::new("tool_io_text", DataType::LargeUtf8, true),
        Field::new("attributes_json", DataType::LargeUtf8, false),
    ]))
}
