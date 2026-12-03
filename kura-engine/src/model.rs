//! Domain types, canonical ordering, Arrow schema, and error taxonomy.

use std::{collections::BTreeMap, sync::Arc};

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
    #[error("query concurrency limit reached: {0}")]
    RateLimited(String),
    #[error("query timed out: {0}")]
    QueryTimeout(String),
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
    /// Server-assigned change-feed stamp (`feed.rs`): never on the wire or in Parquet; kept in `cols`.
    #[serde(skip)] pub feed_ms: Option<i64>,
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

// ===========================================================================
// Wave 5A: Agent-native tree, sequence/trajectory, session, and diff models
// ===========================================================================

/// Predicate matching one span using row-aligned `ColsSidecar` metadata (zero Parquet reads).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SpanPredicate {
    #[serde(default)]
    pub agent: Option<String>,
    #[serde(default)]
    pub status: Option<String>,
    #[serde(default)]
    pub span_type: Option<String>,
    #[serde(default)]
    pub tool_name: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub min_duration_ms: Option<i64>,
    #[serde(default)]
    pub max_duration_ms: Option<i64>,
    #[serde(default)]
    pub min_input_tokens: Option<i32>,
    #[serde(default)]
    pub min_cost_usd: Option<f64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ToolCountRule {
    pub tool_name: String,
    #[serde(default)]
    pub min_count: Option<usize>,
    #[serde(default)]
    pub max_count: Option<usize>,
}

/// Checks chronological ordering between two span predicates inside one trace.
/// - `must_precede: true`: at least one `first` span occurs BEFORE a `second` span.
/// - `must_precede: false`: a `second` span occurs WITHOUT any earlier `first` span (violation finder!).
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OrderingRule {
    pub first: SpanPredicate,
    pub second: SpanPredicate,
    #[serde(default = "default_true")]
    pub must_precede: bool,
}

fn default_true() -> bool {
    true
}

/// Detects stuck agents whose input tokens keep growing across consecutive LLM steps.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StuckAgentRule {
    pub min_growing_steps: usize,
    #[serde(default)]
    pub require_no_final_ok: bool,
}

#[derive(Copy, Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ScoreCmp {
    Lt,
    Lte,
    Gt,
    Gte,
    Eq,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScoreFilter {
    #[serde(default)]
    pub key: Option<String>,
    #[serde(default)]
    pub cmp: Option<ScoreCmp>,
    #[serde(default)]
    pub value: Option<f64>,
    #[serde(default)]
    pub label: Option<String>,
}

/// Matches in-flight / stuck traces that have child spans but NO root span yet (`parent_span_id == None`).
/// Optional `idle_for_ms` restricts to traces whose newest span is at least that old (stuck agents).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OpenTraceRule {
    #[serde(default)]
    pub idle_for_ms: Option<i64>,
}

/// Request for `POST /v1/traces/query` (tree-aware + sequence + loop + stuck-agent + open + score queries).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TracePatternQuery {
    #[serde(default)]
    pub window_start_ms: Option<i64>,
    #[serde(default)]
    pub window_end_ms: Option<i64>,
    #[serde(default)]
    pub agent: Option<String>,
    #[serde(default)]
    pub root: Option<SpanPredicate>,
    #[serde(default)]
    pub any_child: Option<SpanPredicate>,
    #[serde(default)]
    pub any_node: Option<SpanPredicate>,
    #[serde(default)]
    pub no_node: Option<SpanPredicate>,
    #[serde(default)]
    pub tool_count: Option<ToolCountRule>,
    #[serde(default)]
    pub min_depth: Option<usize>,
    #[serde(default)]
    pub min_handoff_depth: Option<usize>,
    #[serde(default)]
    pub sequence: Vec<SpanPredicate>,
    /// Ordered step pattern with quantifiers, gaps, back-references, and absence rules.
    #[serde(default)]
    pub step_pattern: Option<crate::step_pattern::StepPattern>,
    #[serde(default)]
    pub ordering: Option<OrderingRule>,
    #[serde(default)]
    pub min_repeat_tool_loop: Option<usize>,
    #[serde(default)]
    pub stuck_agent: Option<StuckAgentRule>,
    #[serde(default)]
    pub score_filter: Option<ScoreFilter>,
    #[serde(default)]
    pub min_total_cost_usd: Option<f64>,
    #[serde(default)]
    pub open: Option<OpenTraceRule>,
    #[serde(default = "default_search_limit")]
    pub limit: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TracePatternHit {
    pub trace_id: String,
    pub thread_id: String,
    pub root_agent: String,
    pub root_status: String,
    pub start_time_ms: i64,
    pub end_time_ms: i64,
    pub span_count: usize,
    /// `Some(true)` if the trace has a true root (`parent_span_id == None`) or a covering local root
    /// (for services propagating an external `traceparent`), `Some(false)` if still open, `None` for legacy v1 runs.
    pub has_root: Option<bool>,
    pub max_depth: usize,
    pub max_handoff_depth: Option<usize>,
    pub max_repeat_tool_loop: usize,
    pub max_growing_token_streak: usize,
    pub total_tokens: i64,
    pub total_cost_usd: f64,
    pub matched_reasons: Vec<String>,
    /// Witness for `step_pattern` (absent unless the request set one).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step_match: Option<crate::step_pattern::StepMatch>,
    pub annotations: Vec<Annotation>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TracePatternResponse {
    pub total_matched_traces: usize,
    pub traces_scanned: usize,
    pub hits: Vec<TracePatternHit>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// Request for `POST /v1/threads/query` (session frustration & multi-turn thread analysis).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ThreadPatternQuery {
    #[serde(default)]
    pub agent: Option<String>,
    #[serde(default)]
    pub window_start_ms: Option<i64>,
    #[serde(default)]
    pub window_end_ms: Option<i64>,
    /// Match threads where the same non-empty prompt hash appeared >= N times across turns.
    #[serde(default)]
    pub min_repeated_prompts: Option<usize>,
    /// Match threads whose chronologically last span ended in `error` or `timeout`.
    #[serde(default)]
    pub ended_after_error: Option<bool>,
    #[serde(default)]
    pub min_traces: Option<usize>,
    /// Filter threads by attached thread-level OR trace-level evaluator scores / labels (`swarm:*`).
    #[serde(default)]
    pub score_filter: Option<ScoreFilter>,
    #[serde(default = "default_search_limit")]
    pub limit: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ThreadPatternHit {
    pub thread_id: String,
    pub agent: String,
    pub trace_count: usize,
    pub span_count: usize,
    pub max_repeated_prompt_count: usize,
    pub last_status: String,
    pub first_start_ms: i64,
    pub last_start_ms: i64,
    pub total_cost_usd: f64,
    #[serde(default)]
    pub annotations: Vec<Annotation>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ThreadPatternResponse {
    pub total_matched_threads: usize,
    pub hits: Vec<ThreadPatternHit>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// Request for `POST /v1/traces/diff` (compare two run trajectories step-by-step).
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TraceDiffRequest {
    pub trace_a: String,
    pub trace_b: String,
    /// Also align the two step lists (LCS over step signatures) and return `alignment`.
    #[serde(default)]
    pub align: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TraceStepSummary {
    pub step_index: usize,
    pub span_id: String,
    pub agent: String,
    pub name: String,
    pub span_type: String,
    pub tool_name: Option<String>,
    pub status: String,
    pub model: Option<String>,
    pub duration_ms: i64,
    pub input_tokens: i32,
    pub output_tokens: i32,
    pub cost_usd: f64,
    pub tool_io_hash: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TraceDiffResponse {
    pub trace_a: String,
    pub trace_b: String,
    pub first_divergence_step: Option<usize>,
    pub divergence_reason: Option<String>,
    pub tool_sequence_a: Vec<String>,
    pub tool_sequence_b: Vec<String>,
    pub tools_added: Vec<String>,
    pub tools_removed: Vec<String>,
    pub delta_spans: i64,
    pub delta_duration_ms: i64,
    pub delta_input_tokens: i64,
    pub delta_output_tokens: i64,
    pub delta_cost_usd: f64,
    pub steps_a: Vec<TraceStepSummary>,
    pub steps_b: Vec<TraceStepSummary>,
    /// Present only when the request set `"align": true`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alignment: Option<crate::trace_align::TraceAlignment>,
}

// ===========================================================================
// Wave 5B: Late-attached annotations, content retention, GDPR delete, export
// ===========================================================================

/// Immutable late-attached feedback, evaluator score, or human/swarm label on a trace, span, or thread.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Annotation {
    pub id: String,
    #[serde(default)]
    pub trace_id: Option<String>,
    #[serde(default)]
    pub span_id: Option<String>,
    #[serde(default)]
    pub thread_id: Option<String>,
    pub key: String,
    #[serde(default)]
    pub score: Option<f64>,
    #[serde(default)]
    pub label: Option<String>,
    #[serde(default)]
    pub comment: Option<String>,
    #[serde(default)]
    pub source: String,
    pub created_at_ms: i64,
    /// `CURRENT` generation that committed this annotation (0 = written before commit positions
    /// existed). Decides "latest wins" with `batch_index`; internal, not part of the JSON API.
    #[serde(skip)]
    pub commit_gen: u64,
    /// 0-based index of this annotation inside the batch it was posted in.
    #[serde(skip)]
    pub batch_index: u32,
}

/// Request payload for `POST /v1/annotations` (single or batch).
/// Must specify at least one of `trace_id` or `thread_id`; `span_id` requires `trace_id`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AnnotationInput {
    #[serde(default)]
    pub trace_id: Option<String>,
    #[serde(default)]
    pub span_id: Option<String>,
    #[serde(default)]
    pub thread_id: Option<String>,
    pub key: String,
    #[serde(default)]
    pub score: Option<f64>,
    #[serde(default)]
    pub label: Option<String>,
    #[serde(default)]
    pub comment: Option<String>,
    #[serde(default = "default_annotation_source")]
    pub source: String,
    #[serde(default)]
    pub idempotency_key: Option<String>,
}

fn default_annotation_source() -> String {
    "evaluator".into()
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AnnotationReceipt {
    pub annotation_run_id: String,
    pub generation: u64,
    pub annotations_added: usize,
}

/// Request payload for `POST /v1/admin/delete` (GDPR / PII targeted deletion).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeleteRequest {
    #[serde(default)]
    pub thread_id: Option<String>,
    #[serde(default)]
    pub trace_id: Option<String>,
    #[serde(default)]
    pub attr_path: Option<String>,
    #[serde(default)]
    pub attr_value: Option<String>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct DeleteReport {
    pub generation: u64,
    pub spans_deleted: usize,
    pub runs_rewritten: usize,
    pub runs_dropped: usize,
    pub annotations_deleted: usize,
    pub purged_immediately: bool,
    pub pending_physical_purge: usize,
}

/// Request payload for `POST /v1/admin/retention` (content-aware retention run).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetentionRequest {
    pub retention_days: u32,
    #[serde(default)]
    pub keep_errors: bool,
    #[serde(default)]
    pub keep_annotated: bool,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct RetentionReport {
    pub generation: u64,
    pub runs_dropped: usize,
    pub runs_rewritten: usize,
    pub spans_expired: usize,
    pub spans_kept: usize,
}

#[derive(Copy, Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ExportFormat {
    #[default]
    Jsonl,
    Parquet,
}

/// Request payload for `POST /v1/export` (turn search hits or trace IDs into an eval dataset).
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExportRequest {
    #[serde(default)]
    pub q: Option<String>,
    #[serde(default)]
    pub trace_ids: Vec<String>,
    #[serde(default)]
    pub format: ExportFormat,
    #[serde(default = "default_export_limit")]
    pub limit: usize,
    /// Paging: `""` starts a paged export; then pass back `X-Kura-Next-Cursor`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sample: Option<crate::cursor::SampleSpec>,
}

/// JSON-safe span wire representation using ULID strings for `trace_id`/`span_id`/`parent_span_id`
/// (avoids `u128` overflow in `serde_json::Value` and JS/jq/pandas float precision loss).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SpanDetailWireOut {
    pub trace_id: String,
    pub span_id: String,
    pub parent_span_id: Option<String>,
    pub thread_id: String,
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

impl From<Span> for SpanDetailWireOut {
    fn from(s: Span) -> Self {
        Self {
            trace_id: s.trace_id.to_ulid_string(),
            span_id: s.span_id.to_ulid_string(),
            parent_span_id: s.parent_span_id.map(SpanId::to_ulid_string),
            thread_id: s.thread_id.0,
            turn_index: s.turn_index,
            agent: s.agent,
            name: s.name,
            span_type: s.span_type,
            status: s.status,
            model: s.model,
            provider: s.provider,
            tool_name: s.tool_name,
            start_time_ms: s.start_time_ms,
            end_time_ms: s.end_time_ms,
            arrival_time_ms: s.arrival_time_ms,
            input_tokens: s.input_tokens,
            output_tokens: s.output_tokens,
            cost_usd: s.cost_usd,
            prompt: s.prompt,
            completion: s.completion,
            tool_io_text: s.tool_io_text,
            attributes_json: s.attributes_json,
        }
    }
}

/// Narrow trace span wire representation using ULID strings for `trace_id`/`span_id`/`parent_span_id`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TraceSpanWireOut {
    pub trace_id: String,
    pub span_id: String,
    pub parent_span_id: Option<String>,
    pub thread_id: String,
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

impl From<TraceSpan> for TraceSpanWireOut {
    fn from(s: TraceSpan) -> Self {
        Self {
            trace_id: s.trace_id.to_ulid_string(),
            span_id: s.span_id.to_ulid_string(),
            parent_span_id: s.parent_span_id.map(SpanId::to_ulid_string),
            thread_id: s.thread_id.0,
            turn_index: s.turn_index,
            agent: s.agent,
            name: s.name,
            span_type: s.span_type,
            status: s.status,
            start_time_ms: s.start_time_ms,
            end_time_ms: s.end_time_ms,
            prompt: s.prompt,
            completion: s.completion,
            tool_io_text: s.tool_io_text,
        }
    }
}

fn default_export_limit() -> usize {
    500
}

/// Narrow span metadata emitted on `GET /v1/tail` SSE `event: span` (no wide prompt/completion bodies).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TailSpanEvent {
    pub generation: u64,
    pub run_id: String,
    pub trace_id: String,
    pub thread_id: String,
    pub turn_index: i32,
    pub agent: String,
    pub name: String,
    pub span_type: String,
    pub status: String,
    pub model: Option<String>,
    pub provider: Option<String>,
    pub tool_name: Option<String>,
    pub start_time_ms: i64,
    pub duration_ms: i64,
    pub input_tokens: i32,
    pub output_tokens: i32,
    pub cost_usd: f64,
}

/// Gap notification emitted on `GET /v1/tail` SSE `event: gap` when a slow subscriber lags
/// or a replica misses a WAL run compacted between polls.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TailGapEvent {
    pub reason: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub skipped_batches: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub generation: Option<u64>,
}

// ===========================================================================
// Wave 7: Sidecar-only aggregate analytics (`POST /v1/aggregate` / `kura_aggregate`)
// ===========================================================================

#[derive(Copy, Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AggregateGrain {
    #[default]
    Spans,
    Traces,
    Threads,
}

fn default_aggregate_limit() -> usize {
    100
}

/// Request payload for `POST /v1/aggregate` and MCP `kura_aggregate`.
/// Runs sidecar-only rollups (`KRCL2` + `FTS v3` + `.kannot`, zero Parquet reads unless `q`
/// contains a quoted phrase) across `spans`, `traces`, or `threads`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AggregateRequest {
    /// Optional `/v1/search` filter expression restricting which spans enter the rollup.
    #[serde(default)]
    pub q: Option<String>,
    #[serde(default)]
    pub window_start_ms: Option<i64>,
    #[serde(default)]
    pub window_end_ms: Option<i64>,
    #[serde(default)]
    pub grain: AggregateGrain,
    /// Optional time bucket width (`1m`, `5m`, `15m`, `1h`, `6h`, `1d`).
    #[serde(default)]
    pub bucket: Option<String>,
    /// Up to 4 grouping dimensions: `agent`, `model`, `provider`, `tool_name`, `status`,
    /// `span_type`, `name`, `attr.<path>`, or `label.<key>`.
    #[serde(default)]
    pub group_by: Vec<String>,
    /// Optional annotation score keys (e.g. `["correctness"]`) to average per group.
    #[serde(default)]
    pub score_keys: Vec<String>,
    /// Sort order: `count` (default), `error_rate`, `p95_duration_ms`, `sum_cost_usd`,
    /// `sum_tokens`, or `bucket_start_ms`.
    #[serde(default)]
    pub sort_by: Option<String>,
    #[serde(default = "default_aggregate_limit")]
    pub limit: usize,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AggregateBucketRow {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bucket_start_ms: Option<i64>,
    pub group: BTreeMap<String, String>,
    pub count: u64,
    pub error_count: u64,
    pub error_rate: f64,
    pub p50_duration_ms: i64,
    pub p95_duration_ms: i64,
    pub p99_duration_ms: i64,
    pub avg_duration_ms: f64,
    pub sum_input_tokens: i64,
    pub sum_output_tokens: i64,
    pub sum_tokens: i64,
    pub avg_tokens: f64,
    pub sum_cost_usd: f64,
    pub avg_cost_usd: f64,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub avg_scores: BTreeMap<String, f64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AggregateResponse {
    pub grain: AggregateGrain,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bucket_ms: Option<i64>,
    pub total_items: u64,
    pub total_groups: usize,
    pub spans_scanned: usize,
    pub rows: Vec<AggregateBucketRow>,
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
