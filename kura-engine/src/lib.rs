//! Kura — S3-backed storage and query engine for AI agent traces.
//!
//! Public API surface is intentionally narrow and deep: callers interact with [`Kura`],
//! typed domain rows, and boundary decoders without touching S3 keys, Parquet layouts,
//! or manifest internals.

mod access_log;
mod aggregate;
mod aggregate_util;
mod annotation_check;
mod annotation_order;
pub mod auth;
mod bloom;
mod bloom_load;
mod catalog;
mod changes;
pub mod check_store;
mod cursor;
mod dedup;
mod disk_cache;
mod engine;
mod export;
mod feed;
#[cfg(any(test, feature = "fuzzing"))]
#[doc(hidden)]
pub mod fuzz_api;
mod hits;
mod http_util;
mod index;
mod infix;
mod local_store;
pub mod mcp;
mod mcp_budget;
mod mcp_diff;
mod mcp_hints;
mod mcp_lists;
mod mcp_schema;
mod mcp_spans;
mod metrics;
mod model;
mod paged_search;
mod pagesize;
mod attr_cmp;
mod attr_metrics;
mod promoted_view;
mod promoted_attrs;
mod span_parquet;
mod par_decode;
mod parquet_guard;
mod query;
mod rules;
mod rules_eval;
mod rules_http;
mod rules_mcp;
mod rules_watch;
mod run;
mod search;
mod sidecar_guard;
mod span_field;
mod span_render;
mod span_wire;
#[cfg(feature = "sql")]
mod sql;
#[cfg(feature = "sql")]
mod sql_cancel;
#[cfg(feature = "sql")]
mod sql_guard;
mod sql_http;
#[cfg(feature = "sql")]
mod sql_limits;
#[cfg(feature = "sql")]
mod sql_mcp;
#[cfg(feature = "sql")]
mod sql_store;
#[cfg(feature = "sql")]
mod sql_views;
mod step_order;
mod step_pattern;
pub mod server;
mod store;
mod text_escape;
mod trace_align;
mod trace_load;
mod traj_span;
mod trajectory;
mod variants;
mod wire;
#[cfg(test)]
mod bloom_external_tests;
#[cfg(test)]
mod auth_tests;
#[cfg(test)]
mod cas_conflict_tests;
#[cfg(test)]
mod check_store_tests;
#[cfg(test)]
mod s3_mock;
#[cfg(all(test, feature = "sql"))]
mod sql_tests;
#[cfg(all(test, feature = "sql"))]
mod sql_limits_tests;
#[cfg(test)]
mod auth_runtime_tests;
#[cfg(test)]
mod annotation_order_tests;
#[cfg(test)]
mod catalog_mutants_tests;
#[cfg(test)]
mod engine_mutants_tests;
#[cfg(test)]
mod hang_mutants_tests;
#[cfg(test)]
mod mutants_hook_store;
#[cfg(test)]
mod compaction_mutants_tests;
#[cfg(test)]
mod crash_checks;
#[cfg(test)]
mod retention_mutants_tests;
#[cfg(test)]
mod store_mutants_tests;
#[cfg(test)]
mod crash_harness;
#[cfg(test)]
mod crash_tests;
#[cfg(test)]
mod dedup_regress_tests;
#[cfg(test)]
mod dedup_tests;
#[cfg(test)]
mod dst;
#[cfg(test)]
mod dst_conform;
#[cfg(test)]
mod dst_workloads;
#[cfg(test)]
mod followup_regress_tests;
#[cfg(test)]
mod fuzz_tests;
#[cfg(test)]
mod gdpr_delete_tests;
#[cfg(test)]
mod gdpr_hardening_tests;
#[cfg(test)]
mod grace_timer_tests;
#[cfg(test)]
mod mcp_budget_tests;
#[cfg(test)]
mod mcp_budget_regress_tests;
#[cfg(test)]
mod paging_feed_tests;
#[cfg(test)]
mod paging_tests;
#[cfg(test)]
mod promoted_attrs_tests;
#[cfg(test)]
mod promoted_engine_tests;
#[cfg(test)]
mod ref_model;
#[cfg(test)]
mod rules_diff_tests;
#[cfg(test)]
mod rules_regress_tests;
#[cfg(test)]
mod rules_tests;
#[cfg(test)]
mod step_pattern_engine_tests;
#[cfg(test)]
mod step_pattern_tests;
#[cfg(test)]
mod storage_fuzz_tests;
#[cfg(test)]
mod storage_isolation_tests;
#[cfg(test)]
mod trace_align_tests;
#[cfg(test)]
mod variants_tests;

pub use changes::{ChangeRow, ChangesRequest, ChangesResponse};
pub use cursor::SampleSpec;
pub use variants::{
    RenameMatch, RenameRule, SequenceBy, TraceVariantRow, TraceVariantsRequest, TraceVariantsResponse,
    VariantDeviation, VariantReference,
};
pub use engine::{
    CompactReport, Config, EngineStats, Kura, LiveRunInfo, LiveRunsResponse, TailItem,
    TailSubscription,
};
pub use model::{
    AgentCount, AggregateBucketRow, AttrMetricStats, AggregateGrain, AggregateRequest, AggregateResponse,
    Annotation, AnnotationInput, AnnotationReceipt, CommitReceipt, DeleteReport, DeleteRequest,
    ExportFormat, ExportRequest, GcReport, GroupCount, KuraError, MetadataFilter, MetadataRow,
    OpenTraceRule, OrderingRule, Result, RetentionReport, RetentionRequest, ScoreCmp, ScoreFilter,
    SearchCountMode, SearchRequest, SearchResponse, SearchReturnMode, SearchSpanHit,
    SearchSpansResponse, Span, SpanBatch, SpanId, SpanPredicate, StuckAgentRule, TailGapEvent,
    TailSpanEvent, ThreadId, ThreadPatternHit, ThreadPatternQuery, ThreadPatternResponse,
    ThreadSummary, ToolCountRule, TraceDiffRequest, TraceDiffResponse, TraceId, TracePatternHit,
    TracePatternQuery, TracePatternResponse, TraceSpan, TraceStepSummary,
};
pub use export::ExportPage;
pub use paged_search::{PagedSearchRequest, PagedSearchResponse};
pub use promoted_attrs::{PromotedAttr, PromotedAttrs, PromotedType};
pub use rules::{MatchMeans, RuleSpec, SavedRule, DEFAULT_SETTLED_FOR_MS, VERDICT_SOURCE};
pub use rules_eval::{RuleBackfillRequest, RuleBackfillResponse, RuleDryRunRequest, RuleDryRunResponse, RuleVerdict};
pub use rules_watch::{RuleWatcher, RuleWatcherConfig};
pub use step_pattern::{AbsentRule, GapSpec, MatchedStep, StepElement, StepMatch, StepPattern};
pub use store::S3Config;
pub use trace_align::{AlignDivergence, AlignOp, TraceAlignment};
pub use wire::{
    decode_json_batch, decode_otlp_json, decode_otlp_protobuf, decompress_http_body,
};
