//! Kura — S3-backed storage and query engine for AI agent traces.
//!
//! Public API surface is intentionally narrow and deep: callers interact with [`Kura`],
//! typed domain rows, and boundary decoders without touching S3 keys, Parquet layouts,
//! or manifest internals.

mod aggregate;
mod bloom;
mod catalog;
mod disk_cache;
mod engine;
#[cfg(any(test, feature = "fuzzing"))]
#[doc(hidden)]
pub mod fuzz_api;
mod http_util;
mod index;
mod local_store;
pub mod mcp;
mod metrics;
mod model;
mod query;
mod run;
mod search;
mod sidecar_guard;
pub mod server;
mod store;
mod trajectory;
mod wire;
#[cfg(test)]
mod dst;
#[cfg(test)]
mod fuzz_tests;

pub use engine::{
    CompactReport, Config, EngineStats, Kura, LiveRunInfo, LiveRunsResponse, TailItem,
    TailSubscription,
};
pub use model::{
    AgentCount, AggregateBucketRow, AggregateGrain, AggregateRequest, AggregateResponse,
    Annotation, AnnotationInput, AnnotationReceipt, CommitReceipt, DeleteReport, DeleteRequest,
    ExportFormat, ExportRequest, GcReport, GroupCount, KuraError, MetadataFilter, MetadataRow,
    OpenTraceRule, OrderingRule, Result, RetentionReport, RetentionRequest, ScoreCmp, ScoreFilter,
    SearchCountMode, SearchRequest, SearchResponse, SearchReturnMode, SearchSpanHit,
    SearchSpansResponse, Span, SpanBatch, SpanId, SpanPredicate, StuckAgentRule, TailGapEvent,
    TailSpanEvent, ThreadId, ThreadPatternHit, ThreadPatternQuery, ThreadPatternResponse,
    ThreadSummary, ToolCountRule, TraceDiffRequest, TraceDiffResponse, TraceId, TracePatternHit,
    TracePatternQuery, TracePatternResponse, TraceSpan, TraceStepSummary,
};
pub use store::S3Config;
pub use wire::{
    decode_json_batch, decode_otlp_json, decode_otlp_protobuf, decompress_http_body,
};
