//! Kura — S3-backed storage and query engine for AI agent traces.
//!
//! Public API surface is intentionally narrow and deep: callers interact with [`Kura`],
//! typed domain rows, and boundary decoders without touching S3 keys, Parquet layouts,
//! or manifest internals.

mod bloom;
mod catalog;
mod disk_cache;
mod engine;
mod index;
mod local_store;
mod metrics;
mod model;
mod query;
mod run;
mod search;
pub mod server;
mod store;
mod wire;
#[cfg(test)]
mod dst;

pub use engine::{CompactReport, Config, EngineStats, Kura, LiveRunInfo, LiveRunsResponse};
pub use model::{
    AgentCount, CommitReceipt, GcReport, GroupCount, KuraError, MetadataFilter, MetadataRow,
    Result, SearchCountMode, SearchRequest, SearchResponse, SearchReturnMode, SearchSpanHit,
    SearchSpansResponse, Span, SpanBatch, SpanId, ThreadId, ThreadSummary, TraceId, TraceSpan,
};
pub use store::S3Config;
pub use wire::{
    decode_json_batch, decode_otlp_json, decode_otlp_protobuf, decompress_http_body,
};
