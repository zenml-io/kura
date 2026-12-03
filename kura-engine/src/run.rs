//! Unified packed immutable Parquet-polyglot run (`runs/{run_id}.krun`):
//!   [ parquet_row_groups | routes_bytes | filter_bytes | fts_bytes | parquet_footer ]
//!
//! Placing the standard Parquet footer at the very end makes every `.krun` object a 100% valid
//! Parquet file directly readable by DuckDB, PyArrow, Polars, and Athena with ZERO extra bytes
//! and ZERO extra S3 PUTs, while every row group stays at its exact original byte offset from 0.
//! Both fresh WAL ingests and compacted runs use this exact layout and reader path.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{Cursor, Read};
use std::sync::Arc;

use arrow::array::{
    Array, Float64Array, Int32Array, Int64Array, LargeStringArray, StringArray,
};
use arrow::record_batch::RecordBatch;
use bytes::Bytes;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder, RowSelection,
    RowSelector,
};
use parquet::arrow::{ArrowWriter, ProjectionMask};
use parquet::basic::{Compression, ZstdLevel};
use parquet::errors::ParquetError;
use parquet::file::metadata::{ParquetMetaData, ParquetMetaDataReader};
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::file::reader::{ChunkReader, Length};
use parquet::schema::types::ColumnPath;
use serde::{Deserialize, Serialize};
use ulid::Ulid;

use crate::bloom::CompactBloom;
use crate::index::{build_fts_v3, decode_fts_bytes, decode_fts_v3_dict, FtsIndex};
use crate::model::{
    span_arrow_schema, KuraError, MetadataFilter, MetadataRow, Result, Span, SpanId, ThreadId,
    ThreadSummary, TraceId, TraceSpan,
};
use crate::pagesize::{choose_page_layout, PageLayout};
use crate::parquet_guard::{validate_offset_indexes, validate_parquet_footer};
use crate::sidecar_guard::{
    catch_decoder_panic, check_count, checked_offset, decode_sidecar_zstd,
    parquet_footer_len_matches, routes_row_count, validate_routes,
};
use crate::store::RunIo;

pub(crate) const MAX_ROW_GROUP_ROWS: usize = 2_048;
pub(crate) const MAX_ROW_GROUP_RAW_BYTES: usize = 32 * 1024 * 1024;
/// Magic header for versioned `RoutesSidecar` payloads (`KRRT` + format version 2).
const ROUTES_V2_MAGIC: &[u8; 8] = b"KRRT\x00\x02\x00\x00";
/// Magic header for row-aligned `ColsSidecar` payloads (`KRCL` v1 legacy, v2 adds tree/turn columns,
/// v3 appends the change-feed stamp column after the v2 body, see `feed.rs`).
const COLS_V1_MAGIC: &[u8; 8] = b"KRCL\x00\x01\x00\x00";
const COLS_V2_MAGIC: &[u8; 8] = b"KRCL\x00\x02\x00\x00";
const COLS_V3_MAGIC: &[u8; 8] = b"KRCL\x00\x03\x00\x00";

#[derive(Copy, Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) struct Extent {
    pub offset: u64,
    pub len: u64,
}

#[derive(Copy, Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub(crate) enum RunKind {
    Wal,
    Compacted,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct RunRef {
    pub id: String,
    pub object_key: String,
    pub kind: RunKind,
    pub row_count: u32,
    pub min_start_ms: i64,
    pub max_start_ms: i64,
    /// Maximum span arrival timestamp in this run (used for retention expiry so untrusted client
    /// `start_time_ms` clocks cannot pin runs forever or prematurely delete backfills).
    #[serde(default)]
    pub max_arrival_ms: i64,
    pub min_trace_id: TraceId,
    pub max_trace_id: TraceId,
    pub min_thread_id: String,
    pub max_thread_id: String,
    #[serde(default)]
    pub trace_bloom: Option<CompactBloom>,
    #[serde(default)]
    pub thread_bloom: Option<CompactBloom>,
    pub parquet: Extent,
    pub routes: Extent,
    pub filter: Extent,
    pub fts: Extent,
    /// Compressed dictionary prefix length inside `fts` for split-fetch FTS v3 (`0` = legacy v1/v2).
    #[serde(default)]
    pub fts_dict_len: u32,
    /// Optional row-aligned narrow metadata sidecar (`ColsSidecar`) for combined text+metadata search.
    #[serde(default)]
    pub cols: Option<Extent>,
    pub object_bytes: u64,
    /// `CURRENT` generation whose commit made these rows visible (WAL publish generation;
    /// rewrites and compaction outputs keep the newest generation of their sources). `0` on
    /// manifests written before span dedup. First key of the cross-run commit-order tie-break.
    #[serde(default)]
    pub commit_gen: u64,
    /// True when the run holds at most one copy of each `(trace_id, span_id)` (every run built
    /// since span dedup). Legacy runs default to `false`, so their in-run repeats are masked too.
    #[serde(default)]
    pub deduped: bool,
    /// Newest change-feed stamp in this run (`feed.rs`); `0` for runs without a stamp column.
    #[serde(default)]
    pub max_feed_ms: i64,
}

impl RunRef {
    pub(crate) fn retention_timestamp_ms(&self) -> i64 {
        if self.max_arrival_ms > 0 {
            self.max_arrival_ms
        } else {
            self.max_start_ms
        }
    }

    /// True if this `.krun` object uses the footer-last Parquet-polyglot layout
    /// (`[row_groups | sidecars | parquet_footer]`), false for legacy `[parquet | sidecars]` runs.
    pub(crate) fn is_footer_last(&self) -> bool {
        self.routes.offset < self.parquet.len
    }

    /// Byte length to expose over HTTP `/v1/runs/{id}.parquet` so DuckDB/PyArrow always see a
    /// valid Parquet tail (`object_bytes` for footer-last runs, `parquet.len` for legacy runs).
    pub(crate) fn parquet_http_len(&self) -> u64 {
        if self.is_footer_last() {
            self.object_bytes
        } else {
            self.parquet.len
        }
    }

    pub(crate) fn may_contain_trace(&self, trace_id: TraceId) -> bool {
        self.min_trace_id <= trace_id
            && trace_id <= self.max_trace_id
            && self
                .trace_bloom
                .as_ref()
                .is_none_or(|b| b.might_contain_bytes(&trace_id.0.to_be_bytes()))
    }

    pub(crate) fn may_contain_thread(&self, thread_id: &str) -> bool {
        self.min_thread_id.as_str() <= thread_id
            && thread_id <= self.max_thread_id.as_str()
            && self
                .thread_bloom
                .as_ref()
                .is_none_or(|b| b.might_contain_bytes(thread_id.as_bytes()))
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct RowGroupRange {
    pub rg_index: usize,
    pub row_start: u32,
    pub row_end: u32,
    pub byte_offset: u64,
    pub byte_len: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct LegacyRoutesSidecarV1 {
    pub traces: Vec<(TraceId, Vec<(u32, u32)>)>,
    pub threads: Vec<(String, u32, u32)>,
    pub row_groups: Vec<RowGroupRange>,
    pub parquet_len: u64,
    pub parquet_footer_offset: u64,
    pub parquet_footer_bytes: Vec<u8>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct RoutesSidecar {
    /// Sorted by TraceId for O(log N) lookup; each entry lists [start, end) row ordinal intervals.
    pub traces: Vec<(TraceId, Vec<(u32, u32)>)>,
    /// Sorted by ThreadId for O(log N) lookup; contiguous in thread-major sort order.
    pub threads: Vec<(String, u32, u32)>,
    /// Compact per-thread summaries for fast `GET /v1/threads` listing with zero Parquet reads.
    pub thread_summaries: Vec<ThreadSummary>,
    pub row_groups: Vec<RowGroupRange>,
    pub parquet_len: u64,
    pub parquet_footer_offset: u64,
    pub parquet_footer_bytes: Vec<u8>,
    /// False when decoded from a legacy v1 routes sidecar (pre-`thread_summaries`); callers can
    /// derive summaries from Parquet on demand and compaction upgrades the run to v2.
    #[serde(skip)]
    pub has_thread_summaries: bool,
}

fn routes_footer_valid(parquet_len: u64, footer_offset: u64, footer_bytes: &[u8]) -> bool {
    parquet_len >= 8
        && parquet_footer_len_matches(footer_bytes)
        && footer_offset.checked_add(footer_bytes.len() as u64) == Some(parquet_len)
        && footer_bytes.ends_with(b"PAR1")
}

pub(crate) fn encode_routes_sidecar(routes: &RoutesSidecar, zstd_level: i32) -> Result<Vec<u8>> {
    let payload = bincode::serialize(routes)
        .map_err(|e| KuraError::Internal(format!("routes bincode: {e}")))?;
    let mut framed = Vec::with_capacity(ROUTES_V2_MAGIC.len() + payload.len());
    framed.extend_from_slice(ROUTES_V2_MAGIC);
    framed.extend_from_slice(&payload);
    zstd::bulk::compress(&framed, zstd_level)
        .map_err(|e| KuraError::Internal(format!("routes zstd: {e}")))
}

pub(crate) fn decode_routes_sidecar(raw_zstd: &[u8]) -> Result<(RoutesSidecar, usize)> {
    let decoded = decode_routes_unvalidated(raw_zstd)?;
    validate_routes(&decoded.0)?;
    Ok(decoded)
}

fn decode_routes_unvalidated(raw_zstd: &[u8]) -> Result<(RoutesSidecar, usize)> {
    let decompressed = decode_sidecar_zstd(raw_zstd, "routes")?;
    let est = decompressed.len() * 2;
    if let Some(body) = decompressed.strip_prefix(ROUTES_V2_MAGIC) {
        let mut routes: RoutesSidecar = bincode::deserialize(body)
            .map_err(|e| KuraError::CorruptData(format!("routes v2 bincode decode: {e}")))?;
        if !routes_footer_valid(
            routes.parquet_len,
            routes.parquet_footer_offset,
            &routes.parquet_footer_bytes,
        ) {
            return Err(KuraError::CorruptData(
                "routes v2 invalid parquet footer metadata".into(),
            ));
        }
        routes.has_thread_summaries = true;
        return Ok((routes, est));
    }
    // Unprefixed v2 fallback (runs written before magic header was added).
    if let Ok(mut routes) = bincode::deserialize::<RoutesSidecar>(&decompressed) {
        if routes_footer_valid(
            routes.parquet_len,
            routes.parquet_footer_offset,
            &routes.parquet_footer_bytes,
        ) {
            routes.has_thread_summaries = true;
            return Ok((routes, est));
        }
    }
    // Legacy v1 fallback (runs written before `thread_summaries` existed).
    let v1: LegacyRoutesSidecarV1 = bincode::deserialize(&decompressed)
        .map_err(|e| KuraError::CorruptData(format!("routes legacy v1 bincode decode: {e}")))?;
    if !routes_footer_valid(v1.parquet_len, v1.parquet_footer_offset, &v1.parquet_footer_bytes) {
        return Err(KuraError::CorruptData(
            "routes legacy v1 invalid parquet footer metadata".into(),
        ));
    }
    Ok((
        RoutesSidecar {
            traces: v1.traces,
            threads: v1.threads,
            thread_summaries: Vec::new(),
            row_groups: v1.row_groups,
            parquet_len: v1.parquet_len,
            parquet_footer_offset: v1.parquet_footer_offset,
            parquet_footer_bytes: v1.parquet_footer_bytes,
            has_thread_summaries: false,
        },
        est,
    ))
}

pub(crate) fn build_thread_summaries_from_spans(spans: &[Span]) -> Vec<ThreadSummary> {
    let mut by_thread: BTreeMap<&str, Vec<&Span>> = BTreeMap::new();
    for s in spans {
        by_thread.entry(s.thread_id.0.as_str()).or_default().push(s);
    }
    let mut out = Vec::with_capacity(by_thread.len());
    for (th_id, list) in by_thread {
        let mut distinct_traces = BTreeSet::new();
        let mut error_count = 0u32;
        let mut first_start_ms = i64::MAX;
        let mut last_start_ms = i64::MIN;
        let mut root_trace = list[0].trace_id;
        let mut first_agent = list[0].agent.clone();
        for s in &list {
            distinct_traces.insert(s.trace_id);
            if s.status != "ok" {
                error_count += 1;
            }
            if s.start_time_ms < first_start_ms
                || (s.start_time_ms == first_start_ms && s.span_id < list[0].span_id)
            {
                first_start_ms = s.start_time_ms;
                root_trace = s.trace_id;
                first_agent = s.agent.clone();
            }
            if s.start_time_ms > last_start_ms {
                last_start_ms = s.start_time_ms;
            }
        }
        out.push(ThreadSummary {
            thread_id: th_id.to_string(),
            agent: first_agent,
            root_trace_id: root_trace.to_ulid_string(),
            trace_count: distinct_traces.len() as u32,
            span_count: list.len() as u32,
            error_count,
            first_start_ms,
            last_start_ms,
        });
    }
    out
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct CompactFilterRow {
    pub start_time_ms: i64,
    pub span_id: u128,
    pub trace_id: u128,
    pub name_idx: u32,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct FilterGroup {
    pub agent: String,
    pub status: String,
    pub min_start_ms: i64,
    pub max_start_ms: i64,
    /// Pre-sorted by (start_time_ms DESC, span_id ASC).
    pub rows: Vec<CompactFilterRow>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct FilterSidecar {
    pub name_dict: Vec<String>,
    pub groups: Vec<FilterGroup>,
}

/// Row-aligned narrow metadata & content-hash sidecar (`KRCL` v1).
#[derive(Clone, Debug, Serialize, Deserialize)]
struct LegacyColsSidecarV1 {
    pub agent_dict: Vec<String>,
    pub status_dict: Vec<String>,
    pub model_dict: Vec<String>,
    pub provider_dict: Vec<String>,
    pub tool_dict: Vec<String>,
    pub span_type_dict: Vec<String>,
    pub name_dict: Vec<String>,
    pub agent_ids: Vec<u16>,
    pub status_ids: Vec<u16>,
    pub model_ids: Vec<u16>,
    pub provider_ids: Vec<u16>,
    pub tool_ids: Vec<u16>,
    pub span_type_ids: Vec<u16>,
    pub name_ids: Vec<u32>,
    pub start_time_ms: Vec<i64>,
    pub duration_ms: Vec<i64>,
    pub input_tokens: Vec<i32>,
    pub output_tokens: Vec<i32>,
    pub cost_usd: Vec<f64>,
    pub tool_io_hash: Vec<u64>,
    pub prompt_hash: Vec<u64>,
}

/// Powers fast combined text + metadata queries (`agent:`, `model:`, `duration:>30s`, `cost:>0.05`),
/// tree-aware queries (`root`/`child`/`depth`/`handoff`), loop/stuck-agent trajectory patterns,
/// and thread frustration queries with zero Parquet reads.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct ColsSidecar {
    pub agent_dict: Vec<String>,
    pub status_dict: Vec<String>,
    pub model_dict: Vec<String>,
    pub provider_dict: Vec<String>,
    pub tool_dict: Vec<String>,
    pub span_type_dict: Vec<String>,
    pub name_dict: Vec<String>,
    pub agent_ids: Vec<u16>,
    pub status_ids: Vec<u16>,
    pub model_ids: Vec<u16>,
    pub provider_ids: Vec<u16>,
    pub tool_ids: Vec<u16>,
    pub span_type_ids: Vec<u16>,
    pub name_ids: Vec<u32>,
    pub start_time_ms: Vec<i64>,
    pub duration_ms: Vec<i64>,
    pub input_tokens: Vec<i32>,
    pub output_tokens: Vec<i32>,
    pub cost_usd: Vec<f64>,
    /// 64-bit blake3 prefix hash of `tool_io_text` (`0` if None) for loop detection.
    pub tool_io_hash: Vec<u64>,
    /// 64-bit blake3 prefix hash of `prompt` (`0` if None) for repeat-question detection.
    pub prompt_hash: Vec<u64>,
    /// Non-zero 64-bit blake3 hash of `span_id` for zero-Parquet tree reconstruction.
    pub span_hash: Vec<u64>,
    /// Non-zero 64-bit blake3 hash of `parent_span_id`, or `0` for root spans (`parent_span_id IS NULL`).
    pub parent_hash: Vec<u64>,
    /// Conversation turn index for ordered multi-turn session/frustration analysis.
    pub turn_index: Vec<i32>,
    #[serde(skip)]
    pub has_tree_cols: bool,
    /// Change-feed stamp per row (`cols` v3 only; empty for v1/v2).
    #[serde(skip)]
    pub feed_ms: Vec<i64>,
}

pub(crate) fn hash_span_id64(id: SpanId) -> u64 {
    let digest = blake3::hash(&id.0.to_be_bytes());
    let h = u64::from_le_bytes(digest.as_bytes()[0..8].try_into().unwrap());
    // Reserve 0 exclusively for `parent_span_id == None` (root span).
    if h == 0 { 1 } else { h }
}

pub(crate) fn hash_opt_text64(opt: Option<&str>) -> u64 {
    let Some(s) = opt else {
        return 0;
    };
    if s.is_empty() {
        return 0;
    }
    let digest = blake3::hash(s.as_bytes());
    u64::from_le_bytes(digest.as_bytes()[0..8].try_into().unwrap())
}

fn intern_u16(map: &mut BTreeMap<String, u16>, dict: &mut Vec<String>, val: &str) -> Result<u16> {
    if let Some(&id) = map.get(val) {
        return Ok(id);
    }
    let id = u16::try_from(dict.len())
        .map_err(|_| KuraError::Internal("cols u16 dictionary overflow".into()))?;
    dict.push(val.to_string());
    map.insert(val.to_string(), id);
    Ok(id)
}

pub(crate) fn build_cols_sidecar(spans: &[Span], zstd_level: i32) -> Result<Vec<u8>> {
    let n = spans.len();
    let mut agent_map = BTreeMap::new();
    let mut agent_dict = Vec::new();
    let mut status_map = BTreeMap::new();
    let mut status_dict = Vec::new();
    let mut model_map = BTreeMap::new();
    let mut model_dict = vec![String::new()];
    model_map.insert(String::new(), 0u16);
    let mut prov_map = BTreeMap::new();
    let mut prov_dict = vec![String::new()];
    prov_map.insert(String::new(), 0u16);
    let mut tool_map = BTreeMap::new();
    let mut tool_dict = vec![String::new()];
    tool_map.insert(String::new(), 0u16);
    let mut stype_map = BTreeMap::new();
    let mut stype_dict = Vec::new();
    let mut name_map: BTreeMap<String, u32> = BTreeMap::new();
    let mut name_dict = Vec::new();

    let mut agent_ids = Vec::with_capacity(n);
    let mut status_ids = Vec::with_capacity(n);
    let mut model_ids = Vec::with_capacity(n);
    let mut provider_ids = Vec::with_capacity(n);
    let mut tool_ids = Vec::with_capacity(n);
    let mut span_type_ids = Vec::with_capacity(n);
    let mut name_ids = Vec::with_capacity(n);
    let mut start_time_ms = Vec::with_capacity(n);
    let mut duration_ms = Vec::with_capacity(n);
    let mut input_tokens = Vec::with_capacity(n);
    let mut output_tokens = Vec::with_capacity(n);
    let mut cost_usd = Vec::with_capacity(n);
    let mut tool_io_hash = Vec::with_capacity(n);
    let mut prompt_hash = Vec::with_capacity(n);
    let mut span_hash = Vec::with_capacity(n);
    let mut parent_hash = Vec::with_capacity(n);
    let mut turn_index = Vec::with_capacity(n);

    for s in spans {
        agent_ids.push(intern_u16(&mut agent_map, &mut agent_dict, &s.agent)?);
        status_ids.push(intern_u16(&mut status_map, &mut status_dict, &s.status)?);
        model_ids.push(intern_u16(
            &mut model_map,
            &mut model_dict,
            s.model.as_deref().unwrap_or(""),
        )?);
        provider_ids.push(intern_u16(
            &mut prov_map,
            &mut prov_dict,
            s.provider.as_deref().unwrap_or(""),
        )?);
        tool_ids.push(intern_u16(
            &mut tool_map,
            &mut tool_dict,
            s.tool_name.as_deref().unwrap_or(""),
        )?);
        span_type_ids.push(intern_u16(&mut stype_map, &mut stype_dict, &s.span_type)?);
        let nid = match name_map.get(&s.name) {
            Some(&id) => id,
            None => {
                let id = u32::try_from(name_dict.len())
                    .map_err(|_| KuraError::Internal("cols name_dict exceeds u32".into()))?;
                name_dict.push(s.name.clone());
                name_map.insert(s.name.clone(), id);
                id
            }
        };
        name_ids.push(nid);
        start_time_ms.push(s.start_time_ms);
        duration_ms.push(s.end_time_ms.saturating_sub(s.start_time_ms));
        input_tokens.push(s.input_tokens);
        output_tokens.push(s.output_tokens);
        cost_usd.push(s.cost_usd);
        tool_io_hash.push(hash_opt_text64(s.tool_io_text.as_deref()));
        prompt_hash.push(hash_opt_text64(s.prompt.as_deref()));
        span_hash.push(hash_span_id64(s.span_id));
        parent_hash.push(s.parent_span_id.map_or(0, hash_span_id64));
        turn_index.push(s.turn_index);
    }

    let cols = ColsSidecar {
        agent_dict,
        status_dict,
        model_dict,
        provider_dict: prov_dict,
        tool_dict,
        span_type_dict: stype_dict,
        name_dict,
        agent_ids,
        status_ids,
        model_ids,
        provider_ids,
        tool_ids,
        span_type_ids,
        name_ids,
        start_time_ms,
        duration_ms,
        input_tokens,
        output_tokens,
        cost_usd,
        tool_io_hash,
        prompt_hash,
        span_hash,
        parent_hash,
        turn_index,
        has_tree_cols: true,
        feed_ms: Vec::new(),
    };
    let payload = bincode::serialize(&cols)
        .map_err(|e| KuraError::Internal(format!("cols bincode: {e}")))?;
    let feed = crate::feed::encode_feed_column(spans);
    let mut framed = Vec::with_capacity(COLS_V2_MAGIC.len() + payload.len());
    framed.extend_from_slice(if feed.is_some() { COLS_V3_MAGIC } else { COLS_V2_MAGIC });
    framed.extend_from_slice(&payload);
    framed.extend_from_slice(feed.as_deref().unwrap_or_default());
    zstd::bulk::compress(&framed, zstd_level)
        .map_err(|e| KuraError::Internal(format!("cols zstd: {e}")))
}

pub(crate) fn decode_cols_sidecar(raw_zstd: &[u8]) -> Result<(ColsSidecar, usize)> {
    let dec = decode_sidecar_zstd(raw_zstd, "cols")?;
    let v3 = dec.strip_prefix(COLS_V3_MAGIC);
    let cols = if let Some(body) = v3.or_else(|| dec.strip_prefix(COLS_V2_MAGIC)) {
        let mut c: ColsSidecar = bincode::deserialize(body)
            .map_err(|e| KuraError::CorruptData(format!("cols v2 bincode decode: {e}")))?;
        c.has_tree_cols = true;
        if v3.is_some() {
            // The stamp column starts right after the v2 body, whose size re-encoding gives exactly.
            let used = bincode::serialized_size(&c).map_err(|e| KuraError::CorruptData(format!("cols v3 size: {e}")))?;
            let tail = usize::try_from(used).ok().and_then(|u| body.get(u..)).ok_or_else(|| KuraError::CorruptData("cols v3 body overrun".into()))?;
            c.feed_ms = crate::feed::decode_feed_column(tail, c.start_time_ms.len())?;
        }
        c
    } else if let Some(body) = dec.strip_prefix(COLS_V1_MAGIC) {
        let v1: LegacyColsSidecarV1 = bincode::deserialize(body)
            .map_err(|e| KuraError::CorruptData(format!("cols v1 bincode decode: {e}")))?;
        let n = v1.start_time_ms.len();
        ColsSidecar {
            agent_dict: v1.agent_dict,
            status_dict: v1.status_dict,
            model_dict: v1.model_dict,
            provider_dict: v1.provider_dict,
            tool_dict: v1.tool_dict,
            span_type_dict: v1.span_type_dict,
            name_dict: v1.name_dict,
            agent_ids: v1.agent_ids,
            status_ids: v1.status_ids,
            model_ids: v1.model_ids,
            provider_ids: v1.provider_ids,
            tool_ids: v1.tool_ids,
            span_type_ids: v1.span_type_ids,
            name_ids: v1.name_ids,
            start_time_ms: v1.start_time_ms,
            duration_ms: v1.duration_ms,
            input_tokens: v1.input_tokens,
            output_tokens: v1.output_tokens,
            cost_usd: v1.cost_usd,
            tool_io_hash: v1.tool_io_hash,
            prompt_hash: v1.prompt_hash,
            span_hash: vec![0; n],
            parent_hash: vec![0; n],
            turn_index: vec![0; n],
            has_tree_cols: false,
            feed_ms: Vec::new(),
        }
    } else {
        return Err(KuraError::CorruptData("cols sidecar missing KRCL magic".into()));
    };
    let n = cols.start_time_ms.len();
    if cols.agent_ids.len() != n
        || cols.status_ids.len() != n
        || cols.model_ids.len() != n
        || cols.provider_ids.len() != n
        || cols.tool_ids.len() != n
        || cols.span_type_ids.len() != n
        || cols.name_ids.len() != n
        || cols.duration_ms.len() != n
        || cols.input_tokens.len() != n
        || cols.output_tokens.len() != n
        || cols.cost_usd.len() != n
        || cols.span_hash.len() != n
        || cols.parent_hash.len() != n
        || cols.turn_index.len() != n
    {
        return Err(KuraError::CorruptData(
            "cols sidecar column length mismatch".into(),
        ));
    }
    let est = dec.len() * 2;
    Ok((cols, est))
}

pub(crate) struct BuiltRun {
    pub run_ref: RunRef,
    pub object_bytes: Bytes,
}

fn spans_to_record_batch(spans: &[Span]) -> Result<RecordBatch> {
    let schema = span_arrow_schema();
    let trace_ids: Vec<String> = spans.iter().map(|s| s.trace_id.to_ulid_string()).collect();
    let span_ids: Vec<String> = spans.iter().map(|s| s.span_id.to_ulid_string()).collect();
    let parent_ids: Vec<Option<String>> = spans
        .iter()
        .map(|s| s.parent_span_id.map(SpanId::to_ulid_string))
        .collect();
    let thread_ids: Vec<&str> = spans.iter().map(|s| s.thread_id.0.as_str()).collect();
    let turn_indices: Vec<i32> = spans.iter().map(|s| s.turn_index).collect();
    let agents: Vec<&str> = spans.iter().map(|s| s.agent.as_str()).collect();
    let names: Vec<&str> = spans.iter().map(|s| s.name.as_str()).collect();
    let span_types: Vec<&str> = spans.iter().map(|s| s.span_type.as_str()).collect();
    let statuses: Vec<&str> = spans.iter().map(|s| s.status.as_str()).collect();
    let models: Vec<Option<&str>> = spans.iter().map(|s| s.model.as_deref()).collect();
    let providers: Vec<Option<&str>> = spans.iter().map(|s| s.provider.as_deref()).collect();
    let tool_names: Vec<Option<&str>> = spans.iter().map(|s| s.tool_name.as_deref()).collect();
    let start_ms: Vec<i64> = spans.iter().map(|s| s.start_time_ms).collect();
    let end_ms: Vec<i64> = spans.iter().map(|s| s.end_time_ms).collect();
    let arrival_ms: Vec<i64> = spans.iter().map(|s| s.arrival_time_ms).collect();
    let in_toks: Vec<i32> = spans.iter().map(|s| s.input_tokens).collect();
    let out_toks: Vec<i32> = spans.iter().map(|s| s.output_tokens).collect();
    let costs: Vec<f64> = spans.iter().map(|s| s.cost_usd).collect();
    let prompts: Vec<Option<&str>> = spans.iter().map(|s| s.prompt.as_deref()).collect();
    let completions: Vec<Option<&str>> = spans.iter().map(|s| s.completion.as_deref()).collect();
    let tool_ios: Vec<Option<&str>> = spans.iter().map(|s| s.tool_io_text.as_deref()).collect();
    let attrs: Vec<&str> = spans.iter().map(|s| s.attributes_json.as_str()).collect();

    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(trace_ids)),
            Arc::new(StringArray::from(span_ids)),
            Arc::new(StringArray::from(parent_ids)),
            Arc::new(StringArray::from(thread_ids)),
            Arc::new(Int32Array::from(turn_indices)),
            Arc::new(StringArray::from(agents)),
            Arc::new(StringArray::from(names)),
            Arc::new(StringArray::from(span_types)),
            Arc::new(StringArray::from(statuses)),
            Arc::new(StringArray::from(models)),
            Arc::new(StringArray::from(providers)),
            Arc::new(StringArray::from(tool_names)),
            Arc::new(Int64Array::from(start_ms)),
            Arc::new(Int64Array::from(end_ms)),
            Arc::new(Int64Array::from(arrival_ms)),
            Arc::new(Int32Array::from(in_toks)),
            Arc::new(Int32Array::from(out_toks)),
            Arc::new(Float64Array::from(costs)),
            Arc::new(LargeStringArray::from(prompts)),
            Arc::new(LargeStringArray::from(completions)),
            Arc::new(LargeStringArray::from(tool_ios)),
            Arc::new(LargeStringArray::from(attrs)),
        ],
    )
    .map_err(|e| KuraError::Internal(format!("arrow RecordBatch build: {e}")))
}

fn record_batch_to_spans(batch: &RecordBatch) -> Result<Vec<Span>> {
    let n = batch.num_rows();
    let col_str = |idx: usize| -> &StringArray {
        batch
            .column(idx)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("StringArray column")
    };
    let col_lstr = |idx: usize| -> &LargeStringArray {
        batch
            .column(idx)
            .as_any()
            .downcast_ref::<LargeStringArray>()
            .expect("LargeStringArray column")
    };
    let col_i32 = |idx: usize| -> &Int32Array {
        batch
            .column(idx)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("Int32Array column")
    };
    let col_i64 = |idx: usize| -> &Int64Array {
        batch
            .column(idx)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("Int64Array column")
    };
    let col_f64 = |idx: usize| -> &Float64Array {
        batch
            .column(idx)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("Float64Array column")
    };

    let c_trace = col_str(0);
    let c_span = col_str(1);
    let c_parent = col_str(2);
    let c_thread = col_str(3);
    let c_turn = col_i32(4);
    let c_agent = col_str(5);
    let c_name = col_str(6);
    let c_stype = col_str(7);
    let c_status = col_str(8);
    let c_model = col_str(9);
    let c_prov = col_str(10);
    let c_tool = col_str(11);
    let c_start = col_i64(12);
    let c_end = col_i64(13);
    let c_arr = col_i64(14);
    let c_in = col_i32(15);
    let c_out = col_i32(16);
    let c_cost = col_f64(17);
    let c_prompt = col_lstr(18);
    let c_comp = col_lstr(19);
    let c_tio = col_lstr(20);
    let c_attrs = col_lstr(21);

    let mut spans = Vec::with_capacity(n);
    for i in 0..n {
        let parent_span_id = if c_parent.is_null(i) {
            None
        } else {
            Some(SpanId::parse(c_parent.value(i))?)
        };
        spans.push(Span {
            trace_id: TraceId::parse(c_trace.value(i))?,
            span_id: SpanId::parse(c_span.value(i))?,
            parent_span_id,
            thread_id: ThreadId(c_thread.value(i).to_string()),
            turn_index: c_turn.value(i),
            agent: c_agent.value(i).to_string(),
            name: c_name.value(i).to_string(),
            span_type: c_stype.value(i).to_string(),
            status: c_status.value(i).to_string(),
            model: (!c_model.is_null(i)).then(|| c_model.value(i).to_string()),
            provider: (!c_prov.is_null(i)).then(|| c_prov.value(i).to_string()),
            tool_name: (!c_tool.is_null(i)).then(|| c_tool.value(i).to_string()),
            start_time_ms: c_start.value(i),
            end_time_ms: c_end.value(i),
            arrival_time_ms: c_arr.value(i),
            input_tokens: c_in.value(i),
            output_tokens: c_out.value(i),
            cost_usd: c_cost.value(i),
            prompt: (!c_prompt.is_null(i)).then(|| c_prompt.value(i).to_string()),
            completion: (!c_comp.is_null(i)).then(|| c_comp.value(i).to_string()),
            tool_io_text: (!c_tio.is_null(i)).then(|| c_tio.value(i).to_string()),
            attributes_json: c_attrs.value(i).to_string(),
            feed_ms: None,
        });
    }
    Ok(spans)
}

/// Encode canonical spans into a standard Parquet byte buffer (shared by `build_run` and `POST /v1/export`).
pub(crate) fn encode_spans_parquet(spans: &[Span], zstd_level: i32, layout: PageLayout) -> Result<Vec<u8>> {
    let schema = span_arrow_schema();
    let mut props_builder = WriterProperties::builder()
        .set_compression(Compression::ZSTD(
            ZstdLevel::try_new(zstd_level).unwrap_or_default(),
        ))
        .set_max_row_group_size(MAX_ROW_GROUP_ROWS)
        .set_data_page_size_limit(layout.page_bytes)
        .set_write_batch_size(layout.batch_rows);
    for wide_col in ["prompt", "completion", "tool_io_text", "attributes_json"] {
        let path = ColumnPath::new(vec![wide_col.to_string()]);
        props_builder = props_builder
            .set_column_statistics_enabled(path.clone(), EnabledStatistics::None)
            .set_column_dictionary_enabled(path, false);
    }
    let props = props_builder.build();

    let mut parquet_buf: Vec<u8> = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut parquet_buf, schema, Some(props))
        .map_err(|e| KuraError::Internal(format!("parquet writer init: {e}")))?;
    let mut start_idx = 0;
    while start_idx < spans.len() {
        let mut end_idx = start_idx;
        let mut raw_acc = 0usize;
        while end_idx < spans.len() && (end_idx - start_idx) < MAX_ROW_GROUP_ROWS {
            let b = spans[end_idx].approx_raw_bytes();
            if end_idx > start_idx && raw_acc + b > MAX_ROW_GROUP_RAW_BYTES {
                break;
            }
            raw_acc += b;
            end_idx += 1;
        }
        let batch = spans_to_record_batch(&spans[start_idx..end_idx])?;
        writer
            .write(&batch)
            .map_err(|e| KuraError::Internal(format!("parquet write batch: {e}")))?;
        writer
            .flush()
            .map_err(|e| KuraError::Internal(format!("parquet flush row group: {e}")))?;
        start_idx = end_idx;
    }
    writer
        .close()
        .map_err(|e| KuraError::Internal(format!("parquet close: {e}")))?;
    Ok(parquet_buf)
}

/// Build one packed immutable run (`parquet | routes | filter | fts`) sorted thread-major.
/// Callers pass spans with distinct `(trace_id, span_id)` (run them through `dedup_batch`), because
/// the result is marked `deduped` and `commit_gen` is left for the caller / publish step to set.
pub(crate) fn build_run(
    mut spans: Vec<Span>,
    kind: RunKind,
    object_key_fn: impl FnOnce(&str) -> String,
    zstd_level: i32,
) -> Result<BuiltRun> {
    if spans.is_empty() {
        return Err(KuraError::InvalidInput("cannot build run from empty spans".into()));
    }

    // Thread-major physical order: keeps traces & multi-turn threads in 1 contiguous row group.
    spans.sort_by(|a, b| a.physical_sort_key().cmp(&b.physical_sort_key()));

    let run_id = Ulid::new().to_string();
    let object_key = object_key_fn(&run_id);

    let mut min_start_ms = i64::MAX;
    let mut max_start_ms = i64::MIN;
    let mut max_arrival_ms = i64::MIN;
    let mut min_trace_id = TraceId(u128::MAX);
    let mut max_trace_id = TraceId(0);
    for s in &spans {
        min_start_ms = min_start_ms.min(s.start_time_ms);
        max_start_ms = max_start_ms.max(s.start_time_ms);
        max_arrival_ms = max_arrival_ms.max(s.arrival_time_ms);
        min_trace_id = min_trace_id.min(s.trace_id);
        max_trace_id = max_trace_id.max(s.trace_id);
    }
    let min_thread_id = spans.first().unwrap().thread_id.0.clone();
    let max_thread_id = spans.last().unwrap().thread_id.0.clone();

    // 1. Write Parquet with bounded row groups and tuned wide-column Zstd settings.
    let parquet_buf = encode_spans_parquet(&spans, zstd_level, choose_page_layout(&spans, kind, zstd_level))?;

    // 2. Extract exact Parquet footer + per-row-group contiguous byte ranges
    let parquet_bytes = Bytes::from(parquet_buf);
    let parquet_len = parquet_bytes.len() as u64;
    if parquet_len < 12 {
        return Err(KuraError::Internal("parquet output too small".into()));
    }
    let footer_len = u32::from_le_bytes(
        parquet_bytes[parquet_bytes.len() - 8..parquet_bytes.len() - 4]
            .try_into()
            .unwrap(),
    ) as u64;
    let footer_total = footer_len + 8;
    let parquet_footer_offset = parquet_len - footer_total;
    let parquet_footer_bytes = parquet_bytes[parquet_footer_offset as usize..].to_vec();

    let metadata = ParquetMetaDataReader::new()
        .parse_and_finish(&parquet_bytes)
        .map_err(|e| KuraError::Internal(format!("parse written parquet metadata: {e}")))?;

    let mut row_groups = Vec::with_capacity(metadata.num_row_groups());
    let mut row_cursor = 0u32;
    for (rg_idx, rg_meta) in metadata.row_groups().iter().enumerate() {
        let mut min_off = u64::MAX;
        let mut max_end = 0u64;
        for col in rg_meta.columns() {
            let (off, len) = col.byte_range();
            min_off = min_off.min(off);
            max_end = max_end.max(off + len);
        }
        let rg_rows = rg_meta.num_rows() as u32;
        row_groups.push(RowGroupRange {
            rg_index: rg_idx,
            row_start: row_cursor,
            row_end: row_cursor + rg_rows,
            byte_offset: min_off,
            byte_len: max_end.saturating_sub(min_off),
        });
        row_cursor += rg_rows;
    }

    // 3. Build routes sidecar (trace_id -> row intervals, thread_id -> row interval)
    let mut trace_map: BTreeMap<TraceId, Vec<(u32, u32)>> = BTreeMap::new();
    let mut threads: Vec<(String, u32, u32)> = Vec::new();
    for (idx, s) in spans.iter().enumerate() {
        let ord = idx as u32;
        let intervals = trace_map.entry(s.trace_id).or_default();
        if let Some(last) = intervals.last_mut() {
            if last.1 == ord {
                last.1 = ord + 1;
            } else {
                intervals.push((ord, ord + 1));
            }
        } else {
            intervals.push((ord, ord + 1));
        }

        if let Some(last_th) = threads.last_mut() {
            if last_th.0 == s.thread_id.0 && last_th.2 == ord {
                last_th.2 = ord + 1;
            } else {
                threads.push((s.thread_id.0.clone(), ord, ord + 1));
            }
        } else {
            threads.push((s.thread_id.0.clone(), ord, ord + 1));
        }
    }
    // Build compact per-run Bloom filters (base64-encoded in CURRENT) sized at 10 bits/item up to
    // 32 KiB / 16 KiB so ~26k traces/run still prune with <1% false-positive rate.
    let mut trace_bloom = CompactBloom::with_capacity(trace_map.len(), 10, 32_768);
    for tid in trace_map.keys() {
        trace_bloom.insert_bytes(&tid.0.to_be_bytes());
    }
    let mut thread_bloom = CompactBloom::with_capacity(threads.len(), 10, 16_384);
    for (th, _, _) in &threads {
        thread_bloom.insert_bytes(th.as_bytes());
    }

    // Build compact per-thread summaries (0 Parquet reads for `GET /v1/threads`).
    let thread_summaries = build_thread_summaries_from_spans(&spans);

    let routes = RoutesSidecar {
        traces: trace_map.into_iter().collect(),
        threads,
        thread_summaries,
        row_groups,
        parquet_len,
        parquet_footer_offset,
        parquet_footer_bytes,
        has_thread_summaries: true,
    };
    let routes_bytes = encode_routes_sidecar(&routes, zstd_level)?;

    // 4. Build covering filter sidecar grouped by (agent, status) sorted (start_ms DESC, span_id ASC)
    let mut name_to_id: BTreeMap<String, u32> = BTreeMap::new();
    let mut name_dict: Vec<String> = Vec::new();
    let mut filter_map: BTreeMap<(String, String), Vec<CompactFilterRow>> = BTreeMap::new();
    for s in &spans {
        let name_idx = match name_to_id.get(&s.name) {
            Some(&id) => id,
            None => {
                let id = u32::try_from(name_dict.len())
                    .map_err(|_| KuraError::Internal("filter name_dict exceeds u32".into()))?;
                name_dict.push(s.name.clone());
                name_to_id.insert(s.name.clone(), id);
                id
            }
        };
        filter_map
            .entry((s.agent.clone(), s.status.clone()))
            .or_default()
            .push(CompactFilterRow {
                start_time_ms: s.start_time_ms,
                span_id: s.span_id.0,
                trace_id: s.trace_id.0,
                name_idx,
            });
    }
    let mut groups = Vec::with_capacity(filter_map.len());
    for ((agent, status), mut rows) in filter_map {
        rows.sort_by(|a, b| b.start_time_ms.cmp(&a.start_time_ms).then(a.span_id.cmp(&b.span_id)));
        let max_s = rows.first().map_or(i64::MIN, |r| r.start_time_ms);
        let min_s = rows.last().map_or(i64::MAX, |r| r.start_time_ms);
        groups.push(FilterGroup {
            agent,
            status,
            min_start_ms: min_s,
            max_start_ms: max_s,
            rows,
        });
    }
    let filter_sidecar = FilterSidecar { name_dict, groups };
    let filter_raw = bincode::serialize(&filter_sidecar)
        .map_err(|e| KuraError::Internal(format!("filter bincode: {e}")))?;
    let filter_bytes = zstd::bulk::compress(&filter_raw, zstd_level)
        .map_err(|e| KuraError::Internal(format!("filter zstd: {e}")))?;

    // 5. Build split-fetch FTS v3 sidecar + row-aligned narrow `cols` sidecar
    let built_fts = build_fts_v3(&spans, zstd_level)?;
    let cols_bytes = build_cols_sidecar(&spans, zstd_level)?;

    // 6. Pack into one immutable Parquet-polyglot object:
    //    [ parquet_row_groups_and_page_indexes | routes | filter | fts_v3 | cols | parquet_footer ]
    // Every Parquet row group stays at its exact original offset from byte 0, while placing the
    // Thrift footer + `PAR1` magic at the end makes every `.krun` directly readable by DuckDB,
    // PyArrow, Polars, and Athena with zero extra bytes!
    let data_end = parquet_footer_offset as usize;
    let footer_slice = &parquet_bytes[data_end..];
    let total_len = data_end
        + routes_bytes.len()
        + filter_bytes.len()
        + built_fts.bytes.len()
        + cols_bytes.len()
        + footer_slice.len();
    let mut packed = Vec::with_capacity(total_len);
    let parquet_ext = Extent {
        offset: 0,
        len: parquet_bytes.len() as u64,
    };
    packed.extend_from_slice(&parquet_bytes[..data_end]);

    let routes_ext = Extent {
        offset: packed.len() as u64,
        len: routes_bytes.len() as u64,
    };
    packed.extend_from_slice(&routes_bytes);

    let filter_ext = Extent {
        offset: packed.len() as u64,
        len: filter_bytes.len() as u64,
    };
    packed.extend_from_slice(&filter_bytes);

    let fts_ext = Extent {
        offset: packed.len() as u64,
        len: built_fts.bytes.len() as u64,
    };
    packed.extend_from_slice(&built_fts.bytes);

    let cols_ext = Extent {
        offset: packed.len() as u64,
        len: cols_bytes.len() as u64,
    };
    packed.extend_from_slice(&cols_bytes);

    packed.extend_from_slice(footer_slice);

    let object_bytes = Bytes::from(packed);
    let run_ref = RunRef {
        id: run_id,
        object_key,
        kind,
        row_count: spans.len() as u32,
        min_start_ms,
        max_start_ms,
        max_arrival_ms,
        min_trace_id,
        max_trace_id,
        min_thread_id,
        max_thread_id,
        trace_bloom: Some(trace_bloom),
        thread_bloom: Some(thread_bloom),
        parquet: parquet_ext,
        routes: routes_ext,
        filter: filter_ext,
        fts: fts_ext,
        fts_dict_len: built_fts.dict_len,
        cols: Some(cols_ext),
        object_bytes: object_bytes.len() as u64,
        commit_gen: 0,
        deduped: true,
        max_feed_ms: spans.iter().filter_map(|s| s.feed_ms).max().unwrap_or(0),
    };
    Ok(BuiltRun {
        run_ref,
        object_bytes,
    })
}

/// In-memory `ChunkReader` serving ONE fetched Parquet row group (or a contiguous window of its
/// column chunks) + its cached footer bytes.
/// Guarantees zero extra S3 GETs or HEADs during Parquet decoding.
#[derive(Clone)]
pub(crate) struct SingleRowGroupReader {
    pub(crate) parquet_len: u64,
    pub(crate) rg_offset: u64,
    pub(crate) rg_bytes: Bytes,
    pub(crate) footer_offset: u64,
    pub(crate) footer_bytes: Bytes,
}

impl Length for SingleRowGroupReader {
    fn len(&self) -> u64 {
        self.parquet_len
    }
}

impl ChunkReader for SingleRowGroupReader {
    type T = Cursor<Bytes>;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        let rg_end = self.rg_offset + self.rg_bytes.len() as u64;
        if start >= self.rg_offset && start <= rg_end {
            let s = (start - self.rg_offset) as usize;
            return Ok(Cursor::new(self.rg_bytes.slice(s..)));
        }
        let footer_end = self.footer_offset + self.footer_bytes.len() as u64;
        if start >= self.footer_offset && start <= footer_end {
            let s = (start - self.footer_offset) as usize;
            return Ok(Cursor::new(self.footer_bytes.slice(s..)));
        }
        Err(ParquetError::General(format!(
            "unexpected parquet get_read({start}) outside rg [{0}..{rg_end}) and footer [{1}..{footer_end})",
            self.rg_offset, self.footer_offset
        )))
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        let end = checked_read_end(start, length)?;
        if start >= self.footer_offset && end <= self.footer_offset + self.footer_bytes.len() as u64
        {
            let s = (start - self.footer_offset) as usize;
            return Ok(self.footer_bytes.slice(s..s + length));
        }
        if start >= self.rg_offset && end <= self.rg_offset + self.rg_bytes.len() as u64 {
            let s = (start - self.rg_offset) as usize;
            return Ok(self.rg_bytes.slice(s..s + length));
        }
        // Parquet reader occasionally reads header magic "PAR1" at offset 0..4
        if start == 0 && length == 4 {
            return Ok(Bytes::from_static(b"PAR1"));
        }
        Err(ParquetError::General(format!(
            "unexpected parquet read [{start}..{end}) outside rg [{0}..{1}) and footer [{2}..{3})",
            self.rg_offset,
            self.rg_offset + self.rg_bytes.len() as u64,
            self.footer_offset,
            self.footer_offset + self.footer_bytes.len() as u64,
        )))
    }
}

/// `start + length` for a read `parquet` asks for. Offsets come from the (untrusted) footer and
/// offset indexes, where a negative `i64` arrives as a `u64` near `u64::MAX`.
fn checked_read_end(start: u64, length: usize) -> parquet::errors::Result<u64> {
    start
        .checked_add(length as u64)
        .ok_or_else(|| ParquetError::General(format!("parquet read {start}+{length} overflows")))
}

/// Sparse `ChunkReader` exposing only the Parquet page-index byte region of a run, so offset
/// indexes can be decoded without fetching anything else from the object.
struct PageIndexRegion {
    file_len: u64,
    start: u64,
    bytes: Bytes,
}

impl Length for PageIndexRegion {
    fn len(&self) -> u64 {
        self.file_len
    }
}

impl ChunkReader for PageIndexRegion {
    type T = Cursor<Bytes>;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        let end = self.start + self.bytes.len() as u64;
        if start >= self.start && start <= end {
            return Ok(Cursor::new(self.bytes.slice((start - self.start) as usize..)));
        }
        Err(ParquetError::General(format!(
            "page index get_read({start}) outside [{}..{end})",
            self.start
        )))
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        let end = checked_read_end(start, length)?;
        let region_end = self.start + self.bytes.len() as u64;
        if start >= self.start && end <= region_end {
            let s = (start - self.start) as usize;
            return Ok(self.bytes.slice(s..s + length));
        }
        Err(ParquetError::General(format!(
            "page index read [{start}..{end}) outside [{}..{region_end})",
            self.start
        )))
    }
}

/// Decode the Thrift `FileMetaData` from cached footer bytes (`metadata | len | PAR1`).
pub(crate) fn decode_footer_metadata(footer_bytes: &[u8]) -> Result<ParquetMetaData> {
    if !parquet_footer_len_matches(footer_bytes) {
        return Err(KuraError::CorruptData("parquet footer length field mismatch".into()));
    }
    let thrift = &footer_bytes[..footer_bytes.len() - 8];
    validate_parquet_footer(thrift, "parquet footer decode")?;
    catch_decoder_panic("parquet footer decode", || {
        ParquetMetaDataReader::decode_metadata(thrift)
            .map_err(|e| KuraError::CorruptData(format!("parquet footer decode: {e}")))
    })
}

/// Byte range `[start, end)` covering every column's offset index, if the file has them.
fn offset_index_range(md: &ParquetMetaData) -> Option<(u64, u64)> {
    let mut lo = u64::MAX;
    let mut hi = 0u64;
    for rg in md.row_groups() {
        for col in rg.columns() {
            let (Some(off), Some(len)) = (col.offset_index_offset(), col.offset_index_length())
            else {
                return None;
            };
            if len <= 0 {
                return None;
            }
            let (Ok(off), Ok(len)) = (u64::try_from(off), u64::try_from(len)) else { return None };
            lo = lo.min(off);
            hi = hi.max(off.checked_add(len)?);
        }
    }
    (lo < hi).then_some((lo, hi))
}

/// Arrow reader metadata that includes per-page offset indexes for a run, cached per run.
///
/// With offset indexes, a row selection lets `TextColumnReader` skip whole data pages that hold
/// none of the selected rows *without decompressing them* during phrase verification. Returns
/// `None` (callers fall back to footer-only metadata) for runs written without offset indexes or
/// whose page index cannot be decoded.
pub(crate) async fn load_page_skip_metadata(
    io: &RunIo,
    run: &RunRef,
    routes: &RoutesSidecar,
) -> Result<Option<ArrowReaderMetadata>> {
    let md = decode_footer_metadata(&routes.parquet_footer_bytes)?;
    let Some((start, end)) = offset_index_range(&md) else {
        return Ok(None);
    };
    if end > routes.parquet_footer_offset {
        return Ok(None);
    }
    let parquet_len = routes.parquet_len;
    let abs_off = run
        .parquet
        .offset
        .checked_add(start)
        .ok_or_else(|| KuraError::CorruptData("page index offset overflow".into()))?;
    let res = io
        .get_decoded_cached(&run.object_key, abs_off, end - start, move |raw| catch_decoder_panic("parquet offset index", || {
            validate_offset_indexes(&md, start, raw)?;
            let region = PageIndexRegion {
                file_len: parquet_len,
                start,
                bytes: Bytes::copy_from_slice(raw),
            };
            let mut reader = ParquetMetaDataReader::new_with_metadata(md)
                .with_column_indexes(false)
                .with_offset_indexes(true);
            reader
                .read_page_indexes_sized(&region, parquet_len)
                .map_err(|e| KuraError::CorruptData(format!("parquet offset index: {e}")))?;
            let full = reader
                .finish()
                .map_err(|e| KuraError::CorruptData(format!("parquet offset index: {e}")))?;
            let meta = ArrowReaderMetadata::try_new(
                Arc::new(full),
                ArrowReaderOptions::new().with_page_index(true),
            )
            .map_err(|e| KuraError::CorruptData(format!("parquet arrow metadata: {e}")))?;
            // Rough RAM estimate: decoded page locations are ~4x their Thrift encoding.
            Ok((meta, raw.len().saturating_mul(4).max(4096)))
        }))
        .await;
    match res {
        Ok(meta) => Ok(Some((*meta).clone())),
        Err(e) => {
            tracing::warn!(run = %run.object_key, error = %e, "offset index unavailable; reading without page skipping");
            Ok(None)
        }
    }
}

/// Loads offset-index metadata (see [`load_page_skip_metadata`]) concurrently with the first
/// row-group fetch, so a cold read pays no extra round trip. The index is cached per run after.
struct PageMetaLoader<'a> {
    pending: Option<
        std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<Option<ArrowReaderMetadata>>> + Send + 'a>,
        >,
    >,
    meta: Option<ArrowReaderMetadata>,
}

impl<'a> PageMetaLoader<'a> {
    fn new(io: &'a RunIo, run: &'a RunRef, routes: &'a RoutesSidecar) -> Self {
        Self {
            pending: Some(Box::pin(load_page_skip_metadata(io, run, routes))),
            meta: None,
        }
    }

    /// Await `fetch`, overlapping it with the metadata load the first time this is called.
    async fn fetch_with<T>(
        &mut self,
        fetch: impl std::future::Future<Output = Result<T>>,
    ) -> Result<T> {
        match self.pending.take() {
            Some(pending) => {
                let (meta, value) = tokio::join!(pending, fetch);
                self.meta = meta?;
                value
            }
            None => fetch.await,
        }
    }

    fn meta(&self) -> Option<ArrowReaderMetadata> {
        self.meta.clone()
    }
}

// Count checks run on the cached value, after `get_decoded_cached` returns, so a warm cache entry
// read under a `CURRENT` whose `row_count` changed is still compared against that `row_count`.
pub(crate) async fn load_routes(io: &RunIo, run: &RunRef) -> Result<Arc<RoutesSidecar>> {
    let routes = io
        .get_decoded_cached(&run.object_key, run.routes.offset, run.routes.len, decode_routes_sidecar)
        .await?;
    check_count("routes sidecar", routes_row_count(&routes) as usize, u64::from(run.row_count))?;
    Ok(routes)
}

pub(crate) async fn load_filter(io: &RunIo, run: &RunRef) -> Result<Arc<FilterSidecar>> {
    io.get_decoded_cached(&run.object_key, run.filter.offset, run.filter.len, decode_filter_sidecar)
        .await
}

pub(crate) fn decode_filter_sidecar(raw: &[u8]) -> Result<(FilterSidecar, usize)> {
    let decompressed = decode_sidecar_zstd(raw, "filter")?;
    let est = decompressed.len() * 2;
    let filter: FilterSidecar = bincode::deserialize(&decompressed)
        .map_err(|e| KuraError::CorruptData(format!("filter bincode decode: {e}")))?;
    let dict_len = filter.name_dict.len();
    for g in &filter.groups {
        for row in &g.rows {
            if (row.name_idx as usize) >= dict_len {
                return Err(KuraError::CorruptData(format!(
                    "filter name_idx {} out of bounds for dict len {dict_len}",
                    row.name_idx
                )));
            }
        }
    }
    Ok((filter, est))
}

pub(crate) async fn load_fts(io: &RunIo, run: &RunRef) -> Result<Arc<FtsIndex>> {
    let checked = |idx: FtsIndex, raw: &[u8]| -> Result<(FtsIndex, usize)> { Ok((idx, (raw.len() * 4).max(4096))) };
    let idx: Arc<FtsIndex> = if run.fts_dict_len > 0 {
        let dict_len = u64::from(run.fts_dict_len);
        if dict_len > run.fts.len {
            let len = run.fts.len;
            return Err(KuraError::CorruptData(format!("fts_dict_len {dict_len} > fts len {len}")));
        }
        io.get_decoded_cached(&run.object_key, run.fts.offset, dict_len, move |raw| {
            checked(decode_fts_v3_dict(raw)?, raw)
        })
        .await?
    } else {
        io.get_decoded_cached(&run.object_key, run.fts.offset, run.fts.len, move |raw| {
            checked(decode_fts_bytes(raw)?, raw)
        })
        .await?
    };
    check_count("fts index", idx.row_count() as usize, u64::from(run.row_count))?;
    Ok(idx)
}

pub(crate) async fn load_cols(io: &RunIo, run: &RunRef) -> Result<Option<Arc<ColsSidecar>>> {
    let Some(ext) = run.cols else {
        return Ok(None);
    };
    let cols = io.get_decoded_cached(&run.object_key, ext.offset, ext.len, decode_cols_sidecar).await?;
    check_count("cols sidecar", cols.start_time_ms.len(), u64::from(run.row_count))?;
    Ok(Some(cols))
}

/// Column indices needed by Query (a) trace load and Query (d) thread reconstruct.
/// Skips `model`, `provider`, `tool_name`, `arrival_time_ms`, tokens, cost, and `attributes_json`.
pub(crate) const QUERY_COL_INDICES: [usize; 14] = [0, 1, 2, 3, 4, 5, 6, 7, 8, 12, 13, 18, 19, 20];

/// Column indices needed by the exact FTS fallback scan (`agent`, `prompt`, `completion`, `tool_io_text`).
const FTS_FALLBACK_COL_INDICES: [usize; 4] = [5, 18, 19, 20];

pub(crate) fn record_batch_to_trace_spans(batch: &RecordBatch) -> Result<Vec<TraceSpan>> {
    let n = batch.num_rows();
    let col_str = |idx: usize| -> &StringArray {
        batch
            .column(idx)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("StringArray column")
    };
    let col_lstr = |idx: usize| -> &LargeStringArray {
        batch
            .column(idx)
            .as_any()
            .downcast_ref::<LargeStringArray>()
            .expect("LargeStringArray column")
    };
    let col_i32 = |idx: usize| -> &Int32Array {
        batch
            .column(idx)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("Int32Array column")
    };
    let col_i64 = |idx: usize| -> &Int64Array {
        batch
            .column(idx)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("Int64Array column")
    };

    let c_trace = col_str(0);
    let c_span = col_str(1);
    let c_parent = col_str(2);
    let c_thread = col_str(3);
    let c_turn = col_i32(4);
    let c_agent = col_str(5);
    let c_name = col_str(6);
    let c_stype = col_str(7);
    let c_status = col_str(8);
    let c_start = col_i64(9);
    let c_end = col_i64(10);
    let c_prompt = col_lstr(11);
    let c_comp = col_lstr(12);
    let c_tio = col_lstr(13);

    let mut spans = Vec::with_capacity(n);
    for i in 0..n {
        let parent_span_id = if c_parent.is_null(i) {
            None
        } else {
            Some(SpanId::parse(c_parent.value(i))?)
        };
        spans.push(TraceSpan {
            trace_id: TraceId::parse(c_trace.value(i))?,
            span_id: SpanId::parse(c_span.value(i))?,
            parent_span_id,
            thread_id: ThreadId(c_thread.value(i).to_string()),
            turn_index: c_turn.value(i),
            agent: c_agent.value(i).to_string(),
            name: c_name.value(i).to_string(),
            span_type: c_stype.value(i).to_string(),
            status: c_status.value(i).to_string(),
            start_time_ms: c_start.value(i),
            end_time_ms: c_end.value(i),
            prompt: (!c_prompt.is_null(i)).then(|| c_prompt.value(i).to_string()),
            completion: (!c_comp.is_null(i)).then(|| c_comp.value(i).to_string()),
            tool_io_text: (!c_tio.is_null(i)).then(|| c_tio.value(i).to_string()),
        });
    }
    Ok(spans)
}

pub(crate) fn build_row_selection(rg: &RowGroupRange, intervals: &[(u32, u32)]) -> Option<RowSelection> {
    let rg_len = rg.row_end.saturating_sub(rg.row_start) as usize;
    let mut local: Vec<(usize, usize)> = Vec::new();
    for &(lo, hi) in intervals {
        let s = lo.max(rg.row_start);
        let e = hi.min(rg.row_end);
        if e > s {
            local.push(((s - rg.row_start) as usize, (e - rg.row_start) as usize));
        }
    }
    if local.is_empty() {
        return Some(RowSelection::from(vec![RowSelector::skip(rg_len)]));
    }
    local.sort_unstable();
    let mut selectors = Vec::with_capacity(local.len() * 2 + 1);
    let mut cursor = 0usize;
    for (s, e) in local {
        if s > cursor {
            selectors.push(RowSelector::skip(s - cursor));
        }
        let eff_s = s.max(cursor);
        if e > eff_s {
            selectors.push(RowSelector::select(e - eff_s));
            cursor = e;
        }
    }
    if cursor < rg_len {
        selectors.push(RowSelector::skip(rg_len - cursor));
    }
    Some(RowSelection::from(selectors))
}

/// Decode one or more Parquet row groups as projected `TraceSpan`s, coalescing contiguous
/// row-group byte ranges (up to 32 MiB compressed per S3 GET).
pub(crate) async fn read_row_groups_trace_spans(
    io: &RunIo,
    run: &RunRef,
    routes: &RoutesSidecar,
    rgs: &[&RowGroupRange],
    row_intervals: &[(u32, u32)],
) -> Result<Vec<TraceSpan>> {
    read_row_groups_trace_spans_impl(io, run, routes, rgs, row_intervals, true).await
}

/// Uncached variant used by phrase/fallback FTS verification so rare scans never evict hot caches.
pub(crate) async fn read_row_groups_trace_spans_uncached(
    io: &RunIo,
    run: &RunRef,
    routes: &RoutesSidecar,
    rgs: &[&RowGroupRange],
    row_intervals: &[(u32, u32)],
) -> Result<Vec<TraceSpan>> {
    read_row_groups_trace_spans_impl(io, run, routes, rgs, row_intervals, false).await
}

async fn read_row_groups_trace_spans_impl(
    io: &RunIo,
    run: &RunRef,
    routes: &RoutesSidecar,
    rgs: &[&RowGroupRange],
    row_intervals: &[(u32, u32)],
    cached: bool,
) -> Result<Vec<TraceSpan>> {
    if rgs.is_empty() {
        return Ok(Vec::new());
    }
    const MAX_COALESCED_BYTES: u64 = 32 * 1024 * 1024;
    const MAX_GAP_BYTES: u64 = 64 * 1024;
    let mut windows: Vec<(u64, u64, Vec<&RowGroupRange>)> = Vec::new();
    for &rg in rgs {
        let rg_start = rg.byte_offset;
        let rg_end = rg.byte_offset.checked_add(rg.byte_len).ok_or_else(|| {
            KuraError::CorruptData(format!("row group {} byte range overflow", rg.rg_index))
        })?;
        if let Some(last) = windows.last_mut() {
            let gap = rg_start.saturating_sub(last.1);
            let new_len = rg_end.saturating_sub(last.0);
            if rg_start >= last.1 && gap <= MAX_GAP_BYTES && new_len <= MAX_COALESCED_BYTES {
                last.1 = rg_end;
                last.2.push(rg);
                continue;
            }
        }
        windows.push((rg_start, rg_end, vec![rg]));
    }

    let mut out = Vec::new();
    for (win_start, win_end, win_rgs) in windows {
        let win_len = win_end - win_start;
        let abs_off = run.parquet.offset.checked_add(win_start).ok_or_else(|| {
            KuraError::CorruptData("parquet window offset overflow".into())
        })?;
        let win_bytes = if cached {
            io.get_range_cached(&run.object_key, abs_off, win_len).await?
        } else {
            io.get_range_uncached(&run.object_key, abs_off, win_len).await?
        };
        let mut rg_jobs: Vec<(RowGroupRange, Bytes)> = Vec::with_capacity(win_rgs.len());
        for rg in win_rgs {
            let rel_s = (rg.byte_offset - win_start) as usize;
            let rel_e = rel_s
                .checked_add(rg.byte_len as usize)
                .ok_or_else(|| KuraError::CorruptData("row group slice overflow".into()))?;
            if rel_e > win_bytes.len() {
                return Err(KuraError::CorruptData(format!(
                    "row group {} slice [{rel_s}..{rel_e}) exceeds fetched window {}",
                    rg.rg_index,
                    win_bytes.len()
                )));
            }
            rg_jobs.push(((*rg).clone(), win_bytes.slice(rel_s..rel_e)));
        }
        let parquet_len = routes.parquet_len;
        let footer_offset = routes.parquet_footer_offset;
        let footer_bytes = Bytes::copy_from_slice(&routes.parquet_footer_bytes);
        let intervals_owned = row_intervals.to_vec();
        let decoded = tokio::task::spawn_blocking(move || catch_decoder_panic("parquet trace decode", || {
            let mut batch_out = Vec::new();
            for (rg, rg_slice) in rg_jobs {
                batch_out.extend(crate::par_decode::decode_row_group_trace_spans(
                    parquet_len,
                    footer_offset,
                    footer_bytes.clone(),
                    &rg,
                    rg_slice,
                    &intervals_owned,
                )?);
            }
            Ok::<_, KuraError>(batch_out)
        }))
        .await
        .map_err(|e| KuraError::Internal(format!("parquet decode join: {e}")))??;
        out.extend(decoded);
    }
    Ok(out)
}

/// Decode one or more Parquet row groups as full `Span` structs (all 22 columns, including
/// `model`, `provider`, `tool_name`, tokens, cost, and `attributes_json`) for the UI inspector.
pub(crate) async fn read_row_groups_full_spans(
    io: &RunIo,
    run: &RunRef,
    routes: &RoutesSidecar,
    rgs: &[&RowGroupRange],
    row_intervals: &[(u32, u32)],
) -> Result<Vec<Span>> {
    if rgs.is_empty() {
        return Ok(Vec::new());
    }
    const MAX_COALESCED_BYTES: u64 = 32 * 1024 * 1024;
    const MAX_GAP_BYTES: u64 = 64 * 1024;
    let mut windows: Vec<(u64, u64, Vec<&RowGroupRange>)> = Vec::new();
    for &rg in rgs {
        let rg_start = rg.byte_offset;
        let rg_end = rg.byte_offset.checked_add(rg.byte_len).ok_or_else(|| {
            KuraError::CorruptData(format!("row group {} byte range overflow", rg.rg_index))
        })?;
        if let Some(last) = windows.last_mut() {
            let gap = rg_start.saturating_sub(last.1);
            let new_len = rg_end.saturating_sub(last.0);
            if rg_start >= last.1 && gap <= MAX_GAP_BYTES && new_len <= MAX_COALESCED_BYTES {
                last.1 = rg_end;
                last.2.push(rg);
                continue;
            }
        }
        windows.push((rg_start, rg_end, vec![rg]));
    }

    let mut out = Vec::new();
    for (win_start, win_end, win_rgs) in windows {
        let win_len = win_end - win_start;
        let abs_off = run.parquet.offset.checked_add(win_start).ok_or_else(|| {
            KuraError::CorruptData("parquet window offset overflow".into())
        })?;
        let win_bytes = io.get_range_cached(&run.object_key, abs_off, win_len).await?;
        let mut rg_jobs: Vec<(RowGroupRange, Bytes)> = Vec::with_capacity(win_rgs.len());
        for rg in win_rgs {
            let rel_s = (rg.byte_offset - win_start) as usize;
            let rel_e = rel_s
                .checked_add(rg.byte_len as usize)
                .ok_or_else(|| KuraError::CorruptData("row group slice overflow".into()))?;
            if rel_e > win_bytes.len() {
                return Err(KuraError::CorruptData(format!(
                    "row group {} slice [{rel_s}..{rel_e}) exceeds fetched window {}",
                    rg.rg_index,
                    win_bytes.len()
                )));
            }
            rg_jobs.push(((*rg).clone(), win_bytes.slice(rel_s..rel_e)));
        }
        let parquet_len = routes.parquet_len;
        let footer_offset = routes.parquet_footer_offset;
        let footer_bytes = Bytes::copy_from_slice(&routes.parquet_footer_bytes);
        let intervals_owned = row_intervals.to_vec();
        let decoded = tokio::task::spawn_blocking(move || catch_decoder_panic("parquet detail decode", || {
            let mut batch_out = Vec::new();
            for (rg, rg_slice) in rg_jobs {
                let reader = SingleRowGroupReader {
                    parquet_len,
                    rg_offset: rg.byte_offset,
                    rg_bytes: rg_slice,
                    footer_offset,
                    footer_bytes: footer_bytes.clone(),
                };
                let builder = ParquetRecordBatchReaderBuilder::try_new(reader).map_err(|e| {
                    KuraError::CorruptData(format!("parquet open rg {}: {e}", rg.rg_index))
                })?;
                if rg.rg_index >= builder.metadata().num_row_groups() {
                    return Err(KuraError::CorruptData(format!(
                        "routes rg_index {} >= num_row_groups {}",
                        rg.rg_index,
                        builder.metadata().num_row_groups()
                    )));
                }
                let mut builder = builder;
                if let Some(sel) = build_row_selection(&rg, &intervals_owned) {
                    builder = builder.with_row_selection(sel);
                }
                let batch_reader = builder
                    .with_row_groups(vec![rg.rg_index])
                    .with_batch_size(2048)
                    .build()
                    .map_err(|e| {
                        KuraError::CorruptData(format!("parquet build detail reader: {e}"))
                    })?;
                for batch_res in batch_reader {
                    let batch = batch_res.map_err(|e| {
                        KuraError::CorruptData(format!("parquet detail batch: {e}"))
                    })?;
                    batch_out.extend(record_batch_to_spans(&batch)?);
                }
            }
            Ok::<_, KuraError>(batch_out)
        }))
        .await
        .map_err(|e| KuraError::Internal(format!("parquet detail join: {e}")))??;
        out.extend(decoded);
    }
    Ok(out)
}

/// Projected, uncached 4-column scan (`agent`, `prompt`, `completion`, `tool_io_text`) on
/// `spawn_blocking`, optionally narrowed by `row_intervals` from FTS fragment intersection so
/// phrase/punctuation fallback never evicts warm caches or stalls async worker threads.
pub(crate) async fn scan_row_group_fts_fallback_uncached(
    io: &RunIo,
    run: &RunRef,
    routes: &RoutesSidecar,
    rg: &RowGroupRange,
    row_intervals: Option<&[(u32, u32)]>,
) -> Result<Vec<(String, Option<String>, Option<String>, Option<String>)>> {
    let abs_off = checked_offset(run.parquet.offset, rg.byte_offset, "row group")?;
    let rg_bytes = io
        .get_range_uncached(&run.object_key, abs_off, rg.byte_len)
        .await?;
    let parquet_len = routes.parquet_len;
    let footer_offset = routes.parquet_footer_offset;
    let footer_bytes = Bytes::copy_from_slice(&routes.parquet_footer_bytes);
    let rg_owned = rg.clone();
    let intervals_owned = row_intervals.map(|s| s.to_vec());

    tokio::task::spawn_blocking(move || catch_decoder_panic("parquet fts fallback decode", || {
        let reader = SingleRowGroupReader {
            parquet_len,
            rg_offset: rg_owned.byte_offset,
            rg_bytes,
            footer_offset,
            footer_bytes,
        };
        let builder = ParquetRecordBatchReaderBuilder::try_new(reader).map_err(|e| {
            KuraError::CorruptData(format!("parquet open rg {}: {e}", rg_owned.rg_index))
        })?;
        if rg_owned.rg_index >= builder.metadata().num_row_groups() {
            return Err(KuraError::CorruptData(format!(
                "routes rg_index {} out of range",
                rg_owned.rg_index
            )));
        }
        let mask = ProjectionMask::roots(builder.parquet_schema(), FTS_FALLBACK_COL_INDICES);
        let mut builder = builder.with_projection(mask);
        if let Some(ref ivs) = intervals_owned {
            if let Some(sel) = build_row_selection(&rg_owned, ivs) {
                builder = builder.with_row_selection(sel);
            }
        }
        let batch_reader = builder
            .with_row_groups(vec![rg_owned.rg_index])
            .with_batch_size(2048)
            .build()
            .map_err(|e| {
                KuraError::CorruptData(format!("parquet build fts fallback reader: {e}"))
            })?;

        let mut out = Vec::new();
        for batch_res in batch_reader {
            let batch =
                batch_res.map_err(|e| KuraError::CorruptData(format!("parquet fts batch: {e}")))?;
            let c_agent = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("agent StringArray");
            let c_prompt = batch
                .column(1)
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .expect("prompt LargeStringArray");
            let c_comp = batch
                .column(2)
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .expect("completion LargeStringArray");
            let c_tio = batch
                .column(3)
                .as_any()
                .downcast_ref::<LargeStringArray>()
                .expect("tool_io LargeStringArray");
            for i in 0..batch.num_rows() {
                out.push((
                    c_agent.value(i).to_string(),
                    (!c_prompt.is_null(i)).then(|| c_prompt.value(i).to_string()),
                    (!c_comp.is_null(i)).then(|| c_comp.value(i).to_string()),
                    (!c_tio.is_null(i)).then(|| c_tio.value(i).to_string()),
                ));
            }
        }
        Ok(out)
    }))
    .await
    .map_err(|e| KuraError::Internal(format!("fts fallback decode join: {e}")))?
}

/// Read all spans in a run (used during compaction; bypasses query cache, decodes on
/// `spawn_blocking`, and verifies exact row count!).
pub(crate) async fn read_all_run_spans_uncached(io: &RunIo, run: &RunRef) -> Result<Vec<Span>> {
    let raw_routes = io
        .get_range_uncached(&run.object_key, run.routes.offset, run.routes.len)
        .await?;
    let (routes, _) = tokio::task::spawn_blocking(move || decode_routes_sidecar(raw_routes.as_ref()))
        .await
        .map_err(|e| KuraError::Internal(format!("routes decode join: {e}")))??;
    check_count("routes sidecar", routes_row_count(&routes) as usize, u64::from(run.row_count))?;

    // `row_count` is checked against what decodes below; never pre-allocate on its word alone.
    let mut all = Vec::with_capacity(run.row_count.min(65_536) as usize);
    let footer_bytes = Bytes::copy_from_slice(&routes.parquet_footer_bytes);
    for rg in &routes.row_groups {
        let abs_off = checked_offset(run.parquet.offset, rg.byte_offset, "row group")?;
        let rg_bytes = io
            .get_range_uncached(&run.object_key, abs_off, rg.byte_len)
            .await?;
        let parquet_len = routes.parquet_len;
        let footer_offset = routes.parquet_footer_offset;
        let footer_clone = footer_bytes.clone();
        let rg_owned = rg.clone();
        let decoded = tokio::task::spawn_blocking(move || catch_decoder_panic("parquet compaction decode", || {
            let reader = SingleRowGroupReader {
                parquet_len,
                rg_offset: rg_owned.byte_offset,
                rg_bytes,
                footer_offset,
                footer_bytes: footer_clone,
            };
            let builder = ParquetRecordBatchReaderBuilder::try_new(reader).map_err(|e| {
                KuraError::CorruptData(format!("parquet open rg {}: {e}", rg_owned.rg_index))
            })?;
            if rg_owned.rg_index >= builder.metadata().num_row_groups() {
                return Err(KuraError::CorruptData(format!(
                    "routes rg_index {} >= num_row_groups {}",
                    rg_owned.rg_index,
                    builder.metadata().num_row_groups()
                )));
            }
            let batch_reader = builder
                .with_row_groups(vec![rg_owned.rg_index])
                .with_batch_size(2048)
                .build()
                .map_err(|e| KuraError::CorruptData(format!("parquet build reader: {e}")))?;
            let mut rg_spans = Vec::new();
            for batch_res in batch_reader {
                let batch =
                    batch_res.map_err(|e| KuraError::CorruptData(format!("parquet batch: {e}")))?;
                rg_spans.extend(record_batch_to_spans(&batch)?);
            }
            Ok::<_, KuraError>(rg_spans)
        }))
        .await
        .map_err(|e| KuraError::Internal(format!("compact decode join: {e}")))??;
        all.extend(decoded);
    }
    check_count(&format!("run {} spans", run.id), all.len(), u64::from(run.row_count))?;
    crate::feed::attach_feed(io, run, &mut all).await?;
    Ok(all)
}

impl FilterSidecar {
    /// Newest `top_k` rows of one `(agent, status)` group, skipping identities in `exclude`
    /// (copies superseded by a newer copy in another run).
    pub(crate) fn query_top_k(
        &self,
        filter: &MetadataFilter,
        exclude: Option<&std::collections::HashSet<(u128, u128)>>,
    ) -> Vec<MetadataRow> {
        let Ok(idx) = self.groups.binary_search_by(|g| {
            g.agent
                .cmp(&filter.agent)
                .then_with(|| g.status.cmp(&filter.status))
        }) else {
            return Vec::new();
        };
        let group = &self.groups[idx];
        if group.max_start_ms < filter.window_start_ms
            || group.min_start_ms > filter.window_end_ms
        {
            return Vec::new();
        }
        let mut out = Vec::with_capacity(filter.top_k.min(group.rows.len()));
        for r in &group.rows {
            if r.start_time_ms > filter.window_end_ms {
                continue;
            }
            if r.start_time_ms < filter.window_start_ms {
                break; // rows are sorted start_time_ms DESC
            }
            if exclude.is_some_and(|ex| ex.contains(&(r.trace_id, r.span_id))) {
                continue;
            }
            out.push(MetadataRow {
                trace_id: TraceId(r.trace_id).to_ulid_string(),
                span_id: SpanId(r.span_id).to_ulid_string(),
                start_time_ms: r.start_time_ms,
                name: self.name_dict[r.name_idx as usize].clone(),
                status: group.status.clone(),
                agent: group.agent.clone(),
            });
            if out.len() >= filter.top_k {
                break;
            }
        }
        out
    }
}

/// Contiguous byte window covering the physical chunks of `columns` inside one row group.
/// Always ONE range per row group: chunks between two selected columns are read through instead of
/// paying another S3 round trip.
pub(crate) fn column_chunk_window(
    metadata: &ParquetMetaData,
    rg: &RowGroupRange,
    columns: &[usize],
) -> Result<(u64, u64)> {
    let rg_meta = metadata.row_groups().get(rg.rg_index).ok_or_else(|| {
        KuraError::CorruptData(format!(
            "routes rg_index {} >= parquet num_row_groups {}",
            rg.rg_index,
            metadata.num_row_groups()
        ))
    })?;
    let mut start = u64::MAX;
    let mut end = 0u64;
    for &idx in columns {
        let col = rg_meta.columns().get(idx).ok_or_else(|| {
            KuraError::CorruptData(format!("row group {} has no column {idx}", rg.rg_index))
        })?;
        let (off, len) = col.byte_range();
        start = start.min(off);
        end = end.max(off + len);
    }
    if start < rg.byte_offset || end <= start || end - rg.byte_offset > rg.byte_len {
        return Err(KuraError::CorruptData(format!(
            "row group {} column window [{start}..{end}) outside its byte range",
            rg.rg_index
        )));
    }
    Ok((start, end - start))
}

/// Targeted single-or-multi-column uncached Parquet reader used to verify `maybe` rows in
/// complex phrase search (`POST /v1/search`), SSE tailing (`GET /v1/tail`), and phrase-filtered
/// rollups (`POST /v1/aggregate`). Projects ONLY the text columns the query needs (e.g. only
/// `completion` for `completion:"I cannot help with that"`), fetches only the contiguous byte
/// window covering those column chunks, and uses Parquet offset-index page skipping (fetched
/// concurrently on the first read and cached per run) to decode only the pages holding candidate
/// row ordinals via `RowSelection` on `spawn_blocking`.
pub(crate) struct TextColumnReader<'a> {
    io: &'a RunIo,
    run: &'a RunRef,
    routes: &'a RoutesSidecar,
    columns: Vec<usize>,
    prompt_slot: Option<usize>,
    comp_slot: Option<usize>,
    tool_slot: Option<usize>,
    footer: Option<(ArrowReaderMetadata, Bytes)>,
    page_meta: PageMetaLoader<'a>,
}

impl<'a> TextColumnReader<'a> {
    pub(crate) fn new(
        io: &'a RunIo,
        run: &'a RunRef,
        routes: &'a RoutesSidecar,
        need_prompt: bool,
        need_completion: bool,
        need_tool: bool,
    ) -> Self {
        let mut columns: Vec<usize> = Vec::with_capacity(3);
        let mut slot = |need: bool, col: usize| {
            need.then(|| {
                columns.push(col);
                columns.len() - 1
            })
        };
        let prompt_slot = slot(need_prompt, 18);
        let comp_slot = slot(need_completion, 19);
        let tool_slot = slot(need_tool, 20);
        Self {
            io,
            run,
            routes,
            columns,
            prompt_slot,
            comp_slot,
            tool_slot,
            footer: None,
            page_meta: PageMetaLoader::new(io, run, routes),
        }
    }

    fn footer(&mut self) -> Result<(ArrowReaderMetadata, Bytes)> {
        if let Some(footer) = &self.footer {
            return Ok(footer.clone());
        }
        let footer_bytes = Bytes::copy_from_slice(&self.routes.parquet_footer_bytes);
        let md = Arc::new(decode_footer_metadata(&self.routes.parquet_footer_bytes)?);
        let meta = ArrowReaderMetadata::try_new(md, ArrowReaderOptions::default())
            .map_err(|e| KuraError::CorruptData(format!("parquet verify footer: {e}")))?;
        Ok(self.footer.insert((meta, footer_bytes)).clone())
    }

    /// Decode `ordinals` and keep what `map_row(ordinal, prompt, completion, tool_io)` returns.
    /// `map_row` runs inside the decode task, so only its output outlives one row group.
    pub(crate) async fn filter_map_ordinals<T, F>(
        &mut self,
        ordinals: &[u32],
        map_row: F,
    ) -> Result<Vec<T>>
    where
        T: Send + 'static,
        F: Fn(u32, Option<&str>, Option<&str>, Option<&str>) -> Option<T> + Clone + Send + 'static,
    {
        if ordinals.is_empty() || self.columns.is_empty() {
            return Ok(Vec::new());
        }
        let mut sorted_ords = ordinals.to_vec();
        sorted_ords.sort_unstable();
        sorted_ords.dedup();

        let (footer_meta, footer_bytes) = self.footer()?;
        let routes = self.routes;
        let (prompt_slot, comp_slot, tool_slot) =
            (self.prompt_slot, self.comp_slot, self.tool_slot);

        let mut out = Vec::new();
        for rg in &routes.row_groups {
            let lo_idx = sorted_ords.partition_point(|&o| o < rg.row_start);
            let hi_idx = sorted_ords.partition_point(|&o| o < rg.row_end);
            if lo_idx >= hi_idx {
                continue;
            }
            let rg_ords: Vec<u32> = sorted_ords[lo_idx..hi_idx].to_vec();
            let mut intervals: Vec<(u32, u32)> = Vec::new();
            for &o in &rg_ords {
                if let Some(last) = intervals.last_mut() {
                    if last.1 == o {
                        last.1 = o + 1;
                        continue;
                    }
                }
                intervals.push((o, o + 1));
            }

            let (win_start, win_len) =
                column_chunk_window(footer_meta.metadata(), rg, &self.columns)?;
            let win_bytes = self
                .page_meta
                .fetch_with(self.io.get_range_uncached(
                    &self.run.object_key,
                    checked_offset(self.run.parquet.offset, win_start, "column window")?,
                    win_len,
                ))
                .await?;
            let reader = SingleRowGroupReader {
                parquet_len: routes.parquet_len,
                rg_offset: win_start,
                rg_bytes: win_bytes,
                footer_offset: routes.parquet_footer_offset,
                footer_bytes: footer_bytes.clone(),
            };
            let rg_owned = rg.clone();
            let meta_clone = self
                .page_meta
                .meta()
                .unwrap_or_else(|| footer_meta.clone());
            let columns = self.columns.clone();
            let map_row = map_row.clone();

            let rg_rows = tokio::task::spawn_blocking(move || catch_decoder_panic("parquet verify decode", || {
                let builder =
                    ParquetRecordBatchReaderBuilder::new_with_metadata(reader, meta_clone);
                let mask = ProjectionMask::roots(builder.parquet_schema(), columns);
                let mut builder = builder.with_projection(mask);
                if let Some(sel) = build_row_selection(&rg_owned, &intervals) {
                    builder = builder.with_row_selection(sel);
                }
                let batch_reader = builder
                    .with_row_groups(vec![rg_owned.rg_index])
                    .with_batch_size(2048)
                    .build()
                    .map_err(|e| KuraError::CorruptData(format!("parquet verify reader: {e}")))?;

                let mut kept = Vec::new();
                let mut ord_cursor = 0usize;
                for batch_res in batch_reader {
                    let batch = batch_res.map_err(|e| {
                        KuraError::CorruptData(format!("parquet verify batch: {e}"))
                    })?;
                    let c_prompt = prompt_slot.map(|s| {
                        batch
                            .column(s)
                            .as_any()
                            .downcast_ref::<LargeStringArray>()
                            .expect("prompt LargeStringArray")
                    });
                    let c_comp = comp_slot.map(|s| {
                        batch
                            .column(s)
                            .as_any()
                            .downcast_ref::<LargeStringArray>()
                            .expect("completion LargeStringArray")
                    });
                    let c_tool = tool_slot.map(|s| {
                        batch
                            .column(s)
                            .as_any()
                            .downcast_ref::<LargeStringArray>()
                            .expect("tool_io LargeStringArray")
                    });
                    for i in 0..batch.num_rows() {
                        let ord = *rg_ords.get(ord_cursor).ok_or_else(|| {
                            KuraError::CorruptData("parquet verify row count mismatch".into())
                        })?;
                        ord_cursor += 1;
                        kept.extend(map_row(
                            ord,
                            c_prompt.and_then(|c| (!c.is_null(i)).then(|| c.value(i))),
                            c_comp.and_then(|c| (!c.is_null(i)).then(|| c.value(i))),
                            c_tool.and_then(|c| (!c.is_null(i)).then(|| c.value(i))),
                        ));
                    }
                }
                Ok::<_, KuraError>(kept)
            }))
            .await
            .map_err(|e| KuraError::Internal(format!("parquet verify join: {e}")))??;
            out.extend(rg_rows);
        }
        Ok(out)
    }
}

/// Write-through admit freshly written WAL sidecars & row groups into cache for instant freshness!
/// Copies each slice into a right-sized `Bytes` buffer so small cached sidecars never pin the
/// entire packed WAL allocation in RAM.
pub(crate) fn admit_built_run_to_cache(io: &RunIo, built: &BuiltRun) {
    let r = &built.run_ref;
    let b = &built.object_bytes;
    io.admit_range(
        &r.object_key,
        r.routes.offset,
        Bytes::copy_from_slice(
            &b[r.routes.offset as usize..(r.routes.offset + r.routes.len) as usize],
        ),
    );
    io.admit_range(
        &r.object_key,
        r.filter.offset,
        Bytes::copy_from_slice(
            &b[r.filter.offset as usize..(r.filter.offset + r.filter.len) as usize],
        ),
    );
    if r.fts_dict_len > 0 {
        let dl = r.fts_dict_len as usize;
        io.admit_range(
            &r.object_key,
            r.fts.offset,
            Bytes::copy_from_slice(&b[r.fts.offset as usize..r.fts.offset as usize + dl]),
        );
    } else {
        io.admit_range(
            &r.object_key,
            r.fts.offset,
            Bytes::copy_from_slice(&b[r.fts.offset as usize..(r.fts.offset + r.fts.len) as usize]),
        );
    }
    if let Some(cols) = r.cols {
        io.admit_range(
            &r.object_key,
            cols.offset,
            Bytes::copy_from_slice(&b[cols.offset as usize..(cols.offset + cols.len) as usize]),
        );
    }
    if let Ok((routes, _)) = decode_routes_sidecar(
        &b[r.routes.offset as usize..(r.routes.offset + r.routes.len) as usize],
    ) {
        for rg in &routes.row_groups {
            let start = (r.parquet.offset + rg.byte_offset) as usize;
            let end = start + rg.byte_len as usize;
            if end <= b.len() {
                io.admit_range(
                    &r.object_key,
                    r.parquet.offset + rg.byte_offset,
                    Bytes::copy_from_slice(&b[start..end]),
                );
            }
        }
    }
}

/// Keep unused `Read` import clean when needed by parquet internals.
#[allow(dead_code)]
fn _assert_cursor_read(_c: &mut Cursor<Bytes>) -> usize {
    let mut buf = [0u8; 1];
    _c.read(&mut buf).unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metrics::Metrics;

    fn text_span(i: usize) -> Span {
        Span {
            trace_id: TraceId(i as u128 + 1),
            span_id: SpanId(i as u128 + 1),
            parent_span_id: None,
            thread_id: ThreadId(format!("thread-{i:05}")),
            turn_index: 0,
            agent: "agent".into(),
            name: "llm.chat".into(),
            span_type: "llm".into(),
            status: "ok".into(),
            model: None,
            provider: None,
            tool_name: None,
            start_time_ms: i as i64,
            end_time_ms: i as i64 + 1,
            arrival_time_ms: i as i64 + 1,
            input_tokens: 0,
            output_tokens: 0,
            cost_usd: 0.0,
            prompt: Some(format!("prompt {i}")),
            completion: (i % 3 != 0).then(|| format!("completion {i}")),
            tool_io_text: (i % 2 != 0).then(|| format!("tool {i}")),
            attributes_json: "{}".into(),
            feed_ms: None,
        }
    }

    #[tokio::test]
    async fn text_column_reads_fetch_only_selected_chunks_across_row_groups() {
        let rows = MAX_ROW_GROUP_ROWS + 52;
        let spans: Vec<Span> = (0..rows).map(text_span).collect();
        let built =
            build_run(spans, RunKind::Compacted, |id| format!("runs/{id}.krun"), 3).unwrap();
        let run = &built.run_ref;
        let io =
            RunIo::in_memory("", 16 * 1024 * 1024, None, 0, Arc::new(Metrics::default())).unwrap();
        io.put_if_absent(&run.object_key, built.object_bytes.clone())
            .await
            .unwrap();
        let routes = load_routes(&io, run).await.unwrap();
        assert_eq!(routes.row_groups.len(), 2);
        let expected = read_all_run_spans_uncached(&io, run).await.unwrap();

        let last = rows as u32 - 1;
        let ords = [0, 1, 1_024, 2_047, 2_048, 2_050, last];
        let row = |o: u32, p: Option<&str>, c: Option<&str>, t: Option<&str>| {
            Some((
                o,
                p.map(str::to_owned),
                c.map(str::to_owned),
                t.map(str::to_owned),
            ))
        };
        for mask in 1..8u8 {
            let (p, c, t) = (mask & 1 != 0, mask & 2 != 0, mask & 4 != 0);
            let mut reader = TextColumnReader::new(&io, run, &routes, p, c, t);
            // Two reads cover the footer reuse between calls.
            let mut got = reader.filter_map_ordinals(&ords[..2], row).await.unwrap();
            got.extend(reader.filter_map_ordinals(&ords[2..], row).await.unwrap());
            let want: Vec<_> = ords
                .iter()
                .map(|&o| {
                    let s = &expected[o as usize];
                    (
                        o,
                        s.prompt.clone().filter(|_| p),
                        s.completion.clone().filter(|_| c),
                        s.tool_io_text.clone().filter(|_| t),
                    )
                })
                .collect();
            assert_eq!(got, want, "prompt={p} completion={c} tool={t}");
        }

        let footer = Bytes::copy_from_slice(&routes.parquet_footer_bytes);
        let meta = ParquetMetaDataReader::new()
            .parse_and_finish(&footer)
            .unwrap();
        let completion = meta.row_group(1).column(19).byte_range();
        assert_eq!(
            column_chunk_window(&meta, &routes.row_groups[1], &[19]).unwrap(),
            completion
        );
        // The truncated object ends with the completion chunk, so a whole-row-group GET fails.
        let mut cut = run.clone();
        cut.object_key = "runs/cut.krun".into();
        let cut_end = (completion.0 + completion.1) as usize;
        io.put_if_absent(&cut.object_key, built.object_bytes.slice(..cut_end))
            .await
            .unwrap();
        let got = TextColumnReader::new(&io, &cut, &routes, false, true, false)
            .filter_map_ordinals(&[last], row)
            .await
            .unwrap();
        assert_eq!(
            got,
            vec![(last, None, expected[last as usize].completion.clone(), None)]
        );
    }
}
