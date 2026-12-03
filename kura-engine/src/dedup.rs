//! Span identity and repeated-span handling.
//!
//! A span is identified by `(trace_id, span_id)`. When the same identity is stored more than once
//! (a collector re-sends spans regrouped into different batches, a retry lands after its batch
//! receipt has aged out of `CURRENT`, or a span is sent once when it starts and again when it
//! ends), exactly one stored copy is visible to every query: the **winner**.
//!
//! Winner rule, compared in this order (highest wins):
//! 1. `arrival_time_ms` (the later arrival wins),
//! 2. `end_time_ms` (so a "span ended" copy beats a "span started" copy sent in the same ms),
//! 3. commit order: within one batch the later position wins; across runs the higher
//!    `RunRef::commit_gen` wins (the `CURRENT` generation that published the rows; rewrites and
//!    compaction outputs keep the newest generation of their sources, so a rewrite never changes
//!    a winner), then a WAL run beats a compacted run, then the later WAL publish (position in
//!    `live_runs`), then the newer run id (ULID); inside one run the higher row ordinal wins.
//!    `commit_gen` is `0` on runs from before span dedup, so among those the old order applies.
//!
//! Where repeats are removed:
//! - [`dedup_batch`] drops repeats inside one ingest batch before its WAL run is written, and
//!   inside one compaction batch before the merged run is written.
//! - [`superseded`] finds losing copies that sit in *different* live runs (which compaction may
//!   never merge), plus repeats inside one legacy run (`RunRef::deduped == false`, written before
//!   span dedup), and returns per-run row masks. Read paths subtract those masks. It reads only
//!   the `routes` and `cols` sidecars of runs whose trace-id ranges overlap, groups rows of
//!   traces present in 2+ runs by their 64-bit `span_hash`, and reads the exact `span_id`,
//!   `end_time_ms` and `arrival_time_ms` columns from Parquet ONLY for rows whose hashes collide,
//!   so a hash collision can never hide a distinct span. With no repeated spans it never touches
//!   Parquet. Results are cached per live-run set, so a stable generation computes them once.

use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::{Arc, LazyLock, Mutex};

use arrow::array::{Array, Int64Array, StringArray};
use bytes::Bytes;
use futures::stream::{self, StreamExt, TryStreamExt};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ProjectionMask;
use roaring::RoaringBitmap;
use serde::Serialize;

use crate::catalog::Manifest;
use crate::index::FtsIndex;
use crate::model::{
    AgentCount, KuraError, MetadataFilter, MetadataRow, Result, Span, SpanId, ThreadId, ThreadSummary,
    TraceId,
};
use crate::query::select_overlapping_row_groups;
use crate::run::{
    build_row_selection, build_thread_summaries_from_spans, column_chunk_window,
    decode_footer_metadata, load_cols, load_routes, read_all_run_spans_uncached,
    read_row_groups_full_spans, ColsSidecar, RoutesSidecar, RunKind, RunRef, SingleRowGroupReader,
};
use crate::store::RunIo;

/// `(trace_id, span_id)` as raw `u128`s.
pub(crate) type SpanKey = (u128, u128);

/// Drop repeated `(trace_id, span_id)` copies inside one batch, keeping the winner (later
/// `arrival_time_ms`, then later `end_time_ms`, then later position). Returns `spans` untouched
/// (no reallocation) when every identity is distinct, which is the common case.
pub(crate) fn dedup_batch(spans: Vec<Span>) -> Vec<Span> {
    let mut best: HashMap<SpanKey, usize> = HashMap::with_capacity(spans.len());
    let mut repeated = false;
    for (i, s) in spans.iter().enumerate() {
        match best.entry((s.trace_id.0, s.span_id.0)) {
            Entry::Vacant(e) => {
                e.insert(i);
            }
            Entry::Occupied(mut e) => {
                repeated = true;
                let prev = &spans[*e.get()];
                if (s.arrival_time_ms, s.end_time_ms) >= (prev.arrival_time_ms, prev.end_time_ms) {
                    e.insert(i);
                }
            }
        }
    }
    if !repeated {
        return spans;
    }
    let mut keep = vec![false; spans.len()];
    for i in best.into_values() {
        keep[i] = true;
    }
    spans.into_iter().zip(keep).filter_map(|(s, k)| k.then_some(s)).collect()
}

/// Losing copies of repeated spans across the live runs of one manifest.
#[derive(Debug, Default)]
pub(crate) struct Superseded {
    /// run id -> row ordinals of losing copies in that run.
    masks: HashMap<String, RoaringBitmap>,
    /// run id -> identities with no visible copy in that run's row-ordinal-free sidecars (the
    /// `filter` sidecar): the winner sits in another run, or it is a legacy in-run repeat.
    losers: HashMap<String, HashSet<SpanKey>>,
    /// run id -> row ordinals of winners of legacy in-run repeats. Their keys are in `losers` (the
    /// sidecar cannot tell copies apart), so callers re-add these rows from Parquet.
    readd: HashMap<String, Vec<u32>>,
    total: u64,
}

impl Superseded {
    /// Number of stored rows hidden because a newer copy of the same span exists.
    pub(crate) fn total(&self) -> u64 {
        self.total
    }

    pub(crate) fn mask(&self, run: &RunRef) -> Option<&RoaringBitmap> {
        self.masks.get(&run.id)
    }

    /// Remove losing copies in `run` from `bm`.
    pub(crate) fn strip(&self, run: &RunRef, bm: &mut RoaringBitmap) {
        if let Some(m) = self.mask(run) {
            *bm -= m;
        }
    }

    pub(crate) fn loser_ids(&self, run: &RunRef) -> Option<&HashSet<SpanKey>> {
        self.losers.get(&run.id)
    }

    /// Winner row ordinals of legacy in-run repeats in `run` (see `readd`).
    pub(crate) fn readd_rows(&self, run: &RunRef) -> Option<&[u32]> {
        self.readd.get(&run.id).map(Vec::as_slice)
    }
}

type SupersededCell = Arc<tokio::sync::OnceCell<Arc<Superseded>>>;

/// Recently used live-run sets -> computed masks. Runs are immutable and the result depends only
/// on the ordered live-run list, so the key is that list itself (never a generation number that a
/// different store could share).
static CACHE: LazyLock<Mutex<VecDeque<(String, SupersededCell)>>> = LazyLock::new(Default::default);
const CACHE_SLOTS: usize = 32;

fn cell_for(m: &Manifest) -> SupersededCell {
    let key = m.live_runs.iter().map(|r| r.id.as_str()).collect::<Vec<_>>().join(",");
    let mut cache = CACHE.lock().unwrap_or_else(|p| p.into_inner());
    if let Some(pos) = cache.iter().position(|(k, _)| *k == key) {
        let entry = cache.remove(pos).expect("position is in bounds");
        let cell = entry.1.clone();
        cache.push_back(entry);
        return cell;
    }
    let cell = SupersededCell::default();
    cache.push_back((key, cell.clone()));
    while cache.len() > CACHE_SLOTS {
        cache.pop_front();
    }
    cell
}

/// Losing copies for `m.live_runs` (computed once per live-run set, then shared).
pub(crate) async fn superseded(io: &RunIo, m: &Manifest) -> Result<Arc<Superseded>> {
    // Runs built since span dedup hold no in-run repeats, so a single such run needs no work.
    if m.live_runs.len() < 2 && m.live_runs.iter().all(|r| r.deduped) {
        return Ok(Arc::default());
    }
    let cell = cell_for(m);
    cell.get_or_try_init(|| async { compute(io, &m.live_runs).await.map(Arc::new) })
        .await
        .cloned()
}

/// Commit-order rank of each run (higher = committed later), see the module docs.
fn run_ranks(runs: &[RunRef]) -> Vec<(u64, bool, usize, &str)> {
    let mut wal_pos = 0usize;
    runs.iter()
        .map(|r| {
            let is_wal = r.kind == RunKind::Wal;
            wal_pos += usize::from(is_wal);
            (r.commit_gen, is_wal, if is_wal { wal_pos } else { 0 }, r.id.as_str())
        })
        .collect()
}

async fn compute(io: &RunIo, runs: &[RunRef]) -> Result<Superseded> {
    // 1. Only runs whose [min_trace_id, max_trace_id] overlaps another run can share a trace;
    //    a legacy run may also repeat a span inside itself.
    let mut overlaps: Vec<bool> = runs.iter().map(|r| !r.deduped && r.row_count > 1).collect();
    for i in 0..runs.len() {
        for j in (i + 1)..runs.len() {
            let (a, b) = (&runs[i], &runs[j]);
            if a.row_count > 0
                && b.row_count > 0
                && a.min_trace_id <= b.max_trace_id
                && b.min_trace_id <= a.max_trace_id
            {
                overlaps[i] = true;
                overlaps[j] = true;
            }
        }
    }
    let idx: Vec<usize> = (0..runs.len()).filter(|&i| overlaps[i]).collect();
    let legacy: Vec<bool> = idx.iter().map(|&i| !runs[i].deduped).collect();
    if idx.len() < 2 && !legacy.contains(&true) {
        return Ok(Superseded::default());
    }
    let route_futs: Vec<_> = idx.iter().map(|&i| load_routes(io, &runs[i])).collect();
    let routes: Vec<Arc<RoutesSidecar>> = stream::iter(route_futs)
        .buffered(16)
        .try_collect()
        .await?;

    // 2. Traces present in 2+ runs, or in a legacy run: `(position in idx, position in
    //    routes.traces)` per run.
    let shared = shared_traces(&routes, &legacy);
    if shared.is_empty() {
        return Ok(Superseded::default());
    }
    let parts: BTreeSet<usize> = shared.iter().flatten().map(|&(p, _)| p).collect();
    let mut col_futs = Vec::with_capacity(parts.len());
    for p in parts {
        let run = &runs[idx[p]];
        col_futs.push(async move { Ok::<_, KuraError>((p, load_cols(io, run).await?)) });
    }
    let loaded: Vec<(usize, Option<Arc<ColsSidecar>>)> =
        stream::iter(col_futs).buffered(16).try_collect().await?;
    let cols: HashMap<usize, Option<Arc<ColsSidecar>>> = loaded.into_iter().collect();

    // 3. Candidate rows: same trace, colliding `span_hash` (or no hash column on a legacy run).
    let mut cands: BTreeMap<usize, Vec<(u32, TraceId)>> = BTreeMap::new();
    for members in &shared {
        let (p0, t0) = members[0];
        let tid = routes[p0].traces[t0].0;
        let mut rows: Vec<(u64, usize, u32)> = Vec::new();
        let mut unknown_hash = false;
        for &(p, t) in members {
            let hashes = cols[&p].as_deref().filter(|c| c.has_tree_cols).map(|c| &c.span_hash);
            for &(lo, hi) in &routes[p].traces[t].1 {
                for ord in lo..hi {
                    let h = hashes.and_then(|h| h.get(ord as usize)).copied().unwrap_or(0);
                    unknown_hash |= h == 0;
                    rows.push((h, p, ord));
                }
            }
        }
        if !unknown_hash {
            rows.sort_unstable();
            rows = rows
                .chunk_by(|a, b| a.0 == b.0)
                .filter(|g| g.len() >= 2)
                .flatten()
                .copied()
                .collect();
        }
        for (_, p, ord) in rows {
            cands.entry(p).or_default().push((ord, tid));
        }
    }

    // 4. Exact verification from Parquet, then pick one winner per identity.
    let mut groups: HashMap<SpanKey, Vec<(i64, i64, usize, u32)>> = HashMap::new();
    for (p, mut list) in cands {
        list.sort_unstable_by_key(|e| e.0);
        list.dedup_by_key(|e| e.0);
        let ords: Vec<u32> = list.iter().map(|e| e.0).collect();
        let keys = read_row_keys(io, &runs[idx[p]], &routes[p], &ords).await?;
        for ((ord, tid), (sid, end, arrival)) in list.into_iter().zip(keys) {
            groups.entry((tid.0, sid)).or_default().push((arrival, end, p, ord));
        }
    }
    let ranks = run_ranks(runs);
    let mut out = Superseded::default();
    for (key, copies) in groups {
        if copies.len() < 2 {
            continue;
        }
        let order = |c: &(i64, i64, usize, u32)| (c.0, c.1, ranks[idx[c.2]], c.3);
        let winner = *copies.iter().max_by(|a, b| order(a).cmp(&order(b))).expect("non-empty");
        let mut winner_run_repeats = false;
        for c in copies {
            if (c.2, c.3) == (winner.2, winner.3) {
                continue;
            }
            let run_id = &runs[idx[c.2]].id;
            out.masks.entry(run_id.clone()).or_default().insert(c.3);
            out.losers.entry(run_id.clone()).or_default().insert(key);
            winner_run_repeats |= c.2 == winner.2;
            out.total += 1;
        }
        if winner_run_repeats {
            out.readd.entry(runs[idx[winner.2]].id.clone()).or_default().push(winner.3);
        }
    }
    for rows in out.readd.values_mut() {
        rows.sort_unstable();
    }
    Ok(out)
}

fn shared_traces(routes: &[Arc<RoutesSidecar>], legacy: &[bool]) -> Vec<Vec<(usize, usize)>> {
    let total: usize = routes.iter().map(|r| r.traces.len()).sum();
    let mut all: Vec<(TraceId, u32, u32)> = Vec::with_capacity(total);
    for (p, r) in routes.iter().enumerate() {
        for (t, (tid, _)) in r.traces.iter().enumerate() {
            all.push((*tid, p as u32, t as u32));
        }
    }
    all.sort_unstable_by_key(|e| e.0);
    all.chunk_by(|a, b| a.0 == b.0)
        .filter(|g| g.len() >= 2 || legacy[g[0].1 as usize])
        .map(|g| g.iter().map(|&(_, p, t)| (p as usize, t as usize)).collect())
        .collect()
}

/// Exact `(span_id, end_time_ms, arrival_time_ms)` for sorted, distinct `ords` of `run`, fetching
/// only the byte window of columns 1..=14 (never the wide text columns) per row group.
async fn read_row_keys(
    io: &RunIo,
    run: &RunRef,
    routes: &RoutesSidecar,
    ords: &[u32],
) -> Result<Vec<(u128, i64, i64)>> {
    const KEY_COLS: [usize; 3] = [1, 13, 14];
    let md = decode_footer_metadata(&routes.parquet_footer_bytes)?;
    let footer_bytes = Bytes::copy_from_slice(&routes.parquet_footer_bytes);
    let mut out = Vec::with_capacity(ords.len());
    for rg in &routes.row_groups {
        let lo = ords.partition_point(|&o| o < rg.row_start);
        let hi = ords.partition_point(|&o| o < rg.row_end);
        if lo >= hi {
            continue;
        }
        let intervals: Vec<(u32, u32)> = ords[lo..hi].iter().map(|&o| (o, o + 1)).collect();
        let (win_start, win_len) = column_chunk_window(&md, rg, &KEY_COLS)?;
        let reader = SingleRowGroupReader {
            parquet_len: routes.parquet_len,
            rg_offset: win_start,
            rg_bytes: io
                .get_range_cached(&run.object_key, run.parquet.offset + win_start, win_len)
                .await?,
            footer_offset: routes.parquet_footer_offset,
            footer_bytes: footer_bytes.clone(),
        };
        let rg = rg.clone();
        let keys = tokio::task::spawn_blocking(move || {
            let builder = ParquetRecordBatchReaderBuilder::try_new(reader)
                .map_err(|e| KuraError::CorruptData(format!("dedup key reader: {e}")))?;
            let mask = ProjectionMask::roots(builder.parquet_schema(), KEY_COLS);
            let mut builder = builder.with_projection(mask).with_row_groups(vec![rg.rg_index]);
            if let Some(sel) = build_row_selection(&rg, &intervals) {
                builder = builder.with_row_selection(sel);
            }
            let reader = builder
                .build()
                .map_err(|e| KuraError::CorruptData(format!("dedup key reader: {e}")))?;
            let mut keys = Vec::new();
            for batch in reader {
                let batch = batch.map_err(|e| KuraError::CorruptData(format!("dedup keys: {e}")))?;
                let col = |i: usize| batch.column(i).as_any();
                let (Some(sid), Some(end), Some(arr)) = (
                    col(0).downcast_ref::<StringArray>(),
                    col(1).downcast_ref::<Int64Array>(),
                    col(2).downcast_ref::<Int64Array>(),
                ) else {
                    return Err(KuraError::CorruptData("dedup key column types".into()));
                };
                for i in 0..batch.num_rows() {
                    keys.push((SpanId::parse(sid.value(i))?.0, end.value(i), arr.value(i)));
                }
            }
            Ok::<_, KuraError>(keys)
        })
        .await
        .map_err(|e| KuraError::Internal(format!("dedup key join: {e}")))??;
        out.extend(keys);
    }
    if out.len() != ords.len() {
        return Err(KuraError::CorruptData(format!(
            "run {} dedup key read returned {} rows for {} ordinals",
            run.id,
            out.len(),
            ords.len()
        )));
    }
    Ok(out)
}

/// `intervals` minus the rows in `mask` (sorted, disjoint output). Copies `intervals` unchanged
/// when there is no mask.
pub(crate) fn live_intervals(intervals: &[(u32, u32)], mask: Option<&RoaringBitmap>) -> Vec<(u32, u32)> {
    let Some(mask) = mask else {
        return intervals.to_vec();
    };
    let mut out = Vec::with_capacity(intervals.len());
    for &(lo, hi) in intervals {
        let mut start = lo;
        for ord in lo..hi {
            if mask.contains(ord) {
                if ord > start {
                    out.push((start, ord));
                }
                start = ord + 1;
            }
        }
        if hi > start {
            out.push((start, hi));
        }
    }
    out
}

/// A run's FTS substring match `(rows, per-agent counts)` without losing copies in `mask`.
pub(crate) fn strip_fts_match(
    fts: &FtsIndex,
    (rows, counts): (RoaringBitmap, Vec<AgentCount>),
    mask: Option<&RoaringBitmap>,
) -> Result<(RoaringBitmap, Vec<AgentCount>)> {
    let Some(mask) = mask else {
        return Ok((rows, counts));
    };
    let rows = rows - mask;
    let counts = fts.counts_by_agent_for_bitmap(&rows)?;
    Ok((rows, counts))
}

/// Optional FTS candidate intervals narrowed to live rows; `None` (scan everything) becomes the
/// whole run minus `mask` when the run has losing copies.
pub(crate) fn live_candidates(
    candidates: Option<Vec<(u32, u32)>>,
    mask: Option<&RoaringBitmap>,
    row_count: u32,
) -> Option<Vec<(u32, u32)>> {
    if mask.is_none() {
        return candidates;
    }
    Some(live_intervals(candidates.as_deref().unwrap_or(&[(0, row_count)]), mask))
}

/// Every span of `run` in row order, minus losing copies (used by compaction).
pub(crate) async fn read_live_run_spans(io: &RunIo, run: &RunRef, dd: &Superseded) -> Result<Vec<Span>> {
    let spans = read_all_run_spans_uncached(io, run).await?;
    let Some(mask) = dd.mask(run) else {
        return Ok(spans);
    };
    Ok(spans.into_iter().zip(0u32..).filter(|(_, ord)| !mask.contains(*ord)).map(|(s, _)| s).collect())
}

/// True when `[lo, hi)` is non-empty and holds at least one row not in `mask`.
pub(crate) fn has_live_rows(mask: Option<&RoaringBitmap>, lo: u32, hi: u32) -> bool {
    hi > lo && mask.is_none_or(|m| m.range_cardinality(lo..hi) < u64::from(hi - lo))
}

/// One run's thread summaries with every thread that holds a losing copy recomputed from its
/// live rows (reads Parquet only for those threads).
pub(crate) async fn live_thread_summaries(
    io: &RunIo,
    run: &RunRef,
    routes: &RoutesSidecar,
    summaries: Vec<ThreadSummary>,
    mask: &RoaringBitmap,
) -> Result<Vec<ThreadSummary>> {
    let affected: Vec<&(String, u32, u32)> = routes
        .threads
        .iter()
        .filter(|(_, lo, hi)| mask.range_cardinality(*lo..*hi) > 0)
        .collect();
    if affected.is_empty() {
        return Ok(summaries);
    }
    let names: HashSet<&str> = affected.iter().map(|t| t.0.as_str()).collect();
    let ranges: Vec<(u32, u32)> = affected.iter().map(|t| (t.1, t.2)).collect();
    let ivs = live_intervals(&ranges, Some(mask));
    let rgs = select_overlapping_row_groups(&routes.row_groups, &ivs);
    let spans = read_row_groups_full_spans(io, run, routes, &rgs, &ivs).await?;
    let mut out: Vec<ThreadSummary> =
        summaries.into_iter().filter(|s| !names.contains(s.thread_id.as_str())).collect();
    out.extend(build_thread_summaries_from_spans(&spans));
    Ok(out)
}

/// Rows of `run` at `rows` (winners of legacy in-run repeats, see [`Superseded::readd_rows`])
/// that match `filter`, read from Parquet because the `filter` sidecar cannot tell the copies of
/// one span apart.
pub(crate) async fn readd_filter_rows(
    io: &RunIo,
    run: &RunRef,
    rows: &[u32],
    filter: &MetadataFilter,
) -> Result<Vec<MetadataRow>> {
    let routes = load_routes(io, run).await?;
    let ivs: Vec<(u32, u32)> = rows.iter().map(|&o| (o, o + 1)).collect();
    let rgs = select_overlapping_row_groups(&routes.row_groups, &ivs);
    let spans = read_row_groups_full_spans(io, run, &routes, &rgs, &ivs).await?;
    Ok(spans
        .into_iter()
        .filter(|s| {
            s.agent == filter.agent
                && s.status == filter.status
                && (filter.window_start_ms..=filter.window_end_ms).contains(&s.start_time_ms)
        })
        .map(|s| MetadataRow {
            trace_id: s.trace_id.to_ulid_string(),
            span_id: s.span_id.to_ulid_string(),
            start_time_ms: s.start_time_ms,
            name: s.name,
            status: s.status,
            agent: s.agent,
        })
        .collect())
}

/// True when two items share a `(trace_id, span_id)` identity.
pub(crate) fn has_repeats(keys: impl Iterator<Item = SpanKey>) -> bool {
    let mut seen = HashSet::new();
    keys.into_iter().any(|k| !seen.insert(k))
}

/// `SELECT` body of the generated DuckDB spans view. When `repeats` is set (the snapshot holds
/// superseded copies, or a legacy run that may repeat a span inside itself), keeps one row per
/// `(trace_id, span_id)` with the engine's winner order: `uris` must be listed oldest-committed
/// first so `list_position` reproduces the cross-run tie-break, and `file_row_number` (the row
/// ordinal inside one run) the in-run tie-break.
///
/// `exclude` drops columns and `extra` appends select expressions, with `union_by_name` set to
/// `union` (promoted attribute columns, see `promoted_view.rs`; all empty/false = plain view).
pub(crate) fn duckdb_spans_select_with(uris: &[String], repeats: bool, union: bool, exclude: &[String], extra: &[String]) -> String {
    let list = uris.join(",\n");
    let mut excl: Vec<&str> = if repeats { vec!["filename", "file_row_number"] } else { Vec::new() };
    excl.extend(exclude.iter().map(String::as_str));
    let mut cols = if excl.is_empty() { "*".to_string() } else { format!("* EXCLUDE ({})", excl.join(", ")) };
    for e in extra {
        cols.push_str(", ");
        cols.push_str(e);
    }
    if !repeats {
        return format!("SELECT {cols} FROM read_parquet([\n{list}\n], union_by_name = {union});");
    }
    format!(
        "SELECT {cols} FROM read_parquet([\n{list}\n], \
         union_by_name = {union}, filename = true, file_row_number = true)\n\
         QUALIFY row_number() OVER (\n  PARTITION BY trace_id, span_id\n  \
         ORDER BY arrival_time_ms DESC, end_time_ms DESC, list_position([\n{list}\n], filename) DESC, \
         file_row_number DESC\n) = 1;"
    )
}

/// Live runs ordered oldest-committed first (the inverse of the winner tie-break).
pub(crate) fn runs_by_commit_order(runs: &[RunRef]) -> Vec<&RunRef> {
    let ranks = run_ranks(runs);
    let mut order: Vec<usize> = (0..runs.len()).collect();
    order.sort_by(|&a, &b| ranks[a].cmp(&ranks[b]));
    order.into_iter().map(|i| &runs[i]).collect()
}

/// Hash every client-supplied span field EXCEPT server-assigned `arrival_time_ms` and `feed_ms` so identical
/// OTLP retries separated in time produce the exact same `auto:{digest}` idempotency key.
pub(crate) fn batch_digest_hex(spans: &[Span]) -> Result<String> {
    #[derive(Serialize)]
    struct CanonicalSpanView<'a> {
        trace_id: TraceId,
        span_id: SpanId,
        parent_span_id: Option<SpanId>,
        thread_id: &'a ThreadId,
        turn_index: i32,
        agent: &'a str,
        name: &'a str,
        span_type: &'a str,
        status: &'a str,
        model: Option<&'a str>,
        provider: Option<&'a str>,
        tool_name: Option<&'a str>,
        start_time_ms: i64,
        end_time_ms: i64,
        input_tokens: i32,
        output_tokens: i32,
        cost_usd: f64,
        prompt: Option<&'a str>,
        completion: Option<&'a str>,
        tool_io_text: Option<&'a str>,
        attributes_json: &'a str,
    }

    let mut hasher = blake3::Hasher::new();
    let count = spans.len() as u64;
    hasher.update(&count.to_le_bytes());
    for s in spans {
        // Explicit exhaustive destructuring so adding any new field to `Span` forces review here.
        let Span {
            trace_id,
            span_id,
            parent_span_id,
            thread_id,
            turn_index,
            agent,
            name,
            span_type,
            status,
            model,
            provider,
            tool_name,
            start_time_ms,
            end_time_ms,
            arrival_time_ms: _,
            input_tokens,
            output_tokens,
            cost_usd,
            prompt,
            completion,
            tool_io_text,
            attributes_json,
            feed_ms: _,
        } = s;
        let view = CanonicalSpanView {
            trace_id: *trace_id,
            span_id: *span_id,
            parent_span_id: *parent_span_id,
            thread_id,
            turn_index: *turn_index,
            agent,
            name,
            span_type,
            status,
            model: model.as_deref(),
            provider: provider.as_deref(),
            tool_name: tool_name.as_deref(),
            start_time_ms: *start_time_ms,
            end_time_ms: *end_time_ms,
            input_tokens: *input_tokens,
            output_tokens: *output_tokens,
            cost_usd: *cost_usd,
            prompt: prompt.as_deref(),
            completion: completion.as_deref(),
            tool_io_text: tool_io_text.as_deref(),
            attributes_json,
        };
        bincode::serialize_into(&mut hasher, &view)
            .map_err(|e| KuraError::Internal(format!("batch digest encode: {e}")))?;
    }
    Ok(hasher.finalize().to_hex().to_string())
}
