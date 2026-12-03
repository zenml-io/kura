//! Resumable change feed (`GET /v1/changes`, MCP `kura_changes`).
//!
//! A position is `(feed_ms, trace_id, span_id)`, where `feed_ms` is the server-assigned stamp
//! described in `feed.rs` (never the client-supplied `arrival_time_ms`). Rows are returned in
//! position order up to the feed horizon (`CURRENT.feed_safe_ms`), below which nothing can still
//! commit, so a reader that resumes from `next_position` never skips a row that commits later.
//!
//! Every row a query sees is visible here too and nothing else: superseded copies of repeated
//! spans (`dedup.rs`) are skipped, and so are rows of runs a GDPR delete has revoked. A repeated
//! span whose newer copy wins appears again at the newer copy's position, so a consumer sees the
//! update. `settled_for_ms` holds back traces whose newest live row was stamped less than that
//! long ago; the stamp is the server's ingest time, so a backfill of old spans waits too.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use arrow::array::{Array, Int64Array, StringArray};
use bytes::Bytes;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ProjectionMask;
use roaring::RoaringBitmap;
use serde::{Deserialize, Serialize};

use crate::catalog::Manifest;
use crate::dedup::superseded;
use crate::engine::Kura;
use crate::feed::{feed_horizon, legacy_feed_ms, run_feed_max};
use crate::model::{KuraError, Result, Span, SpanDetailWireOut, SpanId, TraceId};
use crate::paged_search::ExactQuery;
use crate::run::{load_cols, load_routes, read_row_groups_full_spans, RoutesSidecar, RowGroupRange, RunRef, SingleRowGroupReader};
use crate::search::parse_query;
use crate::store::RunIo;

/// Parquet columns read to find feed rows: `trace_id`, `span_id`, `arrival_time_ms` (the last
/// only matters for runs written before stamps existed).
const FEED_COLS: [usize; 3] = [0, 1, 14];
const DEFAULT_FEED_LIMIT: usize = 100;
const MAX_FEED_LIMIT: usize = 1_000;
const POSITION_PREFIX: &str = "p1";
/// Attempts before a page that keeps racing GDPR deletes gives up.
const REVOKE_RETRIES: usize = 3;

/// `(feed_ms, trace_id, span_id)`: strictly ordered position of one committed row.
pub(crate) type FeedPos = (i64, u128, u128);
const START: FeedPos = (i64::MIN, 0, 0);

pub(crate) fn encode_position(p: FeedPos) -> String {
    format!("{POSITION_PREFIX}.{}.{}.{}", p.0, TraceId(p.1).to_ulid_string(), SpanId(p.2).to_ulid_string())
}

pub(crate) fn decode_position(s: Option<&str>) -> Result<FeedPos> {
    let Some(s) = s.filter(|s| !s.is_empty()) else { return Ok(START) };
    let bad = || KuraError::InvalidInput(format!("malformed change-feed position '{s}'"));
    let parts: Vec<&str> = s.split('.').collect();
    let [POSITION_PREFIX, ms, t, sp] = parts.as_slice() else { return Err(bad()) };
    let ms: i64 = ms.parse().map_err(|_| bad())?;
    let t = ulid::Ulid::from_string(t).map_err(|_| bad())?.0;
    let sp = ulid::Ulid::from_string(sp).map_err(|_| bad())?.0;
    Ok((ms, t, sp))
}

/// `GET /v1/changes` query parameters.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChangesRequest {
    /// Position returned by an earlier call (`next_position`); omit to start from the beginning.
    #[serde(default)]
    pub after: Option<String>,
    /// Optional search expression (same grammar as `POST /v1/search`).
    #[serde(default)]
    pub q: Option<String>,
    #[serde(default)]
    pub limit: Option<usize>,
    /// Only return spans of traces whose newest span was ingested at least this long ago.
    #[serde(default)]
    pub settled_for_ms: Option<i64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ChangeRow {
    pub position: String,
    #[serde(flatten)]
    pub span: SpanDetailWireOut,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ChangesResponse {
    pub changes: Vec<ChangeRow>,
    /// Pass back as `after`. Equals `after` when nothing new was returned.
    pub next_position: String,
    /// More committed rows are already available after `next_position`.
    pub has_more: bool,
    /// Rows stamped up to this `feed_ms` are complete; newer rows are returned once it moves.
    pub horizon_ms: i64,
    /// Traces still receiving spans (`settled_for_ms`) that stopped this page early.
    pub held_back_traces: usize,
}

/// Feed position of every row of `run`, in ordinal order.
pub(crate) async fn read_feed_keys(io: &RunIo, run: &RunRef, routes: &RoutesSidecar) -> Result<Vec<FeedPos>> {
    let stamps = match load_cols(io, run).await? {
        Some(c) => c.feed_ms.clone(),
        None => Vec::new(),
    };
    let mut out = Vec::with_capacity(run.row_count as usize);
    let footer = Bytes::copy_from_slice(&routes.parquet_footer_bytes);
    for rg in &routes.row_groups {
        let abs = run.parquet.offset.checked_add(rg.byte_offset).ok_or_else(|| KuraError::CorruptData("feed rg offset".into()))?;
        let rg_bytes = io.get_range_cached(&run.object_key, abs, rg.byte_len).await?;
        let reader = SingleRowGroupReader {
            parquet_len: routes.parquet_len,
            rg_offset: rg.byte_offset,
            rg_bytes,
            footer_offset: routes.parquet_footer_offset,
            footer_bytes: footer.clone(),
        };
        let rg_index = rg.rg_index;
        let rows = tokio::task::spawn_blocking(move || decode_feed_rows(reader, rg_index))
            .await
            .map_err(|e| KuraError::Internal(format!("feed decode join: {e}")))??;
        out.extend(rows);
    }
    if out.len() != run.row_count as usize || (!stamps.is_empty() && stamps.len() != out.len()) {
        return Err(KuraError::CorruptData(format!("feed read {} rows from run {} with {}", out.len(), run.id, run.row_count)));
    }
    for (i, p) in out.iter_mut().enumerate() {
        p.0 = stamps.get(i).copied().unwrap_or_else(|| legacy_feed_ms(p.0, run));
    }
    Ok(out)
}

/// `(arrival_time_ms, trace_id, span_id)` per row; the caller replaces arrival with the stamp.
fn decode_feed_rows(reader: SingleRowGroupReader, rg_index: usize) -> Result<Vec<FeedPos>> {
    let corrupt = |e: &dyn std::fmt::Display| KuraError::CorruptData(format!("feed parquet rg {rg_index}: {e}"));
    let builder = ParquetRecordBatchReaderBuilder::try_new(reader).map_err(|e| corrupt(&e))?;
    if rg_index >= builder.metadata().num_row_groups() {
        return Err(corrupt(&"row group index out of range"));
    }
    let mask = ProjectionMask::roots(builder.parquet_schema(), FEED_COLS);
    let batches = builder.with_projection(mask).with_row_groups(vec![rg_index]).with_batch_size(4096).build().map_err(|e| corrupt(&e))?;
    let mut out = Vec::new();
    for b in batches {
        let b = b.map_err(|e| corrupt(&e))?;
        let col = |i: usize| b.column(i).as_any();
        let (Some(t), Some(s), Some(a)) = (
            col(0).downcast_ref::<StringArray>(),
            col(1).downcast_ref::<StringArray>(),
            col(2).downcast_ref::<Int64Array>(),
        ) else {
            return Err(corrupt(&"unexpected feed column types"));
        };
        for i in 0..b.num_rows() {
            if t.is_null(i) || s.is_null(i) || a.is_null(i) {
                return Err(corrupt(&"null feed key"));
            }
            out.push((a.value(i), TraceId::parse(t.value(i))?.0, SpanId::parse(s.value(i))?.0));
        }
    }
    Ok(out)
}

/// Full spans for the sorted ordinals `ords` of one run, in the same order.
async fn read_rows_full(io: &RunIo, run: &RunRef, routes: &RoutesSidecar, ords: &[u32]) -> Result<Vec<Span>> {
    let mut intervals: Vec<(u32, u32)> = Vec::new();
    for &o in ords {
        match intervals.last_mut() {
            Some(last) if last.1 == o => last.1 = o + 1,
            _ => intervals.push((o, o + 1)),
        }
    }
    let rgs: Vec<&RowGroupRange> = routes
        .row_groups
        .iter()
        .filter(|rg| intervals.iter().any(|&(lo, hi)| lo < rg.row_end && hi > rg.row_start))
        .collect();
    let spans = read_row_groups_full_spans(io, run, routes, &rgs, &intervals).await?;
    if spans.len() != ords.len() {
        return Err(KuraError::CorruptData(format!("feed fetched {} of {} rows from run {}", spans.len(), ords.len(), run.id)));
    }
    Ok(spans)
}

/// One evaluated feed page plus the runs it read rows from.
pub(crate) struct FeedPage {
    pub resp: ChangesResponse,
    pub runs_read: Vec<String>,
}

/// Evaluate one feed page against a pinned snapshot; relative times in `q` use `now_ms`.
pub(crate) async fn execute_changes(io: &RunIo, manifest: &Manifest, req: &ChangesRequest, now_ms: i64) -> Result<FeedPage> {
    let after = decode_position(req.after.as_deref())?;
    let limit = req.limit.unwrap_or(DEFAULT_FEED_LIMIT).clamp(1, MAX_FEED_LIMIT);
    if req.settled_for_ms.is_some_and(|d| d < 0) {
        return Err(KuraError::InvalidInput("settled_for_ms must be >= 0".into()));
    }
    let horizon = feed_horizon(manifest);
    let q = req.q.as_deref().map(str::trim).filter(|q| !q.is_empty());
    let exact = match q {
        Some(q) => Some(ExactQuery::new(io, manifest, parse_query(q, now_ms)?, false).await?),
        None => None,
    };
    let dd = superseded(io, manifest).await?;

    // A run can hold rows after `after` only if its newest stamp is not older than `after`.
    let runs: Vec<&RunRef> = manifest.live_runs.iter().filter(|r| run_feed_max(r).is_none_or(|m| m >= after.0)).collect();
    let mut newest: HashMap<u128, i64> = HashMap::new();
    let mut cands: Vec<(FeedPos, usize, u32)> = Vec::new();
    let mut routes_by_run: Vec<Arc<RoutesSidecar>> = Vec::with_capacity(runs.len());
    let mut verified = 0u64;
    for (ri, run) in runs.iter().enumerate() {
        let routes = load_routes(io, run).await?;
        let keys = read_feed_keys(io, run, &routes).await?;
        let matched: Option<RoaringBitmap> = match exact {
            Some(ref eq) => Some(eq.eval_run(io, run, None, &mut verified).await?.matched),
            None => None,
        };
        let mask = dd.mask(run);
        for (ord, &p) in keys.iter().enumerate() {
            let ord = ord as u32;
            if mask.is_some_and(|m| m.contains(ord)) {
                continue;
            }
            let e = newest.entry(p.1).or_insert(p.0);
            *e = (*e).max(p.0);
            if p > after && p.0 <= horizon && matched.as_ref().is_none_or(|m| m.contains(ord)) {
                cands.push((p, ri, ord));
            }
        }
        routes_by_run.push(routes);
    }
    cands.sort_unstable();

    // Stop at the first span of a trace that is still receiving spans, so `next_position`
    // never moves past it.
    let mut end = cands.len();
    let mut held_back = 0usize;
    if let Some(d) = req.settled_for_ms {
        let cutoff = now_ms.saturating_sub(d).min(horizon);
        if let Some(i) = cands.iter().position(|(p, _, _)| newest.get(&p.1).is_some_and(|&n| n > cutoff)) {
            end = i;
            let blocked: HashSet<u128> = cands[i..].iter().map(|(p, _, _)| p.1).filter(|t| newest[t] > cutoff).collect();
            held_back = blocked.len();
        }
    }
    let mut take = end.min(limit);
    while take > 0 && take < end && cands[take].0 == cands[take - 1].0 {
        take += 1;
    }
    let has_more = take < end;
    let page = &cands[..take];

    let mut by_run: BTreeMap<usize, Vec<u32>> = BTreeMap::new();
    for &(_, ri, ord) in page {
        by_run.entry(ri).or_default().push(ord);
    }
    let runs_read = by_run.keys().map(|&ri| runs[ri].id.clone()).collect();
    let mut spans: HashMap<(usize, u32), Span> = HashMap::with_capacity(page.len());
    for (ri, mut ords) in by_run {
        ords.sort_unstable();
        let rows = read_rows_full(io, runs[ri], &routes_by_run[ri], &ords).await?;
        spans.extend(ords.into_iter().map(|o| (ri, o)).zip(rows));
    }
    let mut changes = Vec::with_capacity(page.len());
    for &(p, ri, ord) in page {
        let span = spans.remove(&(ri, ord)).ok_or_else(|| KuraError::Internal("feed lost a row".into()))?;
        changes.push(ChangeRow { position: encode_position(p), span: SpanDetailWireOut::from(span) });
    }
    let next = page.last().map_or(after, |c| c.0);
    let resp = ChangesResponse { changes, next_position: encode_position(next), has_more, horizon_ms: horizon, held_back_traces: held_back };
    Ok(FeedPage { resp, runs_read })
}

impl Kura {
    /// Resumable change feed: committed spans after `after`, in position order.
    ///
    /// Like `GET /v1/tail`, a page that read rows from a run a GDPR delete revoked meanwhile is
    /// thrown away and evaluated again on the newer snapshot, so deleted rows never escape.
    pub async fn changes(&self, req: &ChangesRequest) -> Result<ChangesResponse> {
        self.run_guarded_query(async {
            for _ in 0..REVOKE_RETRIES {
                let snap = self.catalog.pin();
                let res = execute_changes(&self.io, &snap, req, self.catalog.now_ms()).await;
                let latest = self.catalog.pin();
                let revoked = |id: &str| latest.revoked_run_ids.iter().any(|r| r == id);
                match res {
                    Ok(p) if !p.runs_read.iter().any(|id| revoked(id)) => return Ok(p.resp),
                    Err(e) if !snap.live_runs.iter().any(|r| revoked(&r.id)) => return Err(e),
                    _ => continue,
                }
            }
            Err(KuraError::StorageUnavailable("change feed page raced repeated GDPR deletes; retry".into()))
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn positions_round_trip_and_reject_garbage() {
        let p = (-12, 7u128 << 80, 99);
        assert_eq!(decode_position(Some(&encode_position(p))).unwrap(), p);
        assert_eq!(decode_position(None).unwrap(), START);
        assert_eq!(decode_position(Some("")).unwrap(), START);
        for bad in ["p1", "p2.1.A.B", "p1.x.00000000000000000000000000.00000000000000000000000000", "p1.1.2.3.4"] {
            assert!(decode_position(Some(bad)).is_err(), "{bad}");
        }
    }
}
