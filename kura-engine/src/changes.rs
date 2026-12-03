//! Resumable change feed (`GET /v1/changes`, MCP `kura_changes`).
//!
//! # Position
//!
//! A feed position is `(arrival_time_ms, trace_id, span_id)`. `arrival_time_ms` is Parquet
//! column 15 and is copied unchanged by compaction, GDPR rewrites and content retention, so a
//! position never depends on which file a row lives in.
//!
//! Arrival times only work as positions if they never go backwards, so the writer stamps them
//! at ingest ([`FeedStamper::stamp`]): every row of a batch gets
//! `max(min(client_arrival, now), floor + 1)`, where `floor` is the largest stamp issued so far,
//! also read back from `CURRENT` (`feed_safe_ms` and every live run's `max_arrival_ms`). After a
//! failover to a writer whose clock is 10 s behind, the new writer starts above the old
//! writer's stamps instead of 10 s below them. Capping at `now` stops a client clock in the
//! future from dragging every later stamp (and retention) forward.
//!
//! # Horizon
//!
//! Concurrent batches can commit in a different order than they were stamped: batch A gets
//! stamp 100, batch B gets 101, B commits first. A reader that had already moved past 101
//! would miss A. So each WAL publish also records `CURRENT.feed_safe_ms`: one less than the
//! smallest stamp still in flight on this writer (or the newest stamp when nothing is in
//! flight). Every row with a stamp at or below it that will ever commit has committed. The feed
//! returns rows up to that horizon only; later rows wait for the next publish. A batch whose
//! publish outcome is uncertain (lost response) keeps holding the horizon down until a later
//! publish on this writer succeeds, because only then can its delayed PUT no longer land.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

use arrow::array::{Array, Int64Array, StringArray};
use bytes::Bytes;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ProjectionMask;
use roaring::RoaringBitmap;
use serde::{Deserialize, Serialize};

use crate::catalog::{Catalog, Manifest, WalPublishError, WalPublishResult};
use crate::engine::Kura;
use crate::model::{KuraError, Result, Span, SpanDetailWireOut, SpanId, TraceId};
use crate::paged_search::{wall_now_ms, ExactQuery};
use crate::run::{load_routes, read_row_groups_full_spans, RoutesSidecar, RowGroupRange, RunRef, SingleRowGroupReader};
use crate::search::parse_query;
use crate::store::RunIo;

/// Parquet columns read to find feed rows: `trace_id`, `span_id`, `arrival_time_ms`.
const FEED_COLS: [usize; 3] = [0, 1, 14];
const DEFAULT_FEED_LIMIT: usize = 100;
const MAX_FEED_LIMIT: usize = 1_000;
const POSITION_PREFIX: &str = "p1";
/// Client arrivals beyond this are treated as `now` (keeps `floor + 1` far from overflow).
const MAX_ARRIVAL_MS: i64 = 253_402_300_799_999;

/// `(arrival_time_ms, trace_id, span_id)`: strictly ordered position of one committed row.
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

/// Feed horizon of a snapshot: rows with stamps above it may still be joined by older stamps.
pub(crate) fn feed_horizon(m: &Manifest) -> i64 {
    m.feed_safe_ms.unwrap_or_else(|| m.live_runs.iter().map(|r| r.max_arrival_ms).max().unwrap_or(i64::MIN))
}

/// Lowest value the next stamp must exceed, from what `CURRENT` already holds.
fn stamp_floor(m: &Manifest) -> i64 {
    let runs = m.live_runs.iter().map(|r| r.max_arrival_ms).max().unwrap_or(i64::MIN);
    runs.max(m.feed_safe_ms.unwrap_or(i64::MIN))
}

struct InFlight {
    min_stamp: i64,
    /// `Some(epoch)` once its publish outcome turned out uncertain.
    uncertain_at: Option<u64>,
}

#[derive(Default)]
struct StampState {
    last: Option<i64>,
    next_id: u64,
    epoch: u64,
    in_flight: BTreeMap<u64, InFlight>,
}

/// Writer-local arrival stamping and in-flight tracking (see module docs).
#[derive(Default)]
pub(crate) struct FeedStamper {
    state: Mutex<StampState>,
}

/// One stamped batch on its way to `CURRENT`. Dropping it without [`FeedTicket::settle`]
/// counts as "never published".
pub(crate) struct FeedTicket {
    stamper: Arc<FeedStamper>,
    id: u64,
    call_epoch: u64,
    finished: bool,
}

impl FeedStamper {
    /// Stamp every span's `arrival_time_ms` strictly above all earlier stamps.
    pub(crate) fn stamp(self: &Arc<Self>, catalog: &Catalog, spans: &mut [Span]) -> FeedTicket {
        let floor = stamp_floor(&catalog.pin());
        let now = catalog.now_ms().min(MAX_ARRIVAL_MS);
        let mut st = self.state.lock().unwrap();
        let batch_floor = st.last.unwrap_or(i64::MIN).max(floor).saturating_add(1);
        let (mut lo, mut hi) = (i64::MAX, i64::MIN);
        for s in spans.iter_mut() {
            s.arrival_time_ms = s.arrival_time_ms.min(now).max(batch_floor);
            lo = lo.min(s.arrival_time_ms);
            hi = hi.max(s.arrival_time_ms);
        }
        st.last = Some(st.last.unwrap_or(i64::MIN).max(hi));
        let id = st.next_id;
        st.next_id += 1;
        st.in_flight.insert(id, InFlight { min_stamp: lo, uncertain_at: None });
        FeedTicket { stamper: self.clone(), id, call_epoch: st.epoch, finished: false }
    }
}

impl FeedTicket {
    /// Horizon this batch may publish: below every other batch still in flight. Called by
    /// `Catalog::publish_wal` while it holds its gate, right before each CAS attempt.
    pub(crate) fn safe_point(&mut self) -> i64 {
        let st = self.stamper.state.lock().unwrap();
        self.call_epoch = st.epoch;
        let others = st.in_flight.iter().filter(|(id, _)| **id != self.id).map(|(_, f)| f.min_stamp).min();
        match others {
            Some(m) => m.saturating_sub(1),
            None => st.last.unwrap_or(i64::MIN),
        }
    }

    /// Record the publish outcome. Called by `Catalog::publish_wal` before it releases its gate.
    pub(crate) fn settle(&mut self, res: &std::result::Result<WalPublishResult, WalPublishError>) {
        self.finished = true;
        let mut st = self.stamper.state.lock().unwrap();
        match res {
            Err(WalPublishError::Uncertain(_)) => {
                let epoch = st.epoch;
                st.epoch += 1;
                if let Some(f) = st.in_flight.get_mut(&self.id) {
                    f.uncertain_at = Some(epoch);
                }
            }
            Ok(r) => {
                st.in_flight.remove(&self.id);
                if r.used_uploaded_run {
                    // This CAS ran after every uncertain publish that ended before `safe_point`.
                    let call = self.call_epoch;
                    st.in_flight.retain(|_, f| f.uncertain_at.is_none_or(|e| e >= call));
                }
            }
            Err(WalPublishError::ConfirmedNotPublished(_)) => {
                st.in_flight.remove(&self.id);
            }
        }
    }
}

impl Drop for FeedTicket {
    fn drop(&mut self) {
        if !self.finished {
            if let Ok(mut st) = self.stamper.state.lock() {
                st.in_flight.remove(&self.id);
            }
        }
    }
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
    /// Only return spans of traces whose newest span arrived at least this long ago.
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
    /// Rows up to this `arrival_time_ms` are complete; newer rows are returned once it moves.
    pub horizon_ms: i64,
    /// Traces still receiving spans (`settled_for_ms`) that stopped this page early.
    pub held_back_traces: usize,
}

/// `(position, ordinal)` for every row of `run`, in ordinal order.
async fn read_feed_keys(io: &RunIo, run: &RunRef, routes: &RoutesSidecar) -> Result<Vec<FeedPos>> {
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
    if out.len() != run.row_count as usize {
        return Err(KuraError::CorruptData(format!("feed read {} rows from run {} with {}", out.len(), run.id, run.row_count)));
    }
    Ok(out)
}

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

/// Evaluate one feed page against a pinned snapshot.
pub(crate) async fn execute_changes(io: &RunIo, manifest: &Manifest, req: &ChangesRequest, now_ms: i64) -> Result<ChangesResponse> {
    let after = decode_position(req.after.as_deref())?;
    let limit = req.limit.unwrap_or(DEFAULT_FEED_LIMIT).clamp(1, MAX_FEED_LIMIT);
    if req.settled_for_ms.is_some_and(|d| d < 0) {
        return Err(KuraError::InvalidInput("settled_for_ms must be >= 0".into()));
    }
    let horizon = feed_horizon(manifest);
    let q = req.q.as_deref().map(str::trim).filter(|q| !q.is_empty());
    let exact = match q {
        Some(q) => Some(ExactQuery::new(io, manifest, parse_query(q, wall_now_ms())?, false).await?),
        None => None,
    };

    // A run can hold rows after `after` only if its newest arrival is not older than `after`.
    // `max_arrival_ms == 0` marks runs written before the field existed.
    let runs: Vec<&RunRef> = manifest
        .live_runs
        .iter()
        .filter(|r| r.max_arrival_ms == 0 || r.max_arrival_ms >= after.0)
        .collect();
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
        for (ord, &p) in keys.iter().enumerate() {
            let e = newest.entry(p.1).or_insert(p.0);
            *e = (*e).max(p.0);
            let ord = ord as u32;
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
            let mut blocked: Vec<u128> = cands[i..].iter().map(|(p, _, _)| p.1).filter(|t| newest[t] > cutoff).collect();
            blocked.sort_unstable();
            blocked.dedup();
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
    Ok(ChangesResponse {
        changes,
        next_position: encode_position(next),
        has_more,
        horizon_ms: horizon,
        held_back_traces: held_back,
    })
}

impl Kura {
    /// Resumable change feed: committed spans after `after`, in position order.
    pub async fn changes(&self, req: &ChangesRequest) -> Result<ChangesResponse> {
        self.run_guarded_query(async {
            let snap = self.catalog.pin();
            execute_changes(&self.io, &snap, req, self.catalog.now_ms()).await
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::WalPublishResult;
    use crate::model::CommitReceipt;

    fn committed() -> std::result::Result<WalPublishResult, WalPublishError> {
        let receipt = CommitReceipt { run_id: String::new(), generation: 1, spans_accepted: 1, object_bytes: 0 };
        Ok(WalPublishResult { receipt, used_uploaded_run: true })
    }

    fn ticket(st: &Arc<FeedStamper>, stamp: i64) -> FeedTicket {
        let mut s = st.state.lock().unwrap();
        s.last = Some(s.last.unwrap_or(i64::MIN).max(stamp));
        let id = s.next_id;
        s.next_id += 1;
        s.in_flight.insert(id, InFlight { min_stamp: stamp, uncertain_at: None });
        FeedTicket { stamper: st.clone(), id, call_epoch: s.epoch, finished: false }
    }

    #[test]
    fn horizon_stays_below_batches_still_in_flight() {
        let st = Arc::new(FeedStamper::default());
        let a = ticket(&st, 100);
        let mut b = ticket(&st, 101);
        // B commits first: rows at 100 (A) may still land, so B may only publish 99.
        assert_eq!(b.safe_point(), 99);
        b.settle(&committed());
        let mut a = a;
        assert_eq!(a.safe_point(), 101);
        // An uncertain publish holds the horizon until a later publish on this writer succeeds.
        a.settle(&Err(WalPublishError::Uncertain(KuraError::Internal("lost".into()))));
        let mut c = ticket(&st, 102);
        assert_eq!(c.safe_point(), 99);
        c.settle(&committed());
        let mut d = ticket(&st, 103);
        assert_eq!(d.safe_point(), 103);
        drop(d);
        assert!(st.state.lock().unwrap().in_flight.is_empty());
    }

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
