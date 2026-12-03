//! Change-feed stamps and the feed horizon (read by `GET /v1/changes` in `changes.rs`).
//!
//! # Stamp
//!
//! A feed position is `(feed_ms, trace_id, span_id)`. `feed_ms` is a server-assigned stamp kept
//! apart from `arrival_time_ms`, which span dedup (`dedup.rs`) and retention keep reading exactly
//! as the client or OTLP decoder set it. The writer gives every row of one ingest batch the same
//! stamp, `max(now, floor + 1)` ([`FeedStamper::stamp`]), where `floor` is the largest stamp this
//! writer issued and also what `CURRENT` already holds (`feed_safe_ms` and every live run's
//! `max_feed_ms`). After a failover to a writer whose clock is 10 s behind, the new writer starts
//! above the old writer's stamps instead of 10 s below them.
//!
//! Stamps live in the `cols` sidecar: v3 appends a delta-encoded stamp column after the unchanged
//! v2 body ([`encode_feed_column`]), so the Parquet schema does not change. Compaction, GDPR
//! rewrites and content retention read stamps back ([`attach_feed`]) and write them unchanged, so
//! a row's position never depends on which file it lives in. Rows of runs written before stamps
//! existed (`cols` v1/v2, `max_feed_ms == 0`) use [`legacy_feed_ms`]: their `arrival_time_ms`,
//! capped at the creation time in the run's ULID so a client clock in the future cannot push them
//! (or every later stamp) ahead. The first rewrite stores that value, so it never changes.
//!
//! # Horizon
//!
//! Concurrent batches can commit in a different order than they were stamped: batch A gets stamp
//! 100, batch B gets 101, B commits first. A reader that had already moved past 101 would miss A.
//! So each WAL publish records `CURRENT.feed_safe_ms` ([`FeedTicket::safe_point`]): one less than
//! the smallest stamp of any other batch still on its way to `CURRENT` on this writer, or the
//! newest stamp when there is none. Every row at or below it that will ever commit has committed,
//! and the feed returns rows up to that horizon only.
//!
//! - A batch whose publish ended **uncertain** stops holding the horizon down: if a later CAS of
//!   this writer succeeds, it consumed the ETag the lost PUT expected, so that PUT can never land;
//!   if the lost PUT landed first, the later CAS gets 412 and retries with that run in `CURRENT`.
//!   It never triggers a CAS of its own: its PUT may still land, and the next publish settles it.
//! - A batch that ends **without publishing** (failed build or upload, rejected, or answered from
//!   an earlier receipt) is handed to `Catalog::finish_feed`. When it was the last batch in flight
//!   and `feed_safe_ms` is behind the newest stamp, that raises `feed_safe_ms` with one CAS, so a
//!   committed batch B never waits for the next ingest because batch A failed.
//! - A writer that takes over fences `CURRENT` and sets `feed_safe_ms` to the stamp floor: the old
//!   writer can no longer commit anything, so nothing below it is still in flight.
//!
//! `feed_safe_ms` only rises, so deleting runs never moves the horizon back.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use crate::catalog::{Catalog, Manifest, WalPublishError, WalPublishResult};
use crate::model::{KuraError, Result, Span};
use crate::run::{decode_cols_sidecar, RunRef};
use crate::store::RunIo;

/// Stamps never exceed this (keeps `floor + 1` far from overflow).
const MAX_FEED_MS: i64 = 253_402_300_799_999;

/// Creation time recorded in a run id (a ULID), if it is one.
fn run_created_ms(run: &RunRef) -> Option<i64> {
    ulid::Ulid::from_string(&run.id).ok().map(|u| u.timestamp_ms() as i64)
}

/// Stamp of a row in a run written before stamps existed.
pub(crate) fn legacy_feed_ms(arrival_ms: i64, run: &RunRef) -> i64 {
    arrival_ms.min(run_created_ms(run).unwrap_or(MAX_FEED_MS))
}

/// Largest stamp any row of `run` can have, or `None` when it cannot be bounded (a legacy run
/// with neither `max_arrival_ms` nor a ULID id).
pub(crate) fn run_feed_max(run: &RunRef) -> Option<i64> {
    if run.max_feed_ms != 0 {
        return Some(run.max_feed_ms);
    }
    let arrival = (run.max_arrival_ms != 0).then_some(run.max_arrival_ms);
    match (arrival, run_created_ms(run)) {
        (Some(a), Some(c)) => Some(a.min(c)),
        (a, c) => a.or(c),
    }
}

/// Lowest value the next stamp must exceed, from what `CURRENT` already holds.
pub(crate) fn stamp_floor(m: &Manifest) -> i64 {
    let runs = m.live_runs.iter().filter_map(run_feed_max).max().unwrap_or(i64::MIN);
    runs.max(m.feed_safe_ms.unwrap_or(i64::MIN))
}

/// Feed horizon of a snapshot: rows with stamps above it may still be joined by older stamps.
/// A `CURRENT` that no stamping writer has touched yet (only legacy runs) exposes every row.
pub(crate) fn feed_horizon(m: &Manifest) -> i64 {
    m.feed_safe_ms.unwrap_or_else(|| m.live_runs.iter().filter_map(run_feed_max).max().unwrap_or(i64::MIN))
}

fn zigzag(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)) as u64
}

fn unzigzag(z: u64) -> i64 {
    ((z >> 1) as i64) ^ -((z & 1) as i64)
}

/// `cols` v3 stamp column: LEB128 zigzag of each row's stamp minus the previous row's (the first
/// minus 0). `None` when no span carries a stamp (the run is written as `cols` v2).
pub(crate) fn encode_feed_column(spans: &[Span]) -> Option<Vec<u8>> {
    if spans.iter().all(|s| s.feed_ms.is_none()) {
        return None;
    }
    let mut out = Vec::with_capacity(spans.len() + 8);
    let mut prev = 0i64;
    for s in spans {
        let v = s.feed_ms.unwrap_or(s.arrival_time_ms);
        let mut z = zigzag(v.wrapping_sub(prev));
        prev = v;
        while z >= 0x80 {
            out.push((z as u8) | 0x80);
            z >>= 7;
        }
        out.push(z as u8);
    }
    Some(out)
}

/// Decode exactly `rows` stamps from `bytes` (and nothing else).
pub(crate) fn decode_feed_column(bytes: &[u8], rows: usize) -> Result<Vec<i64>> {
    let bad = |m: &str| KuraError::CorruptData(format!("cols feed column: {m}"));
    let mut out = Vec::with_capacity(rows.min(bytes.len()));
    let (mut prev, mut it) = (0i64, bytes.iter());
    for _ in 0..rows {
        let (mut z, mut shift) = (0u64, 0u32);
        loop {
            let b = *it.next().ok_or_else(|| bad("truncated"))?;
            if shift > 63 {
                return Err(bad("varint too long"));
            }
            z |= u64::from(b & 0x7f) << shift;
            shift += 7;
            if b & 0x80 == 0 {
                break;
            }
        }
        prev = prev.wrapping_add(unzigzag(z));
        out.push(prev);
    }
    if it.next().is_some() {
        return Err(bad("trailing bytes"));
    }
    Ok(out)
}

/// Set `feed_ms` on every span of `run` (row order) so a rewrite copies them: the stored stamp,
/// or [`legacy_feed_ms`] for runs written before stamps existed (`cols` v1/v2 or no `cols`).
pub(crate) async fn attach_feed(io: &RunIo, run: &RunRef, spans: &mut [Span]) -> Result<()> {
    let stored = match run.cols {
        // Only runs built with stamps (`max_feed_ms != 0`) carry a `cols` v3 stamp column.
        Some(ext) if run.max_feed_ms != 0 => {
            let raw = io.get_range_uncached(&run.object_key, ext.offset, ext.len).await?;
            let decoded = tokio::task::spawn_blocking(move || decode_cols_sidecar(&raw))
                .await
                .map_err(|e| KuraError::Internal(format!("cols decode join: {e}")))??;
            decoded.0.feed_ms
        }
        _ => Vec::new(),
    };
    if !stored.is_empty() && stored.len() != spans.len() {
        return Err(KuraError::CorruptData(format!("run {} feed column has {} of {} rows", run.id, stored.len(), spans.len())));
    }
    for (i, s) in spans.iter_mut().enumerate() {
        s.feed_ms = Some(stored.get(i).copied().unwrap_or_else(|| legacy_feed_ms(s.arrival_time_ms, run)));
    }
    Ok(())
}

#[derive(Default)]
struct StampState {
    last: Option<i64>,
    next_id: u64,
    /// Ticket id -> stamp, for batches stamped but not yet settled or released.
    in_flight: BTreeMap<u64, i64>,
}

/// Writer-local stamping and in-flight tracking (see module docs).
#[derive(Default)]
pub(crate) struct FeedStamper {
    state: Mutex<StampState>,
}

/// One stamped batch on its way to `CURRENT`. Dropping it removes it from the in-flight set;
/// hand it to `Catalog::finish_feed` instead so the horizon can move on.
pub(crate) struct FeedTicket {
    stamper: Arc<FeedStamper>,
    id: u64,
    published: bool,
    uncertain: bool,
}

impl FeedStamper {
    /// Give every span of one batch the same stamp, strictly above every earlier stamp.
    pub(crate) fn stamp(self: &Arc<Self>, catalog: &Catalog, spans: &mut [Span]) -> FeedTicket {
        let floor = stamp_floor(&catalog.pin());
        let now = catalog.now_ms().min(MAX_FEED_MS);
        let mut st = self.state.lock().unwrap_or_else(|p| p.into_inner());
        let stamp = now.max(st.last.unwrap_or(i64::MIN).max(floor).saturating_add(1));
        for s in spans.iter_mut() {
            s.feed_ms = Some(stamp);
        }
        st.last = Some(stamp);
        let id = st.next_id;
        st.next_id += 1;
        st.in_flight.insert(id, stamp);
        FeedTicket { stamper: self.clone(), id, published: false, uncertain: false }
    }
}

impl FeedTicket {
    fn state(&self) -> std::sync::MutexGuard<'_, StampState> {
        self.stamper.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Horizon this batch may publish: below every other batch still in flight. Called while
    /// `publish_gate` is held, right before each CAS attempt.
    pub(crate) fn safe_point(&self) -> i64 {
        let st = self.state();
        let others = st.in_flight.iter().filter(|(id, _)| **id != self.id).map(|(_, s)| *s).min();
        match others {
            Some(m) => m.saturating_sub(1),
            None => st.last.unwrap_or(i64::MIN),
        }
    }

    /// Record the publish outcome; the batch leaves the in-flight set whatever it was (see module
    /// docs for why an uncertain batch may). Called before `publish_wal` releases its gate.
    pub(crate) fn settle(&mut self, res: &std::result::Result<WalPublishResult, WalPublishError>) {
        self.published = matches!(res, Ok(r) if r.used_uploaded_run);
        self.uncertain = matches!(res, Err(WalPublishError::Uncertain(_)));
        let id = self.id;
        self.state().in_flight.remove(&id);
    }

    /// Leave the in-flight set. Returns the horizon to publish when this batch surely did not
    /// publish and no other batch is in flight (that batch would publish a horizon itself).
    pub(crate) fn release(&mut self) -> Option<i64> {
        let id = self.id;
        let mut st = self.state();
        st.in_flight.remove(&id);
        let quiet = !self.published && !self.uncertain && st.in_flight.is_empty();
        quiet.then_some(st.last.unwrap_or(i64::MIN))
    }
}

impl Drop for FeedTicket {
    fn drop(&mut self) {
        let id = self.id;
        self.state().in_flight.remove(&id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::CommitReceipt;

    fn outcome(used: bool) -> std::result::Result<WalPublishResult, WalPublishError> {
        let receipt = CommitReceipt { run_id: String::new(), generation: 1, spans_accepted: 1, object_bytes: 0 };
        Ok(WalPublishResult { receipt, used_uploaded_run: used })
    }

    fn ticket(st: &Arc<FeedStamper>, stamp: i64) -> FeedTicket {
        let mut s = st.state.lock().unwrap();
        s.last = Some(s.last.unwrap_or(i64::MIN).max(stamp));
        let id = s.next_id;
        s.next_id += 1;
        s.in_flight.insert(id, stamp);
        FeedTicket { stamper: st.clone(), id, published: false, uncertain: false }
    }

    #[test]
    fn horizon_stays_below_batches_still_in_flight() {
        let st = Arc::new(FeedStamper::default());
        let mut a = ticket(&st, 100);
        let mut b = ticket(&st, 101);
        // B commits first: rows at 100 (A) may still land, so B may only publish 99.
        assert_eq!(b.safe_point(), 99);
        b.settle(&outcome(true));
        assert_eq!(b.release(), None, "a published batch never asks for another CAS");
        // A's publish is uncertain: it stops holding the horizon down at once, but asks for no
        // CAS of its own (its PUT may still land).
        let mut c = ticket(&st, 102);
        a.settle(&Err(WalPublishError::Uncertain(KuraError::Internal("lost".into()))));
        assert_eq!(c.safe_point(), 102);
        assert_eq!(a.release(), None);
        // C is answered from an earlier receipt: as the last batch in flight it asks for 102.
        c.settle(&outcome(false));
        assert_eq!(c.release(), Some(102));
        let mut d = ticket(&st, 103);
        let mut e = ticket(&st, 104);
        assert_eq!(d.release(), None, "E is still in flight and will publish past D itself");
        assert_eq!(e.release(), Some(104));
        drop(ticket(&st, 105));
        assert!(st.state.lock().unwrap().in_flight.is_empty());
    }

    #[test]
    fn feed_column_round_trips_and_rejects_garbage() {
        let mut spans: Vec<Span> = Vec::new();
        let base = crate::dst::make_dst_span(1, 1, 0, "t");
        for v in [5, i64::MIN, i64::MAX, -7, 1_800_000_000_000, 1_800_000_000_000] {
            spans.push(Span { feed_ms: Some(v), ..base.clone() });
        }
        let enc = encode_feed_column(&spans).unwrap();
        let want: Vec<i64> = spans.iter().map(|s| s.feed_ms.unwrap()).collect();
        assert_eq!(decode_feed_column(&enc, spans.len()).unwrap(), want);
        assert!(decode_feed_column(&enc, spans.len() + 1).is_err());
        assert!(decode_feed_column(&enc[..enc.len() - 1], spans.len()).is_err());
        assert!(decode_feed_column(&[0xff; 11], 1).is_err());
        assert!(encode_feed_column(&[base]).is_none());
    }
}
