//! Background rule watcher: judges every settled trace against the saved rules, on the writer
//! only, without any client polling.
//!
//! **What it reads.** The change feed (`changes.rs`): every committed row has a position
//! `(feed_ms, trace_id, span_id)`, rows below the feed horizon can no longer be joined by older
//! ones, and compaction keeps the stamps. Each tick reads the positions after the last one it
//! read (trace and span ids only, never payloads) and records, per trace, the newest stamp.
//!
//! **Settled.** A trace is settled for a rule once its newest live span was ingested at least
//! `settled_for_ms` ago (the rule's own value, else `--rules-settled-ms`, default 30 s), the same
//! test as `GET /v1/changes?settled_for_ms=`. The stamp is the server's ingest time, so client
//! clocks never matter. Root-span arrival is deliberately not a trigger: a gateway-started trace
//! never has a local root, and evaluator spans often arrive after the root. Late spans are
//! handled by judging again (below), so waiting for idleness alone loses nothing.
//!
//! **Late spans.** New rows for an already judged trace put it back in the pending set, so it is
//! judged again once settled; the newer verdict replaces the older one (same annotation identity,
//! later commit wins). Unchanged verdicts are not rewritten (`rules_eval::write_verdicts`).
//!
//! **Snapshot.** One tick pins one `CURRENT` snapshot: the feed rows it reads and the spans it
//! judges come from that same snapshot, so a trace is judged on exactly the rows that made it
//! settled, never on newer rows that arrived since (those are read, and judged, next tick).
//! Each tick reads at most `max_rows_per_tick` rows (default 50,000): every run's positions are kept sorted and a
//! k-way merge stops at the limit, so a large backlog is never buffered whole.
//!
//! **Failover.** Progress is a durable position in `rules/STATE` (conditional PUTs): the position
//! just before the oldest row of any trace still pending, so everything after it is read again on
//! restart. A new writer resumes from there and judges some traces a second time; that writes
//! nothing new because unchanged verdicts are skipped and each batch carries a content-derived
//! idempotency key. The position never moves backwards: when a conditional PUT loses, the watcher
//! stops if it was fenced out, and otherwise reads the stored position and only ever writes a
//! later one. With no `rules/STATE` at all (a crash before the first checkpoint), the watcher
//! starts from the oldest enabled rule's `created_feed_ms`, so traces ingested between a rule's
//! creation and the first checkpoint are still judged. `--read-only` replicas never start a
//! watcher.
//!
//! **Scope over time.** A rule judges traces that settle while it exists. Changing a rule
//! (new version) applies to traces still pending and to every later one; run
//! `POST /v1/rules/{name}/backfill` to judge history again.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, HashMap, HashSet};
use std::sync::{Arc, Weak};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::catalog::Manifest;
use crate::changes::{decode_position, encode_position, read_feed_keys, FeedPos};
use crate::engine::Kura;
use crate::feed::{feed_horizon, run_feed_max};
use crate::model::{KuraError, Result, TraceId};
use crate::rules::{SavedRule, DEFAULT_SETTLED_FOR_MS};
use crate::rules_eval::{RuleVerdict, Scope};
use crate::run::load_routes;
use crate::store::PutOutcome;

pub(crate) const STATE_KEY: &str = "rules/STATE";
const STATE_SAVE_EVERY_MS: i64 = 2_000;

/// Watcher settings (`--rules-poll-ms`, `--rules-settled-ms`).
#[derive(Clone, Debug)]
pub struct RuleWatcherConfig {
    /// Pause between ticks when there is no backlog.
    pub poll_ms: u64,
    /// `settled_for_ms` for rules that do not set their own.
    pub default_settled_for_ms: u64,
    /// Traces judged per tick (the rest wait for the next tick).
    pub max_traces_per_tick: usize,
    /// Feed rows read per tick; a larger backlog continues on the next tick without sleeping.
    pub max_rows_per_tick: usize,
}

impl Default for RuleWatcherConfig {
    fn default() -> Self {
        Self { poll_ms: 1_000, default_settled_for_ms: DEFAULT_SETTLED_FOR_MS, max_traces_per_tick: 1_000, max_rows_per_tick: 50_000 }
    }
}

#[derive(Serialize, Deserialize)]
struct StateDoc {
    format: u32,
    /// Change-feed position after which rows must be read again.
    resume_after: String,
    updated_at_ms: i64,
}

/// A trace with rows the watcher has read but not yet judged against every enabled rule.
struct Pending {
    /// Its oldest unjudged row.
    first: FeedPos,
    /// Newest ingest stamp seen for it.
    newest_ms: i64,
    /// `(rule name, version)` already judged since its newest row arrived.
    done: HashSet<(String, u64)>,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct TickReport {
    pub read: usize,
    pub judged: usize,
    pub written: usize,
    /// More work is ready right now (feed backlog or more settled traces than one tick takes).
    pub backlog: bool,
}

/// Watcher state kept between ticks (in memory; only `resume_after` is durable).
pub(crate) struct WatchState {
    cfg: RuleWatcherConfig,
    started: bool,
    read_pos: FeedPos,
    pending: BTreeMap<u128, Pending>,
    saved: Option<FeedPos>,
    state_etag: Option<String>,
    last_save_ms: i64,
    /// Feed positions (with their row ordinal) per immutable run id, sorted by position, so a
    /// run's keys are decoded and sorted once.
    keys: HashMap<String, Arc<Vec<(FeedPos, u32)>>>,
}

/// Next position at or after `*i` in one run's sorted keys that is live and at or below `horizon`.
fn next_live(keys: &[(FeedPos, u32)], i: &mut usize, mask: Option<&roaring::RoaringBitmap>, horizon: i64) -> Option<FeedPos> {
    while let Some(&(p, ord)) = keys.get(*i) {
        *i += 1;
        if p.0 > horizon {
            *i = keys.len();
            return None;
        }
        if mask.is_none_or(|m| !m.contains(ord)) {
            return Some(p);
        }
    }
    None
}

impl WatchState {
    pub(crate) fn new(cfg: RuleWatcherConfig) -> Self {
        Self {
            cfg,
            started: false,
            read_pos: (i64::MIN, 0, 0),
            pending: BTreeMap::new(),
            saved: None,
            state_etag: None,
            last_save_ms: i64::MIN,
            keys: HashMap::new(),
        }
    }

    #[cfg(test)]
    pub(crate) fn pending_len(&self) -> usize {
        self.pending.len()
    }

    /// Stored `rules/STATE` position and its ETag, if the object exists.
    async fn read_state(kura: &Kura) -> Result<Option<(FeedPos, String)>> {
        let key = kura.io.prefixed_key(STATE_KEY);
        let Some((bytes, etag)) = kura.io.get_with_etag(&key).await? else { return Ok(None) };
        let doc: StateDoc = serde_json::from_slice(&bytes).map_err(|e| KuraError::CorruptData(format!("{STATE_KEY}: {e}")))?;
        if doc.format != 1 {
            return Err(KuraError::CorruptData(format!("{STATE_KEY}: unsupported format {}", doc.format)));
        }
        Ok(Some((decode_position(Some(&doc.resume_after))?, etag)))
    }

    async fn load_state(&mut self, kura: &Kura, rules: &[SavedRule], horizon: i64, now: i64) -> Result<()> {
        match Self::read_state(kura).await? {
            Some((pos, etag)) => {
                self.read_pos = pos;
                self.saved = Some(pos);
                self.state_etag = Some(etag);
            }
            // No checkpoint yet: start where the oldest enabled rule was created (rows committed
            // after that have larger stamps), or at the horizon when no rule exists. History from
            // before a rule existed is what backfill is for.
            None => {
                let start = rules.iter().map(|r| r.created_feed_ms.unwrap_or(horizon)).min().unwrap_or(horizon).min(horizon);
                self.read_pos = (start, u128::MAX, u128::MAX);
                self.save_state(kura, self.read_pos, now, true).await?;
            }
        }
        Ok(())
    }

    async fn save_state(&mut self, kura: &Kura, resume: FeedPos, now: i64, force: bool) -> Result<()> {
        // Never move the stored position backwards (and skip a write that changes nothing).
        if self.saved.is_some_and(|s| resume <= s) || (!force && now.saturating_sub(self.last_save_ms) < STATE_SAVE_EVERY_MS) {
            return Ok(());
        }
        let key = kura.io.prefixed_key(STATE_KEY);
        let doc = StateDoc { format: 1, resume_after: encode_position(resume), updated_at_ms: now };
        let bytes = bytes::Bytes::from(serde_json::to_vec(&doc).map_err(|e| KuraError::Internal(e.to_string()))?);
        for _ in 0..2 {
            let put = match self.state_etag {
                Some(ref e) => kura.io.put_if_match(&key, e, bytes.clone()).await?,
                None => kura.io.put_if_absent(&key, bytes.clone()).await?,
            };
            match put {
                PutOutcome::Stored { etag } => {
                    self.state_etag = Some(etag);
                    self.saved = Some(resume);
                    self.last_save_ms = now;
                    return Ok(());
                }
                // Another writer saved first. A fenced-out writer stops here; otherwise keep the
                // stored position when it is not behind ours, or write ours over it.
                PutOutcome::PreconditionFailed => {
                    if kura.is_fenced_out() {
                        return Err(KuraError::ManifestConflict(format!("rule watcher was fenced out; {STATE_KEY} is left to the new writer")));
                    }
                    match Self::read_state(kura).await? {
                        Some((stored, etag)) => {
                            self.state_etag = Some(etag);
                            if stored >= resume {
                                self.saved = Some(stored);
                                self.last_save_ms = now;
                                return Ok(());
                            }
                        }
                        None => self.state_etag = None,
                    }
                }
            }
        }
        Ok(())
    }

    /// Read up to `max_rows_per_tick` feed rows after `read_pos` up to the horizon into
    /// `pending`, smallest positions first; returns (rows, backlog).
    async fn read_feed(&mut self, kura: &Kura, snap: &Manifest, horizon: i64) -> Result<(usize, bool)> {
        let after = self.read_pos;
        let dd = crate::dedup::superseded(&kura.io, snap).await?;
        let mut cursors: Vec<(Arc<Vec<(FeedPos, u32)>>, usize, Option<&roaring::RoaringBitmap>)> = Vec::new();
        for run in snap.live_runs.iter().filter(|r| run_feed_max(r).is_none_or(|m| m >= after.0)) {
            let keys = match self.keys.get(&run.id) {
                Some(k) => k.clone(),
                None => {
                    let routes = load_routes(&kura.io, run).await?;
                    let mut k: Vec<(FeedPos, u32)> = read_feed_keys(&kura.io, run, &routes).await?.into_iter().zip(0u32..).collect();
                    k.sort_unstable();
                    let k = Arc::new(k);
                    self.keys.insert(run.id.clone(), k.clone());
                    k
                }
            };
            let start = keys.partition_point(|&(p, _)| p <= after);
            cursors.push((keys, start, dd.mask(run)));
        }
        self.keys.retain(|id, _| snap.live_runs.iter().any(|r| &r.id == id));
        // k-way merge over the sorted runs, stopping after `max_rows_per_tick` rows.
        let max_rows = self.cfg.max_rows_per_tick.max(1);
        let mut heap = BinaryHeap::new();
        for (ci, (keys, i, mask)) in cursors.iter_mut().enumerate() {
            if let Some(p) = next_live(keys, i, *mask, horizon) {
                heap.push(Reverse((p, ci)));
            }
        }
        let mut fresh: Vec<FeedPos> = Vec::new();
        let mut backlog = false;
        while let Some(Reverse((p, ci))) = heap.pop() {
            if fresh.len() == max_rows {
                backlog = true;
                break;
            }
            fresh.push(p);
            let (keys, i, mask) = &mut cursors[ci];
            if let Some(n) = next_live(keys, i, *mask, horizon) {
                heap.push(Reverse((n, ci)));
            }
        }
        for &p in &fresh {
            let e = self.pending.entry(p.1).or_insert_with(|| Pending { first: p, newest_ms: p.0, done: HashSet::new() });
            e.newest_ms = e.newest_ms.max(p.0);
            e.done.clear();
        }
        if let Some(&last) = fresh.last() {
            self.read_pos = last;
        }
        Ok((fresh.len(), backlog))
    }

    /// One pass: read new feed rows, judge every (trace, rule) pair that has settled, write the
    /// verdicts, then advance and persist the resume position.
    pub(crate) async fn tick(&mut self, kura: &Kura) -> Result<TickReport> {
        let mut report = TickReport::default();
        if kura.cfg.read_only || kura.is_fenced_out() {
            return Ok(report);
        }
        let now = kura.catalog.now_ms();
        let snap = kura.catalog.pin();
        let horizon = feed_horizon(&snap);
        let rules: Vec<SavedRule> = kura.list_rules().await?.into_iter().filter(|r| r.enabled).collect();
        if !self.started {
            self.load_state(kura, &rules, horizon, now).await?;
            self.started = true;
        }
        if rules.is_empty() {
            self.pending.clear();
            self.read_pos = self.read_pos.max((horizon, u128::MAX, u128::MAX));
            return self.save_state(kura, self.read_pos, now, false).await.map(|_| report);
        }
        (report.read, report.backlog) = self.read_feed(kura, &snap, horizon).await?;

        // Settled (trace, rule) pairs, at most `max_traces_per_tick` distinct traces.
        let mut due: Vec<Vec<u128>> = vec![Vec::new(); rules.len()];
        let mut picked = 0usize;
        for (&tid, p) in &self.pending {
            let mut any = false;
            for (ri, r) in rules.iter().enumerate() {
                let cutoff = now.saturating_sub(i64::try_from(r.settle_ms(self.cfg.default_settled_for_ms)).unwrap_or(i64::MAX)).min(horizon);
                if p.newest_ms <= cutoff && !p.done.contains(&(r.name.clone(), r.version)) {
                    due[ri].push(tid);
                    any = true;
                }
            }
            picked += usize::from(any);
            if picked >= self.cfg.max_traces_per_tick {
                report.backlog = true;
                break;
            }
        }
        let mut items: Vec<(SavedRule, RuleVerdict)> = Vec::new();
        for (rule, tids) in rules.iter().zip(&due).filter(|(_, t)| !t.is_empty()) {
            let set: HashSet<TraceId> = tids.iter().map(|&t| TraceId(t)).collect();
            // Judge on the snapshot the feed rows came from (see "Snapshot" above).
            let verdicts = if rule.traces.is_some() {
                kura.judge_rule_at(&snap, now, rule, Scope::Traces(&set), true).await?
            } else {
                let threads = kura.threads_of(&snap, &set).await?;
                kura.judge_rule_at(&snap, now, rule, Scope::Threads(&threads), true).await?
            };
            report.judged += verdicts.len();
            items.extend(verdicts.into_iter().map(|v| (rule.clone(), v)));
        }
        report.written = kura.write_verdicts(&items).await?;

        // Only now, with every verdict committed, mark the pairs done and move the position.
        for (rule, tids) in rules.iter().zip(&due) {
            for t in tids {
                if let Some(p) = self.pending.get_mut(t) {
                    p.done.insert((rule.name.clone(), rule.version));
                }
            }
        }
        self.pending.retain(|_, p| !rules.iter().all(|r| p.done.contains(&(r.name.clone(), r.version))));
        let resume = match self.pending.values().map(|p| p.first).min() {
            None => self.read_pos,
            Some(f) => self.read_pos.min((f.0.saturating_sub(1), u128::MAX, u128::MAX)),
        };
        self.save_state(kura, resume, now, false).await?;
        Ok(report)
    }
}

/// Handle to the background watcher task.
pub struct RuleWatcher {
    stop: watch::Sender<bool>,
    handle: JoinHandle<()>,
}

impl RuleWatcher {
    /// Start the watcher on a writer; returns `None` on a `--read-only` replica. The task holds
    /// only a weak reference, so it ends when the engine is dropped, fenced out, or stopped.
    pub fn spawn(kura: &Arc<Kura>, cfg: RuleWatcherConfig) -> Option<Self> {
        if kura.is_read_only() {
            return None;
        }
        let (stop, mut stop_rx) = watch::channel(false);
        let weak: Weak<Kura> = Arc::downgrade(kura);
        let poll = Duration::from_millis(cfg.poll_ms.max(10));
        let handle = tokio::spawn(async move {
            let mut st = WatchState::new(cfg);
            loop {
                let Some(k) = weak.upgrade() else { break };
                if k.is_fenced_out() {
                    tracing::warn!("rule watcher stopping: this writer was fenced out");
                    break;
                }
                let backlog = match st.tick(&k).await {
                    Ok(r) => r.backlog,
                    Err(e) => {
                        tracing::warn!(error = %e, "rule watcher tick failed; will retry");
                        false
                    }
                };
                drop(k);
                let pause = if backlog { Duration::ZERO } else { poll };
                tokio::select! {
                    res = stop_rx.changed() => if res.is_err() || *stop_rx.borrow() { break },
                    _ = tokio::time::sleep(pause) => {}
                }
            }
        });
        Some(Self { stop, handle })
    }

    /// Stop the task and wait for its current tick to finish.
    pub async fn stop(self) {
        let _ = self.stop.send(true);
        let _ = self.handle.await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rules_tests::{fresh, open};

    #[tokio::test]
    async fn stored_position_never_moves_backwards_and_bad_formats_are_rejected() {
        let (store, clock) = fresh();
        let k = open(&store, &clock, false).await;
        let stored = || async { WatchState::read_state(&k).await.unwrap().map(|(p, _)| p) };
        let (mut old, mut new) = (WatchState::new(RuleWatcherConfig::default()), WatchState::new(RuleWatcherConfig::default()));
        old.save_state(&k, (10, 0, 0), 0, true).await.unwrap();
        // A newer writer takes over from the stored position and moves it forward.
        new.load_state(&k, &[], 0, 0).await.unwrap();
        new.save_state(&k, (20, 0, 0), 0, true).await.unwrap();
        assert_eq!(stored().await, Some((20, 0, 0)));
        // The old writer's ETag is stale and its position is behind: it must not rewind.
        old.save_state(&k, (15, 0, 0), 0, true).await.unwrap();
        assert_eq!(stored().await, Some((20, 0, 0)));
        // Once it really is ahead, it writes over the newer ETag.
        old.save_state(&k, (30, 0, 0), 0, true).await.unwrap();
        assert_eq!(stored().await, Some((30, 0, 0)));
        // An unknown format is corrupt data, never silently read as position zero.
        let key = k.io.prefixed_key(STATE_KEY);
        let (_, etag) = k.io.get_with_etag(&key).await.unwrap().unwrap();
        let doc = serde_json::json!({"format": 2, "resume_after": encode_position((40, 0, 0)), "updated_at_ms": 0});
        k.io.put_if_match(&key, &etag, bytes::Bytes::from(doc.to_string())).await.unwrap();
        assert!(matches!(WatchState::read_state(&k).await, Err(KuraError::CorruptData(_))));
    }
}
