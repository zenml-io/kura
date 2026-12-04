//! Loading per-run Bloom frames from the `routes` extent of each `.krun` (issue #17).
//!
//! `CURRENT` no longer carries Bloom filters for runs written since #17; each run's filters sit
//! in a small frame at the end of its `routes` extent (`bloom.rs`). A query that wants to prune
//! runs by trace or thread id:
//!
//! 1. narrows the snapshot's runs with what `CURRENT` already says (`RunRef::may_contain_trace`:
//!    the `[min..=max]` id bounds, plus the inline filters of runs written before #17);
//! 2. calls [`load_blooms`] on only those runs. Each run that needs its frame gets one range read
//!    of exactly that frame (at most [`MAX_CONCURRENT_BLOOM_LOADS`] at a time) through
//!    `RunIo::get_decoded_shared`: RAM, then NVMe, then the object store, with concurrent callers
//!    for the same run sharing one read. When this node already holds the run's whole `routes`
//!    extent, the frame is copied out of it instead of being fetched;
//! 3. prunes with the returned [`QueryBlooms`], which the query drops when it finishes.
//!
//! Decoded frames live only in `RunIo`'s decoded cache, which is bounded by `--cache-mb` and
//! keyed by `(object key, byte range, type)`. Nothing is stored on `RunRef`, so a `Manifest`
//! never pins decoded filters, and a replica that installs a new `CURRENT` keeps every cached
//! frame of the runs it still lists. `.krun` objects never change, so a cached frame never goes
//! stale.
//!
//! GDPR revocation: no frame of a run that the newest installed `CURRENT` revokes is read or
//! served, even through an older pinned snapshot, and a read that races the revocation is not
//! cached (`RunIo::is_run_revoked`, checked by `get_decoded_shared` before the read and after
//! the insert). Callers hold the pinned `Arc<Manifest>` whose runs they pass in for the whole call,
//! so retirement and GC cannot delete those objects meanwhile (the `PinRead` rule in
//! `formal/KuraManifestProtocol.tla`). Nothing here ever turns a "may match" into "no match": a
//! frame that cannot be loaded leaves the run unpruned.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use bytes::Bytes;
use futures::stream::{self, StreamExt};

use crate::bloom::{decode_bloom_frame, find_trailing_bloom_frame, RunBlooms, MAX_BLOOM_FRAME_BYTES};
use crate::catalog::Catalog;
use crate::model::{KuraError, Result, TraceId};
use crate::run::RunRef;
use crate::store::RunIo;

/// Parallel frame reads on a cold start (one small range GET per run).
pub(crate) const MAX_CONCURRENT_BLOOM_LOADS: usize = 64;
/// How much of the end of `routes` is searched for a frame when `CURRENT` does not record its
/// length: more than the largest frame Kura writes (~48 KiB).
pub(crate) const FRAME_SEARCH_BYTES: u64 = 64 * 1024;

/// Byte range of `run`'s Bloom frame inside its object, refusing lengths that cannot be real.
pub(crate) fn bloom_frame_range(run: &RunRef) -> Result<(u64, u64)> {
    let len = u64::from(run.routes_bloom_len);
    if len == 0 || len > run.routes.len || len > MAX_BLOOM_FRAME_BYTES {
        return Err(KuraError::CorruptData(format!(
            "run {}: routes_bloom_len {len} invalid for routes len {}",
            run.id, run.routes.len
        )));
    }
    let start = run
        .routes
        .offset
        .checked_add(run.routes.len - len)
        .filter(|s| s.checked_add(len).is_some_and(|e| e <= run.object_bytes))
        .ok_or_else(|| KuraError::CorruptData(format!("run {}: Bloom frame outside object", run.id)))?;
    Ok((start, len))
}

/// The Bloom frames one query loaded for the runs it prunes, keyed by run id. Held only for the
/// query; the cache behind it is `RunIo`'s.
#[derive(Default)]
pub(crate) struct QueryBlooms(HashMap<String, Arc<RunBlooms>>);

impl QueryBlooms {
    /// The loaded frame of `run`, if this query loaded one.
    pub(crate) fn get(&self, run: &RunRef) -> Option<&RunBlooms> {
        self.0.get(&run.id).map(Arc::as_ref)
    }

    /// Number of runs whose frame this query loaded.
    pub(crate) fn len(&self) -> usize {
        self.0.len()
    }

    /// False only when `run` certainly holds no span of `trace_id`: `CURRENT`'s bounds and inline
    /// filter first, then the run's Bloom frame if loaded (a run without one is "may match").
    pub(crate) fn may_contain_trace(&self, run: &RunRef, trace_id: TraceId) -> bool {
        run.may_contain_trace(trace_id)
            && self.get(run).is_none_or(|b| b.trace.might_contain_bytes(&trace_id.0.to_be_bytes()))
    }

    /// Same as [`QueryBlooms::may_contain_trace`] for a `thread_id`.
    pub(crate) fn may_contain_thread(&self, run: &RunRef, thread_id: &str) -> bool {
        run.may_contain_thread(thread_id)
            && self.get(run).is_none_or(|b| b.thread.might_contain_bytes(thread_id.as_bytes()))
    }
}

/// Decode `run`'s frame. A frame that fails to decode (corrupt, truncated, or copied from another
/// run, which the run-bound checksum rejects) becomes the match-all filters: the run is never
/// pruned, and the answer is cached so the bad frame is not re-read by every query.
fn decode_or_match_all(run_id: &str, raw: &[u8]) -> (RunBlooms, usize) {
    decode_bloom_frame(run_id, raw).unwrap_or_else(|e| {
        tracing::warn!(run_id, error = %e, "Bloom frame unreadable; run will not be pruned");
        let all = RunBlooms::match_all();
        let weight = all.heap_bytes();
        (all, weight)
    })
}

/// Read and decode one run's Bloom frame through `RunIo`'s bounded decoded cache. `None` when
/// the run is revoked (nothing is read). When this node already holds the run's whole `routes`
/// extent (RAM or NVMe) but not the frame range, the frame is copied out of it instead of fetched.
pub(crate) async fn fetch_run_blooms(io: &RunIo, run: &RunRef) -> Result<Option<Arc<RunBlooms>>> {
    let admit = || !io.is_run_revoked(&run.id);
    if run.routes_bloom_len == 0 {
        return search_run_blooms(io, run, admit).await;
    }
    let (start, len) = bloom_frame_range(run)?;
    if admit() && io.get_range_if_cached(&run.object_key, start, len).await.is_none() {
        if let Some(routes) = io.get_range_if_cached(&run.object_key, run.routes.offset, run.routes.len).await {
            let cut = (start - run.routes.offset) as usize;
            // A copy, not `Bytes::slice`: a ~48 KiB cached frame must not keep a multi-MB
            // `routes` buffer alive after the cache evicts `routes`.
            io.admit_range(&run.object_key, start, Bytes::copy_from_slice(&routes[cut..cut + len as usize]));
        }
    }
    let id = run.id.clone();
    io.get_decoded_shared(&run.object_key, start, len, admit, move |raw| Ok(decode_or_match_all(&id, raw))).await
}

/// A run with no filters in `CURRENT` and no `routes_bloom_len`: either an older writer rewrote
/// `CURRENT` and dropped the length (the frame is still in the object), or the run predates
/// Bloom filters. Read the end of `routes` once and look for a frame; finding none gives the
/// match-all filters, so the run is never pruned and never searched again while cached.
async fn search_run_blooms(io: &RunIo, run: &RunRef, admit: impl Fn() -> bool) -> Result<Option<Arc<RunBlooms>>> {
    let end = run
        .routes
        .offset
        .checked_add(run.routes.len)
        .filter(|&e| e <= run.object_bytes && run.routes.len > 0)
        .ok_or_else(|| KuraError::CorruptData(format!("run {}: routes extent outside object", run.id)))?;
    let len = run.routes.len.min(FRAME_SEARCH_BYTES);
    let id = run.id.clone();
    io.get_decoded_shared(&run.object_key, end - len, len, admit, move |tail| {
        let found = find_trailing_bloom_frame(&id, tail).unwrap_or_else(RunBlooms::match_all);
        let weight = found.heap_bytes();
        Ok((found, weight))
    })
    .await
}

/// Load the Bloom frame of every run in `runs` that has no inline filters, for one query. Never
/// fails: a run whose frame cannot be read (storage error, revoked run) is simply absent from the
/// result, so it stays "may match". Pass only runs whose `CURRENT` bounds can match the query's
/// ids, so a cold lookup reads frames only for those.
pub(crate) async fn load_blooms<'a>(io: &RunIo, runs: impl IntoIterator<Item = &'a RunRef>) -> QueryBlooms {
    let loads: Vec<_> = runs.into_iter().filter(|r| r.needs_bloom_frame()).map(|run| load_one(io, run)).collect();
    let loaded: Vec<(String, Option<Arc<RunBlooms>>)> =
        stream::iter(loads).buffer_unordered(MAX_CONCURRENT_BLOOM_LOADS).collect().await;
    QueryBlooms(loaded.into_iter().filter_map(|(id, b)| Some((id, b?))).collect())
}

async fn load_one(io: &RunIo, run: &RunRef) -> (String, Option<Arc<RunBlooms>>) {
    let blooms = fetch_run_blooms(io, run).await.unwrap_or_else(|e| {
        tracing::debug!(run_id = %run.id, error = %e, "Bloom frame load failed; run not pruned");
        None
    });
    (run.id.clone(), blooms)
}

/// [`load_blooms`] for the runs whose `CURRENT` bounds (and inline filters) admit any of `traces`.
pub(crate) async fn load_blooms_for_traces<'a>(
    io: &RunIo,
    runs: &'a [RunRef],
    traces: impl IntoIterator<Item = &'a TraceId> + Clone,
) -> QueryBlooms {
    load_blooms(io, runs.iter().filter(|r| traces.clone().into_iter().any(|&t| r.may_contain_trace(t)))).await
}

/// [`load_blooms`] for the runs whose `CURRENT` bounds (and inline filters) admit any of `threads`.
pub(crate) async fn load_blooms_for_threads<'a, S: AsRef<str> + 'a>(
    io: &RunIo,
    runs: &'a [RunRef],
    threads: impl IntoIterator<Item = &'a S> + Clone,
) -> QueryBlooms {
    load_blooms(io, runs.iter().filter(|r| threads.clone().into_iter().any(|t| r.may_contain_thread(t.as_ref())))).await
}

/// Warm `RunIo`'s cache with every live run's Bloom frame (the startup prefetch, run as a
/// `Kura` background task). Works in rounds of [`MAX_CONCURRENT_BLOOM_LOADS`] runs and re-pins
/// the newest snapshot each round, so it never holds an old snapshot (and with it a revoked or
/// retired object) for longer than one round, and skips runs no longer live. Returns how many
/// frames were loaded.
pub(crate) async fn prefetch_blooms(io: &RunIo, catalog: &Catalog) -> usize {
    let ids: Vec<String> = catalog.pin().live_runs.iter().filter(|r| r.needs_bloom_frame()).map(|r| r.id.clone()).collect();
    let mut loaded = 0;
    for round in ids.chunks(MAX_CONCURRENT_BLOOM_LOADS) {
        let want: HashSet<&str> = round.iter().map(String::as_str).collect();
        let snap = catalog.pin();
        loaded += load_blooms(io, snap.live_runs.iter().filter(|r| want.contains(r.id.as_str()))).await.len();
    }
    loaded
}
