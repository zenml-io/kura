//! Loading per-run Bloom frames from the `routes` extent of each `.krun` (issue #17).
//!
//! `CURRENT` no longer carries Bloom filters for runs written since #17; each run's filters sit
//! in a small frame at the end of its `routes` extent (`bloom.rs`). The pruning checks
//! (`RunRef::may_contain_trace` / `may_contain_thread`) are synchronous, so a caller that wants
//! them to prune first calls [`hydrate_blooms`] on the runs of the snapshot it holds:
//!
//! 1. Runs with inline filters (written before #17) or an already-loaded slot are skipped.
//! 2. Every other run with a frame gets one range read of exactly that frame, at most
//!    [`MAX_CONCURRENT_BLOOM_LOADS`] at a time, through `RunIo::get_decoded_cached` (RAM, then
//!    NVMe, then the object store), or cuts it out of a locally cached `routes` extent.
//!    `.krun` objects never change, so a cached frame never goes stale; GDPR revocation drops
//!    the run's cache entries (`RunIo::invalidate_key`).
//! 3. The decoded frame goes into the run's `RunBloomSlot`, shared by every clone of that
//!    `RunRef`, so the writer's later manifests (cloned from this one) keep it. Two callers
//!    loading the same run at once (a cold query racing the startup prefetch) share one read.
//!
//! Callers hold the pinned `Arc<Manifest>` whose runs they pass in for the whole call, so
//! retirement and GC cannot delete those objects meanwhile (the same `PinRead` rule as every
//! other sidecar read, see `formal/KuraManifestProtocol.tla`). Nothing here ever turns a "may
//! match" into "no match": a frame that fails to load leaves the run unpruned.

use std::sync::Arc;

use futures::stream::{self, StreamExt};

use crate::bloom::{decode_bloom_frame, find_trailing_bloom_frame, RunBlooms, MAX_BLOOM_FRAME_BYTES};
use crate::catalog::Manifest;
use crate::engine::Kura;
use crate::model::{KuraError, Result};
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

/// Read and decode one run's Bloom frame (cached by immutable object range). When this node
/// already holds the run's whole `routes` extent locally (RAM or NVMe) but not the frame range,
/// the frame is cut out of it instead of being fetched again.
pub(crate) async fn fetch_run_blooms(io: &RunIo, run: &RunRef) -> Result<Arc<RunBlooms>> {
    if run.routes_bloom_len == 0 {
        return search_run_blooms(io, run).await;
    }
    let (start, len) = bloom_frame_range(run)?;
    if let Some(hit) = io.get_decoded_if_cached::<RunBlooms>(&run.object_key, start, len) {
        return Ok(hit);
    }
    if io.get_range_if_cached(&run.object_key, start, len).await.is_none() {
        if let Some(routes) = io.get_range_if_cached(&run.object_key, run.routes.offset, run.routes.len).await {
            let cut = (start - run.routes.offset) as usize;
            io.admit_range(&run.object_key, start, routes.slice(cut..cut + len as usize));
        }
    }
    io.get_decoded_cached(&run.object_key, start, len, decode_bloom_frame).await
}

/// A run with no filters in `CURRENT` and no `routes_bloom_len`: either an older writer rewrote
/// `CURRENT` and dropped the length (the frame is still in the object), or the run predates
/// Bloom filters. Read the end of `routes` once and look for a frame; finding none gives the
/// match-all filters, so the run is never pruned and never searched again.
async fn search_run_blooms(io: &RunIo, run: &RunRef) -> Result<Arc<RunBlooms>> {
    let end = run
        .routes
        .offset
        .checked_add(run.routes.len)
        .filter(|&e| e <= run.object_bytes && run.routes.len > 0)
        .ok_or_else(|| KuraError::CorruptData(format!("run {}: routes extent outside object", run.id)))?;
    let len = run.routes.len.min(FRAME_SEARCH_BYTES);
    io.get_decoded_cached(&run.object_key, end - len, len, |tail| {
        Ok((find_trailing_bloom_frame(tail).unwrap_or_else(RunBlooms::match_all), tail.len() / 2 + 64))
    })
    .await
}

async fn load_one(io: &RunIo, run: &RunRef) {
    let loaded = run
        .blooms
        .load_once(|| async {
            match fetch_run_blooms(io, run).await {
                // Corrupt bytes stay corrupt: never prune this run, and stop re-reading the frame.
                Err(e @ KuraError::CorruptData(_)) => {
                    tracing::warn!(run_id = %run.id, error = %e, "Bloom frame unreadable; run will not be pruned");
                    Ok(Arc::new(RunBlooms::match_all()))
                }
                other => other,
            }
        })
        .await;
    // Transient (storage) errors leave the slot empty, so the next query tries again.
    if let Err(e) = loaded {
        tracing::debug!(run_id = %run.id, error = %e, "Bloom frame load failed; retrying later");
    }
}

/// Load the Bloom frame of every run in `runs` that has one and is not loaded yet. Returns how
/// many runs needed a load. Never fails: a run whose frame cannot be read stays "may match".
pub(crate) async fn hydrate_blooms(io: &RunIo, runs: &[RunRef]) -> usize {
    let missing: Vec<&RunRef> = runs.iter().filter(|r| r.needs_bloom_load()).collect();
    let n = missing.len();
    if n > 0 {
        stream::iter(missing)
            .for_each_concurrent(MAX_CONCURRENT_BLOOM_LOADS, |run| load_one(io, run))
            .await;
    }
    n
}

impl Kura {
    /// Pin the current snapshot and load its runs' Bloom frames before returning it.
    pub(crate) async fn pin_hydrated(&self) -> Arc<Manifest> {
        let snap = self.catalog.pin();
        hydrate_blooms(&self.io, &snap.live_runs).await;
        snap
    }

    /// Load every live run's Bloom frame in the background (call once after `Kura::open`), so
    /// the first trace lookup after a restart does not pay one frame read per run. The task
    /// holds the snapshot it reads, which keeps those objects pinned until it finishes.
    pub fn spawn_bloom_prefetch(&self) -> tokio::task::JoinHandle<usize> {
        let io = Arc::clone(&self.io);
        let snap = self.catalog.pin();
        tokio::spawn(async move { hydrate_blooms(&io, &snap.live_runs).await })
    }
}
