//! Trace and thread loads (Query a / Query d, plus the 22-column `?detail=1` variants) with
//! superseded copies of repeated spans removed (see `dedup.rs` for the winner rule).
//!
//! Trace loads take a fast path: every copy of a span shares its `trace_id`, so if the rows read
//! for one trace carry no repeated `span_id`, nothing in that trace is superseded and the result
//! is returned as is. Only when a repeat shows up are the cross-run masks computed and the rows
//! re-read without the losing copies. Thread loads always apply the masks, because a re-sent span
//! may have moved to another thread and its stale copy would otherwise linger in the old one.

use futures::stream::{self, StreamExt, TryStreamExt};
use roaring::RoaringBitmap;

use crate::bloom_load::{load_blooms, QueryBlooms};
use crate::catalog::Manifest;
use crate::dedup::{has_repeats, live_intervals, superseded, Superseded};
use crate::model::{Result, Span, ThreadId, TraceId, TraceSpan};
use crate::query::select_overlapping_row_groups;
use crate::run::{
    load_routes, read_row_groups_full_spans, read_row_groups_trace_spans, RoutesSidecar, RunRef,
};
use crate::store::RunIo;

const MAX_CONCURRENT_RUN_READS: usize = 16;

#[derive(Clone, Copy)]
enum Target<'a> {
    Trace(TraceId),
    Thread(&'a ThreadId),
}

impl Target<'_> {
    /// What `CURRENT` alone says: the run's `[min..=max]` id bounds and any inline filter.
    fn in_bounds(self, run: &RunRef) -> bool {
        match self {
            Target::Trace(tid) => run.may_contain_trace(tid),
            Target::Thread(th) => run.may_contain_thread(&th.0),
        }
    }

    fn may_be_in(self, run: &RunRef, blooms: &QueryBlooms) -> bool {
        match self {
            Target::Trace(tid) => blooms.may_contain_trace(run, tid),
            Target::Thread(th) => blooms.may_contain_thread(run, &th.0),
        }
    }

    /// The runs that may hold the target: id bounds first, so a cold lookup loads Bloom frames
    /// only for runs whose bounds can match, then each loaded frame.
    async fn candidate_runs<'m>(self, io: &RunIo, manifest: &'m Manifest) -> Vec<&'m RunRef> {
        let bounded: Vec<&RunRef> = manifest.live_runs.iter().filter(|r| self.in_bounds(r)).collect();
        let blooms = load_blooms(io, bounded.iter().copied()).await;
        bounded.into_iter().filter(|r| self.may_be_in(r, &blooms)).collect()
    }

    fn intervals(self, routes: &RoutesSidecar, mask: Option<&RoaringBitmap>) -> Option<Vec<(u32, u32)>> {
        let raw = match self {
            Target::Trace(tid) => {
                let pos = routes.traces.binary_search_by_key(&tid, |(t, _)| *t).ok()?;
                routes.traces[pos].1.clone()
            }
            Target::Thread(th) => {
                let pos = routes
                    .threads
                    .binary_search_by(|(t, _, _)| t.as_str().cmp(th.0.as_str()))
                    .ok()?;
                let (_, lo, hi) = &routes.threads[pos];
                vec![(*lo, *hi)]
            }
        };
        Some(live_intervals(&raw, mask))
    }

    fn owns(self, trace_id: TraceId, thread_id: &ThreadId) -> bool {
        match self {
            Target::Trace(tid) => trace_id == tid,
            Target::Thread(th) => thread_id == th,
        }
    }
}

async fn trace_spans_in_run(
    io: &RunIo,
    run: &RunRef,
    target: Target<'_>,
    mask: Option<&RoaringBitmap>,
) -> Result<Vec<TraceSpan>> {
    let routes = load_routes(io, run).await?;
    let Some(ivs) = target.intervals(&routes, mask) else {
        return Ok(Vec::new());
    };
    let rgs = select_overlapping_row_groups(&routes.row_groups, &ivs);
    let spans = read_row_groups_trace_spans(io, run, &routes, &rgs, &ivs).await?;
    Ok(spans.into_iter().filter(|s| target.owns(s.trace_id, &s.thread_id)).collect())
}

async fn full_spans_in_run(
    io: &RunIo,
    run: &RunRef,
    target: Target<'_>,
    mask: Option<&RoaringBitmap>,
) -> Result<Vec<Span>> {
    let routes = load_routes(io, run).await?;
    let Some(ivs) = target.intervals(&routes, mask) else {
        return Ok(Vec::new());
    };
    let rgs = select_overlapping_row_groups(&routes.row_groups, &ivs);
    let spans = read_row_groups_full_spans(io, run, &routes, &rgs, &ivs).await?;
    Ok(spans.into_iter().filter(|s| target.owns(s.trace_id, &s.thread_id)).collect())
}

async fn gather_trace_spans(
    io: &RunIo,
    manifest: &Manifest,
    target: Target<'_>,
    dd: Option<&Superseded>,
) -> Result<Vec<TraceSpan>> {
    let mut futs = Vec::new();
    for r in target.candidate_runs(io, manifest).await {
        futs.push(trace_spans_in_run(io, r, target, dd.and_then(|d| d.mask(r))));
    }
    let results: Vec<Vec<TraceSpan>> = stream::iter(futs)
        .buffer_unordered(MAX_CONCURRENT_RUN_READS)
        .try_collect()
        .await?;
    let mut all: Vec<TraceSpan> = results.into_iter().flatten().collect();
    match target {
        Target::Trace(_) => all.sort_by_key(|s| (s.start_time_ms, s.span_id)),
        Target::Thread(_) => all.sort_by_key(|s| (s.turn_index, s.start_time_ms, s.span_id)),
    }
    Ok(all)
}

async fn gather_full_spans(
    io: &RunIo,
    manifest: &Manifest,
    target: Target<'_>,
    dd: Option<&Superseded>,
) -> Result<Vec<Span>> {
    let mut futs = Vec::new();
    for r in target.candidate_runs(io, manifest).await {
        futs.push(full_spans_in_run(io, r, target, dd.and_then(|d| d.mask(r))));
    }
    let results: Vec<Vec<Span>> = stream::iter(futs)
        .buffer_unordered(MAX_CONCURRENT_RUN_READS)
        .try_collect()
        .await?;
    let mut all: Vec<Span> = results.into_iter().flatten().collect();
    match target {
        Target::Trace(_) => all.sort_by_key(|s| (s.start_time_ms, s.span_id)),
        Target::Thread(_) => all.sort_by_key(|s| (s.turn_index, s.start_time_ms, s.span_id)),
    }
    Ok(all)
}

/// Query (a): load full trace tree + full payloads for `trace_id`, ordered `(start_time_ms, span_id)`.
pub(crate) async fn execute_trace_query(
    io: &RunIo,
    manifest: &Manifest,
    trace_id: TraceId,
) -> Result<Vec<TraceSpan>> {
    let target = Target::Trace(trace_id);
    let all = gather_trace_spans(io, manifest, target, None).await?;
    if !has_repeats(all.iter().map(|s| (s.trace_id.0, s.span_id.0))) {
        return Ok(all);
    }
    let dd = superseded(io, manifest).await?;
    gather_trace_spans(io, manifest, target, Some(&dd)).await
}

/// Query (d): reconstruct full multi-turn thread across all traces sharing `thread_id`,
/// ordered `(turn_index, start_time_ms, span_id)`.
pub(crate) async fn execute_thread_query(
    io: &RunIo,
    manifest: &Manifest,
    thread_id: &ThreadId,
) -> Result<Vec<TraceSpan>> {
    let dd = superseded(io, manifest).await?;
    gather_trace_spans(io, manifest, Target::Thread(thread_id), Some(&dd)).await
}

/// Full 22-column trace read for the UI detail inspector (`?detail=1`).
pub(crate) async fn execute_trace_detail_query(
    io: &RunIo,
    manifest: &Manifest,
    trace_id: TraceId,
) -> Result<Vec<Span>> {
    let target = Target::Trace(trace_id);
    let all = gather_full_spans(io, manifest, target, None).await?;
    if !has_repeats(all.iter().map(|s| (s.trace_id.0, s.span_id.0))) {
        return Ok(all);
    }
    let dd = superseded(io, manifest).await?;
    gather_full_spans(io, manifest, target, Some(&dd)).await
}

/// Full 22-column thread read for the UI detail inspector (`?detail=1`).
pub(crate) async fn execute_thread_detail_query(
    io: &RunIo,
    manifest: &Manifest,
    thread_id: &ThreadId,
) -> Result<Vec<Span>> {
    let dd = superseded(io, manifest).await?;
    gather_full_spans(io, manifest, Target::Thread(thread_id), Some(&dd)).await
}
