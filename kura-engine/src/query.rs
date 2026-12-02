//! Query executor operating on one pinned `Arc<Manifest>`.
//!
//! All four queries produce exact DuckDBTruthOracle ordering and parity across both
//! compacted runs and uncompacted WAL runs.

use std::collections::{BTreeMap, BTreeSet};

use futures::stream::{self, StreamExt, TryStreamExt};

use crate::catalog::Manifest;
use crate::index::{can_use_fast_fts, lower_like_duckdb};
use crate::model::{
    AgentCount, MetadataFilter, MetadataRow, Result, ThreadId, TraceId, TraceSpan,
};
use crate::run::{
    load_filter, load_fts, load_routes, read_row_groups_trace_spans,
    scan_row_group_fts_fallback_uncached, RowGroupRange, RunRef,
};
use crate::store::RunIo;

fn select_overlapping_row_groups<'a>(
    row_groups: &'a [RowGroupRange],
    intervals: &[(u32, u32)],
) -> Vec<&'a RowGroupRange> {
    let mut chosen_indices = BTreeSet::new();
    for &(lo, hi) in intervals {
        for (idx, rg) in row_groups.iter().enumerate() {
            if rg.row_end > lo && rg.row_start < hi {
                chosen_indices.insert(idx);
            }
        }
    }
    chosen_indices.into_iter().map(|i| &row_groups[i]).collect()
}

const MAX_CONCURRENT_RUN_READS: usize = 16;

async fn query_trace_in_run(io: &RunIo, run: &RunRef, trace_id: TraceId) -> Result<Vec<TraceSpan>> {
    let routes = load_routes(io, run).await?;
    let Ok(pos) = routes.traces.binary_search_by_key(&trace_id, |(tid, _)| *tid) else {
        return Ok(Vec::new());
    };
    let intervals = &routes.traces[pos].1;
    let rgs = select_overlapping_row_groups(&routes.row_groups, intervals);
    let spans = read_row_groups_trace_spans(io, run, &routes, &rgs, intervals).await?;
    Ok(spans.into_iter().filter(|s| s.trace_id == trace_id).collect())
}

async fn query_thread_in_run(
    io: &RunIo,
    run: &RunRef,
    thread_id: &ThreadId,
) -> Result<Vec<TraceSpan>> {
    let routes = load_routes(io, run).await?;
    let Ok(pos) = routes
        .threads
        .binary_search_by(|(th, _, _)| th.as_str().cmp(thread_id.0.as_str()))
    else {
        return Ok(Vec::new());
    };
    let (_, lo, hi) = &routes.threads[pos];
    let intervals = [(*lo, *hi)];
    let rgs = select_overlapping_row_groups(&routes.row_groups, &intervals);
    let spans = read_row_groups_trace_spans(io, run, &routes, &rgs, &intervals).await?;
    Ok(spans
        .into_iter()
        .filter(|s| s.thread_id == *thread_id)
        .collect())
}

async fn query_filter_in_run(
    io: &RunIo,
    run: &RunRef,
    filter: &MetadataFilter,
) -> Result<Vec<MetadataRow>> {
    let sidecar = load_filter(io, run).await?;
    Ok(sidecar.query_top_k(filter))
}

async fn query_fts_in_run(io: &RunIo, run: &RunRef, needle: &str) -> Result<Vec<AgentCount>> {
    let fts = load_fts(io, run).await?;
    Ok(fts.count_by_agent(needle).unwrap_or_default())
}

/// Query (a): load full trace tree + full payloads for `trace_id`, ordered `(start_time_ms, span_id)`.
pub(crate) async fn execute_trace_query(
    io: &RunIo,
    manifest: &Manifest,
    trace_id: TraceId,
) -> Result<Vec<TraceSpan>> {
    let tid_bytes = trace_id.0.to_be_bytes();
    let mut futs = Vec::new();
    for run in &manifest.live_runs {
        if run.min_trace_id <= trace_id
            && trace_id <= run.max_trace_id
            && run
                .trace_bloom
                .as_ref()
                .is_none_or(|b| b.might_contain_bytes(&tid_bytes))
        {
            futs.push(query_trace_in_run(io, run, trace_id));
        }
    }
    let results: Vec<Vec<TraceSpan>> = stream::iter(futs)
        .buffer_unordered(MAX_CONCURRENT_RUN_READS)
        .try_collect()
        .await?;

    let mut all: Vec<TraceSpan> = results.into_iter().flatten().collect();
    all.sort_by(|a, b| {
        a.start_time_ms
            .cmp(&b.start_time_ms)
            .then_with(|| a.span_id.cmp(&b.span_id))
    });
    Ok(all)
}

/// Query (d): reconstruct full multi-turn thread across all traces sharing `thread_id`,
/// ordered `(turn_index, start_time_ms, span_id)`.
pub(crate) async fn execute_thread_query(
    io: &RunIo,
    manifest: &Manifest,
    thread_id: &ThreadId,
) -> Result<Vec<TraceSpan>> {
    let th_bytes = thread_id.0.as_bytes();
    let mut futs = Vec::new();
    for run in &manifest.live_runs {
        if run.min_thread_id.as_str() <= thread_id.0.as_str()
            && thread_id.0.as_str() <= run.max_thread_id.as_str()
            && run
                .thread_bloom
                .as_ref()
                .is_none_or(|b| b.might_contain_bytes(th_bytes))
        {
            futs.push(query_thread_in_run(io, run, thread_id));
        }
    }
    let results: Vec<Vec<TraceSpan>> = stream::iter(futs)
        .buffer_unordered(MAX_CONCURRENT_RUN_READS)
        .try_collect()
        .await?;

    let mut all: Vec<TraceSpan> = results.into_iter().flatten().collect();
    all.sort_by(|a, b| {
        a.turn_index
            .cmp(&b.turn_index)
            .then_with(|| a.start_time_ms.cmp(&b.start_time_ms))
            .then_with(|| a.span_id.cmp(&b.span_id))
    });
    Ok(all)
}

/// Query (b): recent runs metadata filter + top-K newest. Reads ZERO wide-column bytes.
pub(crate) async fn execute_filter_query(
    io: &RunIo,
    manifest: &Manifest,
    filter: &MetadataFilter,
) -> Result<Vec<MetadataRow>> {
    let mut futs = Vec::new();
    for run in &manifest.live_runs {
        if run.max_start_ms >= filter.window_start_ms && run.min_start_ms <= filter.window_end_ms {
            futs.push(query_filter_in_run(io, run, filter));
        }
    }
    let results: Vec<Vec<MetadataRow>> = stream::iter(futs)
        .buffer_unordered(MAX_CONCURRENT_RUN_READS)
        .try_collect()
        .await?;

    let mut merged: Vec<MetadataRow> = results.into_iter().flatten().collect();
    merged.sort_by(|a, b| {
        b.start_time_ms
            .cmp(&a.start_time_ms)
            .then_with(|| a.span_id.cmp(&b.span_id))
    });
    merged.truncate(filter.top_k);
    Ok(merged)
}

/// Query (c): exact substring FTS across `prompt`, `completion`, `tool_io_text` grouped by `agent`.
/// Fast path reads ONLY `fts` sidecar (0 Parquet payload bytes); fallback projects ONLY the 4
/// needed columns uncached so punctuation/non-ASCII scans cannot evict warm sidecars.
pub(crate) async fn execute_fts_count_by_agent(
    io: &RunIo,
    manifest: &Manifest,
    needle: &str,
) -> Result<Vec<AgentCount>> {
    let mut totals: BTreeMap<String, u64> = BTreeMap::new();

    if can_use_fast_fts(needle) {
        let mut futs = Vec::with_capacity(manifest.live_runs.len());
        for run in &manifest.live_runs {
            futs.push(query_fts_in_run(io, run, needle));
        }
        let per_run: Vec<Vec<AgentCount>> = stream::iter(futs)
            .buffer_unordered(MAX_CONCURRENT_RUN_READS)
            .try_collect()
            .await?;
        for run_counts in per_run {
            for ac in run_counts {
                *totals.entry(ac.agent).or_insert(0) += ac.match_count;
            }
        }
    } else {
        let needle_lower = lower_like_duckdb(needle);
        for run in &manifest.live_runs {
            let routes = load_routes(io, run).await?;
            for rg in &routes.row_groups {
                let rows = scan_row_group_fts_fallback_uncached(io, run, &routes, rg).await?;
                for (agent, prompt, completion, tool_io) in rows {
                    let hit = prompt
                        .as_deref()
                        .is_some_and(|p| lower_like_duckdb(p).contains(&needle_lower))
                        || completion
                            .as_deref()
                            .is_some_and(|c| lower_like_duckdb(c).contains(&needle_lower))
                        || tool_io
                            .as_deref()
                            .is_some_and(|t| lower_like_duckdb(t).contains(&needle_lower));
                    if hit {
                        *totals.entry(agent).or_insert(0) += 1;
                    }
                }
            }
        }
    }

    let mut out: Vec<AgentCount> = totals
        .into_iter()
        .filter(|(_, c)| *c > 0)
        .map(|(agent, match_count)| AgentCount { agent, match_count })
        .collect();
    out.sort_by(|a, b| {
        b.match_count
            .cmp(&a.match_count)
            .then_with(|| a.agent.cmp(&b.agent))
    });
    Ok(out)
}
