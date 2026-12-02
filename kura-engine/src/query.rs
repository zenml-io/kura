//! Query executor operating on one pinned `Arc<Manifest>`.
//!
//! All four queries produce exact DuckDBTruthOracle ordering and parity across both
//! compacted runs and uncompacted WAL runs.

use std::collections::{BTreeMap, BTreeSet};

use futures::future::try_join_all;

use crate::catalog::Manifest;
use crate::index::can_use_fast_fts;
use crate::model::{AgentCount, MetadataFilter, MetadataRow, Result, Span, ThreadId, TraceId};
use crate::run::{
    load_filter, load_fts, load_routes, read_row_group_spans, RowGroupRange, RunRef,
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

/// Query (a): load full trace tree + full payloads for `trace_id`, ordered `(start_time_ms, span_id)`.
pub(crate) async fn execute_trace_query(
    io: &RunIo,
    manifest: &Manifest,
    trace_id: TraceId,
) -> Result<Vec<Span>> {
    let candidates: Vec<&RunRef> = manifest
        .live_runs
        .iter()
        .filter(|r| r.min_trace_id <= trace_id && trace_id <= r.max_trace_id)
        .collect();

    let per_run_futs = candidates.into_iter().map(|run| async move {
        let routes = load_routes(io, run).await?;
        let Ok(pos) = routes.traces.binary_search_by_key(&trace_id, |(tid, _)| *tid) else {
            return Ok::<Vec<Span>, crate::model::KuraError>(Vec::new());
        };
        let intervals = &routes.traces[pos].1;
        let rgs = select_overlapping_row_groups(&routes.row_groups, intervals);
        let rg_futs = rgs
            .into_iter()
            .map(|rg| read_row_group_spans(io, run, &routes, rg, true));
        let chunks = try_join_all(rg_futs).await?;
        let mut matched = Vec::new();
        for chunk in chunks {
            for span in chunk {
                if span.trace_id == trace_id {
                    matched.push(span);
                }
            }
        }
        Ok(matched)
    });

    let mut all: Vec<Span> = try_join_all(per_run_futs)
        .await?
        .into_iter()
        .flatten()
        .collect();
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
) -> Result<Vec<Span>> {
    let candidates: Vec<&RunRef> = manifest
        .live_runs
        .iter()
        .filter(|r| {
            r.min_thread_id.as_str() <= thread_id.0.as_str()
                && thread_id.0.as_str() <= r.max_thread_id.as_str()
        })
        .collect();

    let per_run_futs = candidates.into_iter().map(|run| async move {
        let routes = load_routes(io, run).await?;
        let Ok(pos) = routes
            .threads
            .binary_search_by(|(th, _, _)| th.as_str().cmp(thread_id.0.as_str()))
        else {
            return Ok::<Vec<Span>, crate::model::KuraError>(Vec::new());
        };
        let (_, lo, hi) = &routes.threads[pos];
        let rgs = select_overlapping_row_groups(&routes.row_groups, &[(*lo, *hi)]);
        let rg_futs = rgs
            .into_iter()
            .map(|rg| read_row_group_spans(io, run, &routes, rg, true));
        let chunks = try_join_all(rg_futs).await?;
        let mut matched = Vec::new();
        for chunk in chunks {
            for span in chunk {
                if span.thread_id == *thread_id {
                    matched.push(span);
                }
            }
        }
        Ok(matched)
    });

    let mut all: Vec<Span> = try_join_all(per_run_futs)
        .await?
        .into_iter()
        .flatten()
        .collect();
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
    let candidates: Vec<&RunRef> = manifest
        .live_runs
        .iter()
        .filter(|r| {
            r.max_start_ms >= filter.window_start_ms && r.min_start_ms <= filter.window_end_ms
        })
        .collect();

    let per_run_futs = candidates.into_iter().map(|run| async move {
        let sidecar = load_filter(io, run).await?;
        Ok::<Vec<MetadataRow>, crate::model::KuraError>(sidecar.query_top_k(filter))
    });

    let mut merged: Vec<MetadataRow> = try_join_all(per_run_futs)
        .await?
        .into_iter()
        .flatten()
        .collect();
    merged.sort_by(|a, b| {
        b.start_time_ms
            .cmp(&a.start_time_ms)
            .then_with(|| a.span_id.cmp(&b.span_id))
    });
    merged.truncate(filter.top_k);
    Ok(merged)
}

/// Query (c): exact substring FTS across `prompt`, `completion`, `tool_io_text` grouped by `agent`.
/// Fast path reads ONLY `fts` sidecar (0 Parquet payload bytes); exact fallback handles
/// needles containing punctuation, spaces, or >64-byte tokens.
pub(crate) async fn execute_fts_count_by_agent(
    io: &RunIo,
    manifest: &Manifest,
    needle: &str,
) -> Result<Vec<AgentCount>> {
    let mut totals: BTreeMap<String, u64> = BTreeMap::new();

    if can_use_fast_fts(needle) {
        let per_run_futs = manifest.live_runs.iter().map(|run| async move {
            let fts = load_fts(io, run).await?;
            Ok::<Vec<AgentCount>, crate::model::KuraError>(
                fts.count_by_agent(needle).unwrap_or_default(),
            )
        });
        for run_counts in try_join_all(per_run_futs).await? {
            for ac in run_counts {
                *totals.entry(ac.agent).or_insert(0) += ac.match_count;
            }
        }
    } else {
        // Exact fallback matching DuckDB contains(lower(coalesce(field, '')), lower(needle))
        let needle_lower = needle.to_lowercase();
        for run in &manifest.live_runs {
            let routes = load_routes(io, run).await?;
            for rg in &routes.row_groups {
                let spans = read_row_group_spans(io, run, &routes, rg, true).await?;
                for s in spans {
                    let hit = s
                        .prompt
                        .as_deref()
                        .is_some_and(|p| p.to_lowercase().contains(&needle_lower))
                        || s.completion
                            .as_deref()
                            .is_some_and(|c| c.to_lowercase().contains(&needle_lower))
                        || s.tool_io_text
                            .as_deref()
                            .is_some_and(|t| t.to_lowercase().contains(&needle_lower));
                    if hit {
                        *totals.entry(s.agent).or_insert(0) += 1;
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
