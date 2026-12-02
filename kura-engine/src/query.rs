//! Query executor operating on one pinned `Arc<Manifest>`.
//!
//! All four queries produce exact DuckDBTruthOracle ordering and parity across both
//! compacted runs and uncompacted WAL runs.

use std::collections::{BTreeMap, BTreeSet};

use futures::stream::{self, StreamExt, TryStreamExt};

use crate::catalog::Manifest;
use crate::index::{can_use_fast_fts, lower_like_duckdb};
use crate::model::{
    AgentCount, MetadataFilter, MetadataRow, Result, SearchSpanHit, SearchSpansResponse, Span,
    ThreadId, ThreadSummary, TraceId, TraceSpan,
};
use crate::run::{
    build_thread_summaries_from_spans, load_filter, load_fts, load_routes,
    read_all_run_spans_uncached, read_row_groups_full_spans, read_row_groups_trace_spans,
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

async fn query_fts_in_run(io: &RunIo, run: &RunRef, needle: &str, offload_cpu: bool) -> Result<Vec<AgentCount>> {
    let fts = load_fts(io, run).await?;
    if offload_cpu {
        let needle_owned = needle.to_string();
        tokio::task::spawn_blocking(move || fts.count_by_agent(&needle_owned).unwrap_or_default())
            .await
            .map_err(|e| crate::model::KuraError::Internal(format!("fts join: {e}")))
    } else {
        Ok(fts.count_by_agent(needle).unwrap_or_default())
    }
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
        let offload_cpu = manifest.live_runs.len() >= 4;
        let mut futs = Vec::with_capacity(manifest.live_runs.len());
        for run in &manifest.live_runs {
            futs.push(query_fts_in_run(io, run, needle, offload_cpu));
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

async fn query_trace_detail_in_run(io: &RunIo, run: &RunRef, trace_id: TraceId) -> Result<Vec<Span>> {
    let routes = load_routes(io, run).await?;
    let Ok(pos) = routes.traces.binary_search_by_key(&trace_id, |(tid, _)| *tid) else {
        return Ok(Vec::new());
    };
    let intervals = &routes.traces[pos].1;
    let rgs = select_overlapping_row_groups(&routes.row_groups, intervals);
    let spans = read_row_groups_full_spans(io, run, &routes, &rgs, intervals).await?;
    Ok(spans.into_iter().filter(|s| s.trace_id == trace_id).collect())
}

async fn query_thread_detail_in_run(
    io: &RunIo,
    run: &RunRef,
    thread_id: &ThreadId,
) -> Result<Vec<Span>> {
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
    let spans = read_row_groups_full_spans(io, run, &routes, &rgs, &intervals).await?;
    Ok(spans
        .into_iter()
        .filter(|s| s.thread_id == *thread_id)
        .collect())
}

/// Full 22-column trace read for the UI detail inspector (`?detail=1`).
pub(crate) async fn execute_trace_detail_query(
    io: &RunIo,
    manifest: &Manifest,
    trace_id: TraceId,
) -> Result<Vec<Span>> {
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
            futs.push(query_trace_detail_in_run(io, run, trace_id));
        }
    }
    let results: Vec<Vec<Span>> = stream::iter(futs)
        .buffer_unordered(MAX_CONCURRENT_RUN_READS)
        .try_collect()
        .await?;
    let mut all: Vec<Span> = results.into_iter().flatten().collect();
    all.sort_by(|a, b| {
        a.start_time_ms
            .cmp(&b.start_time_ms)
            .then_with(|| a.span_id.cmp(&b.span_id))
    });
    Ok(all)
}

/// Full 22-column thread read for the UI detail inspector (`?detail=1`).
pub(crate) async fn execute_thread_detail_query(
    io: &RunIo,
    manifest: &Manifest,
    thread_id: &ThreadId,
) -> Result<Vec<Span>> {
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
            futs.push(query_thread_detail_in_run(io, run, thread_id));
        }
    }
    let results: Vec<Vec<Span>> = stream::iter(futs)
        .buffer_unordered(MAX_CONCURRENT_RUN_READS)
        .try_collect()
        .await?;
    let mut all: Vec<Span> = results.into_iter().flatten().collect();
    all.sort_by(|a, b| {
        a.turn_index
            .cmp(&b.turn_index)
            .then_with(|| a.start_time_ms.cmp(&b.start_time_ms))
            .then_with(|| a.span_id.cmp(&b.span_id))
    });
    Ok(all)
}

async fn load_thread_summaries_in_run(io: &RunIo, run: &RunRef) -> Result<Vec<ThreadSummary>> {
    let routes = load_routes(io, run).await?;
    if routes.has_thread_summaries || routes.threads.is_empty() {
        return Ok(routes.thread_summaries.clone());
    }
    // Legacy v1 run (written before `thread_summaries` existed): derive summaries from Parquet.
    let spans = read_all_run_spans_uncached(io, run).await?;
    Ok(build_thread_summaries_from_spans(&spans))
}

/// List recent conversation threads ordered newest-first (`last_start_ms DESC`).
/// Reads ONLY `routes` sidecars (zero Parquet payload bytes).
pub(crate) async fn execute_list_threads(
    io: &RunIo,
    manifest: &Manifest,
    limit: usize,
    agent_filter: Option<&str>,
    status_filter: Option<&str>,
) -> Result<Vec<ThreadSummary>> {
    let mut futs = Vec::with_capacity(manifest.live_runs.len());
    for run in &manifest.live_runs {
        futs.push(load_thread_summaries_in_run(io, run));
    }
    let per_run: Vec<Vec<ThreadSummary>> = stream::iter(futs)
        .buffer_unordered(MAX_CONCURRENT_RUN_READS)
        .try_collect()
        .await?;

    let mut merged: BTreeMap<String, ThreadSummary> = BTreeMap::new();
    for summaries in per_run {
        for s in summaries {
            merged
                .entry(s.thread_id.clone())
                .and_modify(|e| {
                    e.trace_count = e.trace_count.saturating_add(s.trace_count);
                    e.span_count = e.span_count.saturating_add(s.span_count);
                    e.error_count = e.error_count.saturating_add(s.error_count);
                    if s.first_start_ms < e.first_start_ms {
                        e.first_start_ms = s.first_start_ms;
                        e.root_trace_id = s.root_trace_id.clone();
                    }
                    if s.last_start_ms > e.last_start_ms {
                        e.last_start_ms = s.last_start_ms;
                    }
                })
                .or_insert(s);
        }
    }

    let mut out: Vec<ThreadSummary> = merged
        .into_values()
        .filter(|t| {
            if let Some(a) = agent_filter {
                if !a.is_empty() && t.agent != a {
                    return false;
                }
            }
            if let Some(st) = status_filter {
                if st == "error" && t.error_count == 0 {
                    return false;
                }
                if st == "ok" && t.error_count > 0 {
                    return false;
                }
            }
            true
        })
        .collect();

    out.sort_by(|a, b| {
        b.last_start_ms
            .cmp(&a.last_start_ms)
            .then_with(|| a.thread_id.cmp(&b.thread_id))
    });
    out.truncate(limit.clamp(1, 500));
    Ok(out)
}

fn extract_snippet(text: &str, needle_lower: &str) -> Option<String> {
    if needle_lower.is_empty() {
        let end = text
            .char_indices()
            .nth(180)
            .map_or(text.len(), |(idx, _)| idx);
        return Some(text[..end].replace('\n', " "));
    }
    let lowered = lower_like_duckdb(text);
    let pos = lowered.find(needle_lower)?;
    // Map match char offset cleanly back to original UTF-8 text.
    let match_char = lowered[..pos].chars().count();
    let needle_chars = needle_lower.chars().count();
    let chars: Vec<char> = text.chars().collect();
    let start = match_char.saturating_sub(65);
    let end = (match_char + needle_chars + 95).min(chars.len());
    let mut s = String::new();
    if start > 0 {
        s.push('…');
    }
    for &c in &chars[start..end] {
        s.push(if c == '\n' || c == '\r' || c == '\t' { ' ' } else { c });
    }
    if end < chars.len() {
        s.push('…');
    }
    Some(s)
}

fn span_to_search_hit(s: &TraceSpan, needle_lower: &str) -> Option<SearchSpanHit> {
    let (field, snippet) = if let Some(sn) = s.prompt.as_deref().and_then(|t| extract_snippet(t, needle_lower)) {
        ("prompt", sn)
    } else if let Some(sn) = s.completion.as_deref().and_then(|t| extract_snippet(t, needle_lower)) {
        ("completion", sn)
    } else if let Some(sn) = s.tool_io_text.as_deref().and_then(|t| extract_snippet(t, needle_lower)) {
        ("tool_io_text", sn)
    } else {
        return None;
    };
    Some(SearchSpanHit {
        trace_id: s.trace_id.to_ulid_string(),
        span_id: s.span_id.to_ulid_string(),
        thread_id: s.thread_id.0.clone(),
        turn_index: s.turn_index,
        agent: s.agent.clone(),
        name: s.name.clone(),
        span_type: s.span_type.clone(),
        status: s.status.clone(),
        start_time_ms: s.start_time_ms,
        end_time_ms: s.end_time_ms,
        matched_field: field.to_string(),
        snippet,
    })
}

fn ordinals_to_intervals(ords: &[u32]) -> Vec<(u32, u32)> {
    let mut out: Vec<(u32, u32)> = Vec::new();
    for &o in ords {
        if let Some(last) = out.last_mut() {
            if last.1 == o {
                last.1 = o + 1;
                continue;
            }
        }
        out.push((o, o + 1));
    }
    out
}

/// Full-text search returning BOTH exact per-agent counts AND clickable matching span hits
/// with centered text snippets (`GET /v1/search/spans?q=...&limit=50`).
pub(crate) async fn execute_fts_search_spans(
    io: &RunIo,
    manifest: &Manifest,
    needle: &str,
    limit: usize,
) -> Result<SearchSpansResponse> {
    let limit = limit.clamp(1, 200);
    let needle_lower = lower_like_duckdb(needle);
    let mut totals: BTreeMap<String, u64> = BTreeMap::new();
    let mut hits: Vec<SearchSpanHit> = Vec::new();

    // Visit newest runs first so the returned `hits` prioritize recent agent activity.
    let mut runs_newest: Vec<&RunRef> = manifest.live_runs.iter().collect();
    runs_newest.sort_by(|a, b| b.max_start_ms.cmp(&a.max_start_ms));

    if can_use_fast_fts(needle) {
        let mut run_bitmaps: Vec<(&RunRef, Vec<u32>)> = Vec::new();
        for run in &runs_newest {
            let fts = load_fts(io, run).await?;
            if let Some((bm, counts)) = fts.match_rows_and_counts(needle) {
                for ac in counts {
                    *totals.entry(ac.agent).or_insert(0) += ac.match_count;
                }
                if !bm.is_empty() {
                    let take_ords: Vec<u32> = bm.iter().take(limit).collect();
                    run_bitmaps.push((run, take_ords));
                }
            }
        }
        for (run, ords) in run_bitmaps {
            if hits.len() >= limit {
                break;
            }
            let remaining = limit - hits.len();
            let sel_ords = &ords[..ords.len().min(remaining)];
            let intervals = ordinals_to_intervals(sel_ords);
            let routes = load_routes(io, run).await?;
            let rgs = select_overlapping_row_groups(&routes.row_groups, &intervals);
            let spans = read_row_groups_trace_spans(io, run, &routes, &rgs, &intervals).await?;
            for s in &spans {
                if let Some(hit) = span_to_search_hit(s, &needle_lower) {
                    hits.push(hit);
                    if hits.len() >= limit {
                        break;
                    }
                }
            }
        }
    } else {
        for run in &runs_newest {
            let routes = load_routes(io, run).await?;
            for rg in &routes.row_groups {
                if hits.len() < limit {
                    let intervals = [(rg.row_start, rg.row_end)];
                    let spans = read_row_groups_trace_spans(io, run, &routes, &[rg], &intervals).await?;
                    for s in &spans {
                        if let Some(hit) = span_to_search_hit(s, &needle_lower) {
                            *totals.entry(s.agent.clone()).or_insert(0) += 1;
                            if hits.len() < limit {
                                hits.push(hit);
                            }
                        }
                    }
                } else {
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
    }

    hits.sort_by(|a, b| {
        b.start_time_ms
            .cmp(&a.start_time_ms)
            .then_with(|| a.span_id.cmp(&b.span_id))
    });
    hits.truncate(limit);

    let total_matches: u64 = totals.values().sum();
    let mut by_agent: Vec<AgentCount> = totals
        .into_iter()
        .filter(|(_, c)| *c > 0)
        .map(|(agent, match_count)| AgentCount { agent, match_count })
        .collect();
    by_agent.sort_by(|a, b| {
        b.match_count
            .cmp(&a.match_count)
            .then_with(|| a.agent.cmp(&b.agent))
    });

    Ok(SearchSpansResponse {
        query: needle.to_string(),
        total_matches,
        by_agent,
        hits,
    })
}
