//! Query executor operating on one pinned `Arc<Manifest>`.
//!
//! All four queries produce exact DuckDBTruthOracle ordering and parity across both
//! compacted runs and uncompacted WAL runs.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use futures::stream::{self, StreamExt, TryStreamExt};
use roaring::RoaringBitmap;

use crate::catalog::{effective_annotations, load_all_annotations, Manifest};
use crate::index::{
    can_use_fast_fts, candidate_rows_for_fragments_async, extract_alnum_fragments,
    lower_like_duckdb, match_substring_rows_and_counts,
};
use crate::model::{
    AgentCount, GroupCount, KuraError, MetadataFilter, MetadataRow, Result, SearchCountMode,
    SearchRequest, SearchResponse, SearchReturnMode, SearchSpanHit, SearchSpansResponse, Span,
    TailSpanEvent, ThreadId, ThreadSummary, TraceId, TraceSpan,
};
use crate::run::{
    build_thread_summaries_from_spans, load_cols, load_filter, load_fts, load_routes,
    read_all_run_spans_uncached, read_row_groups_full_spans, read_row_groups_trace_spans,
    read_row_groups_trace_spans_uncached, read_text_columns_for_ordinals_uncached,
    scan_row_group_fts_fallback_uncached, RowGroupRange, RoutesSidecar, RunRef,
};
use crate::search::{
    eval_expr_in_run, expr_needs_annotations, expr_needs_cols, expr_requires_v3_fts,
    expr_verify_columns, parse_annotations_once, parse_query, primary_snippet_needle,
    row_group_key, run_may_match_time_bounds, validate_group_by, verify_row_resolved, Expr,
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
    Ok(match_substring_rows_and_counts(io, run, &fts, needle)
        .await?
        .map(|(_, counts)| counts)
        .unwrap_or_default())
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
        let fragments = extract_alnum_fragments(needle);
        for run in &manifest.live_runs {
            let candidate_intervals: Option<Vec<(u32, u32)>> = if !fragments.is_empty() {
                let fts = load_fts(io, run).await?;
                let bm = candidate_rows_for_fragments_async(io, run, &fts, &fragments).await?;
                if bm.is_empty() {
                    continue;
                }
                let ords: Vec<u32> = bm.iter().collect();
                Some(ordinals_to_intervals(&ords))
            } else {
                None
            };

            let routes = load_routes(io, run).await?;
            let rgs: Vec<&RowGroupRange> = match candidate_intervals.as_deref() {
                Some(ivs) => select_overlapping_row_groups(&routes.row_groups, ivs),
                None => routes.row_groups.iter().collect(),
            };
            for rg in rgs {
                let rows = scan_row_group_fts_fallback_uncached(
                    io,
                    run,
                    &routes,
                    rg,
                    candidate_intervals.as_deref(),
                )
                .await?;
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

async fn load_thread_summaries_in_run(
    io: &RunIo,
    run: &RunRef,
) -> Result<(Arc<RoutesSidecar>, Vec<ThreadSummary>)> {
    let routes = load_routes(io, run).await?;
    if routes.has_thread_summaries || routes.threads.is_empty() {
        let summaries = routes.thread_summaries.clone();
        return Ok((routes, summaries));
    }
    // Legacy v1 run (written before `thread_summaries` existed): derive summaries from Parquet.
    let spans = read_all_run_spans_uncached(io, run).await?;
    let summaries = build_thread_summaries_from_spans(&spans);
    Ok((routes, summaries))
}

fn collect_thread_traces_in_routes(routes: &RoutesSidecar, thread_id: &str, out: &mut HashSet<TraceId>) {
    let Ok(pos) = routes
        .threads
        .binary_search_by(|(th, _, _)| th.as_str().cmp(thread_id))
    else {
        return;
    };
    let (_, lo, hi) = &routes.threads[pos];
    for (tid, intervals) in &routes.traces {
        if intervals.iter().any(|&(a, b)| a < *hi && b > *lo) {
            out.insert(*tid);
        }
    }
}

/// List recent conversation threads ordered newest-first (`last_start_ms DESC`).
/// Reads ONLY `routes` sidecars (zero Parquet payload bytes), deduplicates `trace_count` when a
/// thread spans multiple runs, and selects `agent` deterministically by earliest span timestamp.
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
    let per_run: Vec<(Arc<RoutesSidecar>, Vec<ThreadSummary>)> = stream::iter(futs)
        .buffer_unordered(MAX_CONCURRENT_RUN_READS)
        .try_collect()
        .await?;

    struct MergedThread {
        summary: ThreadSummary,
        run_indices: Vec<usize>,
    }

    let mut merged: BTreeMap<String, MergedThread> = BTreeMap::new();
    for (run_idx, (_routes, summaries)) in per_run.iter().enumerate() {
        for s in summaries {
            merged
                .entry(s.thread_id.clone())
                .and_modify(|e| {
                    e.summary.trace_count = e.summary.trace_count.saturating_add(s.trace_count);
                    e.summary.span_count = e.summary.span_count.saturating_add(s.span_count);
                    e.summary.error_count = e.summary.error_count.saturating_add(s.error_count);
                    // Deterministic earliest-span winner for both `root_trace_id` and `agent`
                    // regardless of async future completion order or compaction state.
                    if s.first_start_ms < e.summary.first_start_ms
                        || (s.first_start_ms == e.summary.first_start_ms
                            && s.root_trace_id < e.summary.root_trace_id)
                    {
                        e.summary.first_start_ms = s.first_start_ms;
                        e.summary.root_trace_id = s.root_trace_id.clone();
                        e.summary.agent = s.agent.clone();
                    }
                    if s.last_start_ms > e.summary.last_start_ms {
                        e.summary.last_start_ms = s.last_start_ms;
                    }
                    e.run_indices.push(run_idx);
                })
                .or_insert_with(|| MergedThread {
                    summary: s.clone(),
                    run_indices: vec![run_idx],
                });
        }
    }

    let mut filtered: Vec<MergedThread> = merged
        .into_values()
        .filter(|m| {
            let t = &m.summary;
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

    filtered.sort_by(|a, b| {
        b.summary
            .last_start_ms
            .cmp(&a.summary.last_start_ms)
            .then_with(|| a.summary.thread_id.cmp(&b.summary.thread_id))
    });
    filtered.truncate(limit.clamp(1, 500));

    // Compute exact deduplicated `trace_count` ONLY for the top-K returned threads that appear in
    // 2+ runs (zero extra S3 reads; uses `routes.traces` already in memory).
    let mut out = Vec::with_capacity(filtered.len());
    for mut m in filtered {
        if m.run_indices.len() >= 2 {
            let mut distinct = HashSet::new();
            for &ridx in &m.run_indices {
                collect_thread_traces_in_routes(&per_run[ridx].0, &m.summary.thread_id, &mut distinct);
            }
            if !distinct.is_empty() {
                m.summary.trace_count = distinct.len() as u32;
            }
        }
        out.push(m.summary);
    }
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
    } else if needle_lower.is_empty() {
        // Consistent with DuckDB `coalesce(...)` empty-needle matching on all-null text spans.
        ("none", String::new())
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
        let mut global_candidates: Vec<(i64, usize, u32)> = Vec::new();
        for (run_idx, run) in runs_newest.iter().enumerate() {
            let fts = load_fts(io, run).await?;
            if let Some((bm, counts)) =
                match_substring_rows_and_counts(io, run, &fts, needle).await?
            {
                for ac in counts {
                    *totals.entry(ac.agent).or_insert(0) += ac.match_count;
                }
                for (ts, ord) in fts.top_k_newest_ordinals(&bm, limit) {
                    global_candidates.push((ts, run_idx, ord));
                }
            }
        }
        // 2. Rank globally by recency (`start_time_ms DESC`) BEFORE fetching any Parquet payloads!
        global_candidates.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)).then_with(|| a.2.cmp(&b.2)));
        global_candidates.truncate(limit);

        let mut by_run: BTreeMap<usize, Vec<u32>> = BTreeMap::new();
        for (_, run_idx, ord) in global_candidates {
            by_run.entry(run_idx).or_default().push(ord);
        }
        for (run_idx, mut ords) in by_run {
            ords.sort_unstable();
            let run = runs_newest[run_idx];
            let intervals = ordinals_to_intervals(&ords);
            let routes = load_routes(io, run).await?;
            let rgs = select_overlapping_row_groups(&routes.row_groups, &intervals);
            let spans = read_row_groups_trace_spans(io, run, &routes, &rgs, &intervals).await?;
            for s in &spans {
                if let Some(hit) = span_to_search_hit(s, &needle_lower) {
                    hits.push(hit);
                }
            }
        }
    } else {
        // Phrase/punctuation search: intersect FTS alphanumeric fragments first to prune 99%+ of
        // rows, then verify ONLY candidate intervals uncached on spawn_blocking (zero cache eviction!).
        let fragments = extract_alnum_fragments(needle);
        for run in &runs_newest {
            let candidate_intervals: Option<Vec<(u32, u32)>> = if !fragments.is_empty() {
                let fts = load_fts(io, run).await?;
                let bm = candidate_rows_for_fragments_async(io, run, &fts, &fragments).await?;
                if bm.is_empty() {
                    continue;
                }
                let ords: Vec<u32> = bm.iter().collect();
                Some(ordinals_to_intervals(&ords))
            } else {
                None
            };

            let routes = load_routes(io, run).await?;
            let rgs: Vec<&RowGroupRange> = match candidate_intervals.as_deref() {
                Some(ivs) => select_overlapping_row_groups(&routes.row_groups, ivs),
                None => routes.row_groups.iter().collect(),
            };
            for rg in rgs {
                let ivs_vec: Vec<(u32, u32)> = candidate_intervals
                    .clone()
                    .unwrap_or_else(|| vec![(rg.row_start, rg.row_end)]);
                let spans =
                    read_row_groups_trace_spans_uncached(io, run, &routes, &[rg], &ivs_vec).await?;
                for s in &spans {
                    if let Some(hit) = span_to_search_hit(s, &needle_lower) {
                        *totals.entry(s.agent.clone()).or_insert(0) += 1;
                        // Keep top `limit` newest hits across all runs cleanly.
                        hits.push(hit);
                        if hits.len() > limit * 4 {
                            hits.sort_by(|a, b| {
                                b.start_time_ms
                                    .cmp(&a.start_time_ms)
                                    .then_with(|| a.span_id.cmp(&b.span_id))
                            });
                            hits.truncate(limit);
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

fn span_to_complex_hit(s: &TraceSpan, snippet_needle: &str) -> SearchSpanHit {
    if !snippet_needle.is_empty() {
        if let Some(hit) = span_to_search_hit(s, snippet_needle) {
            return hit;
        }
    }
    span_to_search_hit(s, "").unwrap_or_else(|| SearchSpanHit {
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
        matched_field: "metadata".into(),
        snippet: String::new(),
    })
}

/// Fast ordinal -> `TraceId` lookup built from `RoutesSidecar::traces`.
struct OrdinalTraceMap {
    /// Sorted by `lo` ascending; intervals are disjoint `[lo, hi)` row ranges.
    intervals: Vec<(u32, u32, TraceId)>,
}

impl OrdinalTraceMap {
    fn from_routes(routes: &RoutesSidecar) -> Self {
        let total: usize = routes.traces.iter().map(|(_, ivs)| ivs.len()).sum();
        let mut intervals = Vec::with_capacity(total);
        for &(tid, ref ivs) in &routes.traces {
            for &(lo, hi) in ivs {
                intervals.push((lo, hi, tid));
            }
        }
        intervals.sort_unstable_by_key(|&(lo, _, _)| lo);
        Self { intervals }
    }

    fn trace_for_ordinal(&self, ord: u32) -> Option<TraceId> {
        let idx = self.intervals.partition_point(|&(lo, _, _)| lo <= ord);
        if idx == 0 {
            return None;
        }
        let (lo, hi, tid) = self.intervals[idx - 1];
        if ord >= lo && ord < hi {
            Some(tid)
        } else {
            None
        }
    }
}

/// Select the top `limit` newest distinct traces from `matched` in one run.
fn top_k_newest_distinct_traces(
    fts: &crate::index::FtsIndex,
    trace_map: &OrdinalTraceMap,
    matched: &RoaringBitmap,
    limit: usize,
) -> Vec<(i64, u32, Option<TraceId>)> {
    if limit == 0 || matched.is_empty() {
        return Vec::new();
    }
    let ranked = fts.top_k_newest_ordinals(matched, matched.len() as usize);
    let mut seen: HashSet<TraceId> = HashSet::with_capacity(limit);
    let mut out = Vec::with_capacity(limit);
    for (ts, ord) in ranked {
        let tid = trace_map.trace_for_ordinal(ord);
        if let Some(t) = tid {
            if !seen.insert(t) {
                continue;
            }
        }
        out.push((ts, ord, tid));
        if out.len() >= limit {
            break;
        }
    }
    out
}

/// Complex boolean + phrase + wildcard + field-scoped + metadata + JSON-attribute search (`POST /v1/search`).
pub(crate) async fn execute_complex_search(
    io: &RunIo,
    manifest: &Manifest,
    req: &SearchRequest,
) -> Result<SearchResponse> {
    execute_complex_search_with_max_limit(io, manifest, req, 500).await
}

pub(crate) async fn execute_complex_search_with_max_limit(
    io: &RunIo,
    manifest: &Manifest,
    req: &SearchRequest,
    max_limit: usize,
) -> Result<SearchResponse> {
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64;
    let expr = parse_query(&req.q, now_ms)?;
    let limit = req.limit.min(max_limit);
    let group_by = req
        .group_by
        .as_deref()
        .unwrap_or("agent")
        .trim()
        .to_ascii_lowercase();
    let group_by = if group_by.is_empty() {
        "agent".to_string()
    } else {
        group_by
    };
    validate_group_by(&group_by)?;

    let need_cols =
        expr_needs_cols(&expr) || (req.count != SearchCountMode::None && group_by != "agent");
    let need_annotations = expr_needs_annotations(&expr);
    let annotations = if need_annotations {
        let raw = load_all_annotations(io, manifest).await?;
        parse_annotations_once(&effective_annotations(&raw))
    } else {
        Vec::new()
    };
    let need_v3_fts = expr_requires_v3_fts(&expr);
    let (need_p, need_c, need_t) = expr_verify_columns(&expr);
    let snippet_needle = primary_snippet_needle(&expr);

    // Prune runs by top-level time bounds and visit newest runs first.
    let mut runs_newest: Vec<&RunRef> = manifest
        .live_runs
        .iter()
        .filter(|r| run_may_match_time_bounds(&expr, r.min_start_ms, r.max_start_ms))
        .collect();
    runs_newest.sort_by(|a, b| b.max_start_ms.cmp(&a.max_start_ms));

    let mut total_matches = 0u64;
    let mut total_matches_upper_bound = 0u64;
    let mut count_is_exact = true;
    let mut verified_rows = 0u64;
    let mut group_totals: BTreeMap<String, u64> = BTreeMap::new();
    let mut global_candidates: Vec<(i64, usize, u32, Option<TraceId>)> = Vec::new();

    for (run_idx, run) in runs_newest.iter().enumerate() {
        // Early stop for `count == None` once we have `limit` hits strictly newer than remaining runs.
        if limit > 0
            && req.count == SearchCountMode::None
            && req.return_mode == SearchReturnMode::Spans
            && global_candidates.len() >= limit
        {
            global_candidates.sort_by(|a, b| b.0.cmp(&a.0));
            if global_candidates[limit - 1].0 > run.max_start_ms {
                count_is_exact = false;
                break;
            }
        }

        let fts = load_fts(io, run).await?;
        let cols = if need_cols {
            load_cols(io, run).await?
        } else {
            None
        };
        if (need_cols && cols.is_none()) || (need_v3_fts && !fts.is_field_prefixed()) {
            return Err(KuraError::InvalidInput(
                "legacy runs require POST /v1/compact before running this search query".into(),
            ));
        }
        let mut cached_routes: Option<Arc<RoutesSidecar>> = if need_annotations {
            Some(load_routes(io, run).await?)
        } else {
            None
        };
        let eval = eval_expr_in_run(
            io,
            run,
            &fts,
            cols.as_deref(),
            cached_routes.as_deref(),
            &annotations,
            &expr,
        )
        .await?;
        if eval.surely.is_empty() && eval.maybe.is_empty() {
            continue;
        }

        let mut matched: RoaringBitmap = eval.surely;
        let mut unverified_in_run = 0u64;
        let mut cached_trace_map: Option<OrdinalTraceMap> = None;

        if !eval.maybe.is_empty() {
            let routes = match cached_routes.clone() {
                Some(r) => r,
                None => load_routes(io, run).await?,
            };
            match req.count {
                SearchCountMode::Exact => {
                    // Verify per row group so peak verification memory stays O(1 row group)
                    // instead of materializing all candidate payloads in a run at once.
                    let resolved = Arc::new(eval.resolved);
                    let mut maybe_iter = eval.maybe.iter().peekable();
                    for rg in &routes.row_groups {
                        while let Some(&ord) = maybe_iter.peek() {
                            if ord < rg.row_start {
                                maybe_iter.next();
                            } else {
                                break;
                            }
                        }
                        let mut rg_ords = Vec::new();
                        while let Some(&ord) = maybe_iter.peek() {
                            if ord < rg.row_end {
                                rg_ords.push(ord);
                                maybe_iter.next();
                            } else {
                                break;
                            }
                        }
                        if rg_ords.is_empty() {
                            continue;
                        }
                        verified_rows += rg_ords.len() as u64;
                        let text_rows = read_text_columns_for_ordinals_uncached(
                            io, run, &routes, &rg_ords, need_p, need_c, need_t,
                        )
                        .await?;
                        let res_clone = resolved.clone();
                        let confirmed: Vec<u32> = tokio::task::spawn_blocking(move || {
                            let mut ok = Vec::new();
                            for (ord, p, c, t) in text_rows {
                                let p_lo = p.as_deref().map(lower_like_duckdb);
                                let c_lo = c.as_deref().map(lower_like_duckdb);
                                let t_lo = t.as_deref().map(lower_like_duckdb);
                                if verify_row_resolved(
                                    &res_clone,
                                    ord,
                                    p_lo.as_deref(),
                                    c_lo.as_deref(),
                                    t_lo.as_deref(),
                                ) {
                                    ok.push(ord);
                                }
                            }
                            ok
                        })
                        .await
                        .map_err(|e| KuraError::Internal(format!("search verify join: {e}")))?;
                        for ord in confirmed {
                            matched.insert(ord);
                        }
                    }
                }
                SearchCountMode::Bound | SearchCountMode::None => {
                    // Verify newest `maybe` candidates first in batches. Stop ONLY when we already
                    // hold `limit` confirmed hits (or distinct traces) whose `limit`-th newest
                    // timestamp is >= the newest remaining unverified candidate.
                    if req.return_mode == SearchReturnMode::Traces {
                        cached_trace_map = Some(OrdinalTraceMap::from_routes(&routes));
                    }
                    let ranked_maybe =
                        fts.top_k_newest_ordinals(&eval.maybe, eval.maybe.len() as usize);
                    let batch_sz = (limit * 2).clamp(64, 512);
                    let mut checked = 0usize;
                    let resolved = Arc::new(eval.resolved);
                    while checked < ranked_maybe.len() {
                        if limit == 0 {
                            break;
                        }
                        let next_maybe_ts = ranked_maybe[checked].0;
                        let threshold_met = match req.return_mode {
                            SearchReturnMode::Spans => {
                                let top = fts.top_k_newest_ordinals(&matched, limit);
                                top.len() >= limit && top[limit - 1].0 >= next_maybe_ts
                            }
                            SearchReturnMode::Traces => {
                                let tm = cached_trace_map.as_ref().unwrap();
                                let top = top_k_newest_distinct_traces(&fts, tm, &matched, limit);
                                top.len() >= limit && top[limit - 1].0 >= next_maybe_ts
                            }
                        };
                        if threshold_met {
                            break;
                        }
                        let end = (checked + batch_sz).min(ranked_maybe.len());
                        let batch_ords: Vec<u32> =
                            ranked_maybe[checked..end].iter().map(|&(_, o)| o).collect();
                        checked = end;
                        verified_rows += batch_ords.len() as u64;
                        let text_rows = read_text_columns_for_ordinals_uncached(
                            io, run, &routes, &batch_ords, need_p, need_c, need_t,
                        )
                        .await?;
                        let res_clone = resolved.clone();
                        let confirmed: Vec<u32> = tokio::task::spawn_blocking(move || {
                            let mut ok = Vec::new();
                            for (ord, p, c, t) in text_rows {
                                let p_lo = p.as_deref().map(lower_like_duckdb);
                                let c_lo = c.as_deref().map(lower_like_duckdb);
                                let t_lo = t.as_deref().map(lower_like_duckdb);
                                if verify_row_resolved(
                                    &res_clone,
                                    ord,
                                    p_lo.as_deref(),
                                    c_lo.as_deref(),
                                    t_lo.as_deref(),
                                ) {
                                    ok.push(ord);
                                }
                            }
                            ok
                        })
                        .await
                        .map_err(|e| KuraError::Internal(format!("search verify join: {e}")))?;
                        for ord in confirmed {
                            matched.insert(ord);
                        }
                    }
                    unverified_in_run = (ranked_maybe.len() - checked) as u64;
                    if unverified_in_run > 0 {
                        count_is_exact = false;
                    }
                }
            }
            cached_routes = Some(routes);
        }

        let matched_count = matched.len();
        total_matches += matched_count;
        total_matches_upper_bound += matched_count + unverified_in_run;

        if req.count != SearchCountMode::None && !matched.is_empty() {
            if group_by == "agent" {
                for ac in fts.counts_by_agent_for_bitmap(&matched)? {
                    *group_totals.entry(ac.agent).or_insert(0) += ac.match_count;
                }
            } else if let Some(ref c) = cols {
                for ord in matched.iter() {
                    if let Some(k) = row_group_key(Some(c), &group_by, ord) {
                        *group_totals.entry(k).or_insert(0) += 1;
                    }
                }
            }
        }

        if limit > 0 && !matched.is_empty() {
            match req.return_mode {
                SearchReturnMode::Spans => {
                    for (ts, ord) in fts.top_k_newest_ordinals(&matched, limit) {
                        global_candidates.push((ts, run_idx, ord, None));
                    }
                }
                SearchReturnMode::Traces => {
                    if cached_trace_map.is_none() {
                        let routes = match cached_routes {
                            Some(r) => r,
                            None => load_routes(io, run).await?,
                        };
                        cached_trace_map = Some(OrdinalTraceMap::from_routes(&routes));
                    }
                    let tm = cached_trace_map.as_ref().unwrap();
                    for (ts, ord, tid) in top_k_newest_distinct_traces(&fts, tm, &matched, limit) {
                        global_candidates.push((ts, run_idx, ord, tid));
                    }
                }
            }
        }
    }

    global_candidates.sort_by(|a, b| {
        b.0.cmp(&a.0)
            .then_with(|| a.1.cmp(&b.1))
            .then_with(|| a.2.cmp(&b.2))
    });
    if req.return_mode == SearchReturnMode::Traces {
        let mut seen_traces: HashSet<TraceId> = HashSet::with_capacity(limit);
        global_candidates.retain(|&(_, _, _, tid)| match tid {
            Some(t) => seen_traces.insert(t),
            None => true,
        });
    }
    global_candidates.truncate(limit);

    let mut by_run: BTreeMap<usize, Vec<u32>> = BTreeMap::new();
    for (_, run_idx, ord, _) in global_candidates {
        by_run.entry(run_idx).or_default().push(ord);
    }

    let mut hits: Vec<SearchSpanHit> = Vec::with_capacity(limit);
    for (run_idx, mut ords) in by_run {
        ords.sort_unstable();
        let run = runs_newest[run_idx];
        let intervals = ordinals_to_intervals(&ords);
        let routes = load_routes(io, run).await?;
        let rgs = select_overlapping_row_groups(&routes.row_groups, &intervals);
        let spans = read_row_groups_trace_spans(io, run, &routes, &rgs, &intervals).await?;
        for s in &spans {
            hits.push(span_to_complex_hit(s, &snippet_needle));
        }
    }

    hits.sort_by(|a, b| {
        b.start_time_ms
            .cmp(&a.start_time_ms)
            .then_with(|| a.span_id.cmp(&b.span_id))
    });
    if req.return_mode == SearchReturnMode::Traces {
        let mut seen_traces = HashSet::new();
        hits.retain(|h| seen_traces.insert(h.trace_id.clone()));
    }
    hits.truncate(limit);

    let mut groups: Vec<GroupCount> = group_totals
        .into_iter()
        .filter(|(_, c)| *c > 0)
        .map(|(key, match_count)| GroupCount { key, match_count })
        .collect();
    groups.sort_by(|a, b| {
        b.match_count
            .cmp(&a.match_count)
            .then_with(|| a.key.cmp(&b.key))
    });

    Ok(SearchResponse {
        query: req.q.clone(),
        total_matches,
        count_is_exact,
        total_matches_upper_bound,
        verified_rows,
        group_by,
        groups,
        hits,
    })
}

/// Maximum matching spans emitted from a single WAL batch per SSE tail subscriber before
/// truncating and emitting an explicit `gap` event (prevents multi-GB memory amplification on
/// giant bulk batches across 64 concurrent subscribers).
pub(crate) const MAX_TAIL_EVENTS_PER_BATCH: usize = 500;

/// Evaluate a live-tail SSE filter (`GET /v1/tail?q=...`) against ONE newly committed run.
/// Reuses `eval_expr_in_run` + `verify_row_resolved` for exact `POST /v1/search` parity while
/// emitting narrow metadata from `ColsSidecar` + `RoutesSidecar` (0 Parquet reads unless `q`
/// contains a quoted phrase producing `maybe` rows).
/// Returns `(events, truncated_by_batch_cap)`.
pub(crate) async fn eval_tail_run(
    io: &RunIo,
    manifest: &Manifest,
    run: &RunRef,
    generation: u64,
    expr: &Expr,
    heavy_sem: &tokio::sync::Semaphore,
) -> Result<(Vec<TailSpanEvent>, bool)> {
    if !run_may_match_time_bounds(expr, run.min_start_ms, run.max_start_ms) {
        return Ok((Vec::new(), false));
    }
    let fts = load_fts(io, run).await?;
    if expr_requires_v3_fts(expr) && !fts.is_field_prefixed() {
        return Err(KuraError::InvalidInput(
            "legacy v1/v2 FTS run cannot be evaluated by field/attr tail filter".into(),
        ));
    }
    let cols = load_cols(io, run).await?.ok_or_else(|| {
        KuraError::InvalidInput("legacy run missing ColsSidecar cannot be evaluated by tail".into())
    })?;
    let routes = load_routes(io, run).await?;
    let annotations = if expr_needs_annotations(expr) {
        let _permit = heavy_sem
            .acquire()
            .await
            .map_err(|_| KuraError::StorageUnavailable("engine shutting down".into()))?;
        let raw = load_all_annotations(io, manifest).await?;
        parse_annotations_once(&effective_annotations(&raw))
    } else {
        Vec::new()
    };

    let eval = eval_expr_in_run(
        io,
        run,
        &fts,
        Some(&cols),
        Some(&routes),
        &annotations,
        expr,
    )
    .await?;
    if eval.surely.is_empty() && eval.maybe.is_empty() {
        return Ok((Vec::new(), false));
    }

    let mut matched = eval.surely;
    if !eval.maybe.is_empty() {
        // Bound concurrent phrase Parquet verification across tail subscribers!
        let _permit = heavy_sem
            .acquire()
            .await
            .map_err(|_| KuraError::StorageUnavailable("engine shutting down".into()))?;
        let (need_p, need_c, need_t) = expr_verify_columns(expr);
        let resolved = Arc::new(eval.resolved);
        let mut maybe_iter = eval.maybe.iter().peekable();
        for rg in &routes.row_groups {
            if matched.len() as usize > MAX_TAIL_EVENTS_PER_BATCH {
                break;
            }
            while let Some(&ord) = maybe_iter.peek() {
                if ord < rg.row_start {
                    maybe_iter.next();
                } else {
                    break;
                }
            }
            let mut rg_ords = Vec::new();
            while let Some(&ord) = maybe_iter.peek() {
                if ord < rg.row_end {
                    rg_ords.push(ord);
                    maybe_iter.next();
                } else {
                    break;
                }
            }
            if rg_ords.is_empty() {
                continue;
            }
            let text_rows = read_text_columns_for_ordinals_uncached(
                io, run, &routes, &rg_ords, need_p, need_c, need_t,
            )
            .await?;
            let res_clone = resolved.clone();
            let confirmed: Vec<u32> = tokio::task::spawn_blocking(move || {
                let mut ok = Vec::new();
                for (ord, p, c, t) in text_rows {
                    let p_lo = p.as_deref().map(lower_like_duckdb);
                    let c_lo = c.as_deref().map(lower_like_duckdb);
                    let t_lo = t.as_deref().map(lower_like_duckdb);
                    if verify_row_resolved(
                        &res_clone,
                        ord,
                        p_lo.as_deref(),
                        c_lo.as_deref(),
                        t_lo.as_deref(),
                    ) {
                        ok.push(ord);
                    }
                }
                ok
            })
            .await
            .map_err(|e| KuraError::Internal(format!("tail verify join: {e}")))?;
            for ord in confirmed {
                matched.insert(ord);
            }
        }
    }

    if matched.is_empty() {
        return Ok((Vec::new(), false));
    }

    let n_rows = cols.start_time_ms.len();
    let trace_map = OrdinalTraceMap::from_routes(&routes);
    let mut ord_threads = vec![""; n_rows];
    for (th, lo, hi) in &routes.threads {
        let start = (*lo as usize).min(n_rows);
        let end = (*hi as usize).min(n_rows);
        for slot in &mut ord_threads[start..end] {
            *slot = th.as_str();
        }
    }

    let truncated = (matched.len() as usize) > MAX_TAIL_EVENTS_PER_BATCH;
    let mut out = Vec::with_capacity((matched.len() as usize).min(MAX_TAIL_EVENTS_PER_BATCH));
    for ord in matched.iter().take(MAX_TAIL_EVENTS_PER_BATCH) {
        let idx = ord as usize;
        if idx >= n_rows {
            continue;
        }
        let trace_id = trace_map
            .trace_for_ordinal(ord)
            .map(TraceId::to_ulid_string)
            .unwrap_or_default();
        let agent = cols
            .agent_dict
            .get(cols.agent_ids[idx] as usize)
            .cloned()
            .unwrap_or_default();
        let status = cols
            .status_dict
            .get(cols.status_ids[idx] as usize)
            .cloned()
            .unwrap_or_default();
        let span_type = cols
            .span_type_dict
            .get(cols.span_type_ids[idx] as usize)
            .cloned()
            .unwrap_or_default();
        let name = cols
            .name_dict
            .get(cols.name_ids[idx] as usize)
            .cloned()
            .unwrap_or_default();
        let model = cols
            .model_dict
            .get(cols.model_ids[idx] as usize)
            .filter(|s| !s.is_empty())
            .cloned();
        let provider = cols
            .provider_dict
            .get(cols.provider_ids[idx] as usize)
            .filter(|s| !s.is_empty())
            .cloned();
        let tool_name = cols
            .tool_dict
            .get(cols.tool_ids[idx] as usize)
            .filter(|s| !s.is_empty())
            .cloned();
        let turn_index = cols.turn_index.get(idx).copied().unwrap_or(0);
        out.push(TailSpanEvent {
            generation,
            run_id: run.id.clone(),
            trace_id,
            thread_id: ord_threads[idx].to_string(),
            turn_index,
            agent,
            name,
            span_type,
            status,
            model,
            provider,
            tool_name,
            start_time_ms: cols.start_time_ms[idx],
            duration_ms: cols.duration_ms[idx],
            input_tokens: cols.input_tokens[idx],
            output_tokens: cols.output_tokens[idx],
            cost_usd: cols.cost_usd[idx],
        });
    }
    out.sort_by(|a, b| {
        a.start_time_ms
            .cmp(&b.start_time_ms)
            .then_with(|| a.trace_id.cmp(&b.trace_id))
    });
    Ok((out, truncated))
}
