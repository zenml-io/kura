//! Wave 5A: Agent-native tree, sequence/trajectory, session frustration, and trajectory diff queries.
//!
//! All tree, loop, stuck-agent, and session queries operate exclusively on cached `RoutesSidecar` +
//! `ColsSidecar` v2 (`KRCL2`) + `Annotation` logs with ZERO Parquet payload reads.

use std::collections::{BTreeMap, HashMap, HashSet};

use crate::catalog::{effective_annotations, Manifest};
use crate::model::{
    Annotation, KuraError, Result, ScoreCmp, ScoreFilter, Span, SpanId,
    ThreadPatternHit, ThreadPatternQuery, ThreadPatternResponse, TraceDiffRequest,
    TraceDiffResponse, TraceId, TracePatternHit, TracePatternQuery, TracePatternResponse,
    TraceStepSummary,
};
use crate::query::execute_trace_detail_query;
use crate::run::{hash_opt_text64, hash_span_id64, load_cols, load_routes, ColsSidecar, RoutesSidecar};
use crate::step_pattern::CompiledStepPattern;
use crate::store::RunIo;
use crate::trace_align::{align_steps, MAX_ALIGN_CELLS};
use crate::traj_span::{ordering_outcome, span_matches_pred, step_sort_key, CompactSpanRef, LoadedRun, SpanView};

const MAX_TRAJECTORY_SCAN_SPANS: usize = 500_000;

fn validate_score_filter(f: &ScoreFilter) -> Result<()> {
    if f.cmp.is_some() != f.value.is_some() {
        return Err(KuraError::InvalidInput(
            "score_filter requires both 'cmp' and 'value' when comparing numeric scores".into(),
        ));
    }
    if let Some(v) = f.value {
        if !v.is_finite() {
            return Err(KuraError::InvalidInput(
                "score_filter value must be finite".into(),
            ));
        }
    }
    if f.key.is_none() && f.label.is_none() && f.cmp.is_none() {
        return Err(KuraError::InvalidInput(
            "score_filter must specify at least one of key, label, or cmp+value".into(),
        ));
    }
    Ok(())
}

pub(crate) fn annotation_matches_filter(a: &Annotation, f: &ScoreFilter) -> bool {
    if let Some(ref k) = f.key {
        if !a.key.eq_ignore_ascii_case(k) {
            return false;
        }
    }
    if let Some(ref lbl) = f.label {
        match a.label.as_deref() {
            Some(v) if v.eq_ignore_ascii_case(lbl) => {}
            _ => return false,
        }
    }
    if let (Some(cmp), Some(target)) = (f.cmp, f.value) {
        let Some(score) = a.score else {
            return false;
        };
        let ok = match cmp {
            ScoreCmp::Lt => score < target,
            ScoreCmp::Lte => score <= target,
            ScoreCmp::Gt => score > target,
            ScoreCmp::Gte => score >= target,
            ScoreCmp::Eq => (score - target).abs() < 1e-9,
        };
        if !ok {
            return false;
        }
    }
    true
}

fn build_ordinal_thread_indices(routes: &RoutesSidecar, n_rows: usize) -> Vec<Option<u32>> {
    let mut out = vec![None; n_rows];
    for (ti, (_, lo, hi)) in routes.threads.iter().enumerate() {
        let end = (*hi as usize).min(n_rows);
        let start = (*lo as usize).min(end);
        for slot in &mut out[start..end] {
            *slot = Some(ti as u32);
        }
    }
    out
}

/// Build an ordinal -> thread_id lookup slice from `routes.threads` (`(thread_id, lo, hi)`).
fn build_ordinal_threads(routes: &RoutesSidecar, n_rows: usize) -> Vec<&str> {
    let mut out = vec![""; n_rows];
    for (th, lo, hi) in &routes.threads {
        let end = (*hi as usize).min(n_rows);
        let start = (*lo as usize).min(end);
        for slot in &mut out[start..end] {
            *slot = th.as_str();
        }
    }
    out
}

/// Compute exact tree depths, parent indices, and true-root flags for spans within one trace.
/// ONLY spans with `parent_hash == 0` are true roots (`is_root == true, depth == 0`).
/// Spans with a non-zero `parent_hash` whose parent is missing are treated as orphans (`is_root == false, depth >= 1`).
pub(crate) fn compute_tree_depths(
    runs: &[LoadedRun],
    spans: &[CompactSpanRef],
) -> (Vec<usize>, Vec<Option<usize>>, Vec<bool>) {
    let mut hash_to_idx: HashMap<u64, usize> = HashMap::with_capacity(spans.len());
    for (i, &s) in spans.iter().enumerate() {
        let sh = s.span_hash(runs);
        if sh != 0 {
            hash_to_idx.entry(sh).or_insert(i);
        }
    }
    let is_root: Vec<bool> = spans.iter().map(|s| s.parent_hash(runs) == 0).collect();
    let parent_idx: Vec<Option<usize>> = spans
        .iter()
        .enumerate()
        .map(|(i, s)| {
            let ph = s.parent_hash(runs);
            if ph == 0 {
                None
            } else {
                hash_to_idx.get(&ph).copied().filter(|&p| p != i)
            }
        })
        .collect();

    let mut depths = vec![0usize; spans.len()];
    let mut computed = vec![false; spans.len()];
    for i in 0..spans.len() {
        if computed[i] {
            continue;
        }
        let mut chain = Vec::new();
        let mut cur = i;
        let mut seen = HashSet::new();
        let mut cycle_start: Option<usize> = None;
        let base_depth = loop {
            if computed[cur] {
                break depths[cur];
            }
            if !seen.insert(cur) {
                // Malformed cycle: every node on the cycle gets depth 1, independent of start node.
                cycle_start = chain.iter().position(|&n| n == cur);
                break 1;
            }
            chain.push(cur);
            match parent_idx[cur] {
                Some(p) => cur = p,
                None => break if is_root[cur] { 0 } else { 1 },
            }
        };
        if let Some(cs) = cycle_start {
            for &node in &chain[cs..] {
                depths[node] = 1;
                computed[node] = true;
            }
            let mut d = 2;
            for &node in chain[..cs].iter().rev() {
                depths[node] = d;
                computed[node] = true;
                d += 1;
            }
            continue;
        }
        let mut d = base_depth;
        if let Some(&top) = chain.last() {
            if parent_idx[top].is_some() && computed[parent_idx[top].unwrap()] {
                d += 1;
            }
        }
        for &node in chain.iter().rev() {
            depths[node] = d;
            computed[node] = true;
            d += 1;
        }
    }
    (depths, parent_idx, is_root)
}

/// Compute longest consecutive identical `(tool_name, tool_io_hash)` loop among tool spans.
fn max_repeat_tool_loop(runs: &[LoadedRun], sorted_spans: &[CompactSpanRef]) -> usize {
    let mut best = 0usize;
    let mut cur = 0usize;
    let mut prev: Option<(&str, u64)> = None;
    for &s in sorted_spans {
        let tn = s.tool_name(runs);
        let is_tool = s.span_type(runs).eq_ignore_ascii_case("tool") || !tn.is_empty();
        let io_h = s.tool_io_hash(runs);
        if !is_tool || tn.is_empty() || io_h == 0 {
            continue;
        }
        let key = (tn, io_h);
        if prev == Some(key) {
            cur += 1;
        } else {
            cur = 1;
            prev = Some(key);
        }
        best = best.max(cur);
    }
    best
}

/// Compute longest consecutive streak of LLM spans with strictly increasing `input_tokens`.
fn max_growing_token_streak(runs: &[LoadedRun], sorted_spans: &[CompactSpanRef]) -> usize {
    let mut best = 0usize;
    let mut cur = 0usize;
    let mut prev_tokens: Option<i32> = None;
    for &s in sorted_spans {
        let in_tok = s.input_tokens(runs);
        if !s.span_type(runs).eq_ignore_ascii_case("llm") || in_tok <= 0 {
            continue;
        }
        match prev_tokens {
            Some(pt) if in_tok > pt => cur += 1,
            _ => cur = 1,
        }
        prev_tokens = Some(in_tok);
        best = best.max(cur);
    }
    best
}

/// Rows of one trace in one run, minus superseded copies in `mask`.
pub(crate) fn live_ords(
    intervals: &[(u32, u32)],
    n_rows: usize,
    mask: Option<&roaring::RoaringBitmap>,
    run_idx: u32,
) -> Vec<CompactSpanRef> {
    let mut out = Vec::new();
    for &(lo, hi) in intervals {
        let (start, end) = ((lo as usize).min(n_rows) as u32, (hi as usize).min(n_rows) as u32);
        out.extend(
            (start..end)
                .filter(|&ord| mask.is_none_or(|m| !m.contains(ord)))
                .map(|ord| CompactSpanRef { run_idx, ord }),
        );
    }
    out
}

fn scan_limit_error() -> KuraError {
    KuraError::InvalidInput(format!(
        "trace pattern query exceeded {MAX_TRAJECTORY_SCAN_SPANS}-span scan limit; narrow window_start_ms/window_end_ms"
    ))
}

/// Execute tree-aware, sequence, loop, stuck-agent, open-trace, cost, and score trace queries (`POST /v1/traces/query`).
pub(crate) async fn execute_trace_pattern_query(
    io: &RunIo,
    manifest: &Manifest,
    annotations: &[Annotation],
    req: &TracePatternQuery,
    now_ms: i64,
) -> Result<TracePatternResponse> {
    let limit = req.limit.clamp(1, 500);
    let pager = crate::cursor::SortedPager::new(crate::cursor::CursorKind::TraceQuery, req, req.cursor.as_deref(), now_ms)?;
    // Later pages judge `open` traces against page 1's clock.
    let TraceScan { mut hits, traces_scanned, .. } = scan_trace_patterns(io, manifest, annotations, req, pager.now_ms, None).await?;
    hits.sort_by(|a, b| b.start_time_ms.cmp(&a.start_time_ms).then_with(|| a.trace_id.cmp(&b.trace_id)));
    let total_matched_traces = hits.len();
    let next_cursor = pager.page(&mut hits, limit, |h| (h.start_time_ms, h.trace_id.as_str()))?;
    Ok(TracePatternResponse { total_matched_traces, traces_scanned, hits, next_cursor })
}

/// One unpaged trace pattern scan: every matching trace plus every trace it judged.
pub(crate) struct TraceScan {
    pub(crate) hits: Vec<TracePatternHit>,
    pub(crate) traces_scanned: usize,
    /// Traces with live spans inside the window (or in `only`) that were judged, matched or not.
    pub(crate) considered: Vec<TraceId>,
}

/// Judge traces against `req` without paging. With `only`, judge exactly those traces (runs are
/// pruned by their trace Bloom filters, so the cost follows the set, not the store).
pub(crate) async fn scan_trace_patterns(
    io: &RunIo,
    manifest: &Manifest,
    annotations: &[Annotation],
    req: &TracePatternQuery,
    now_ms: i64,
    only: Option<&HashSet<TraceId>>,
) -> Result<TraceScan> {
    let dd = crate::dedup::superseded(io, manifest).await?;
    if let Some(ref sf) = req.score_filter {
        validate_score_filter(sf)?;
    }
    if let Some(mc) = req.min_total_cost_usd {
        if !mc.is_finite() {
            return Err(KuraError::InvalidInput(
                "min_total_cost_usd must be finite".into(),
            ));
        }
    }
    if let Some(ref open_rule) = req.open {
        if let Some(idle) = open_rule.idle_for_ms {
            if idle < 0 {
                return Err(KuraError::InvalidInput(
                    "open.idle_for_ms must be >= 0".into(),
                ));
            }
        }
    }
    let need_tree = req.root.is_some()
        || req.any_child.is_some()
        || req.min_depth.is_some()
        || req.min_handoff_depth.is_some()
        || req.open.is_some()
        || req.step_pattern.is_some();
    let step_pattern = req.step_pattern.as_ref().map(CompiledStepPattern::compile).transpose()?;

    if let (Some(ws), Some(we)) = (req.window_start_ms, req.window_end_ms) {
        if ws > we {
            return Err(KuraError::InvalidInput(format!(
                "window_start_ms ({ws}) must be <= window_end_ms ({we})"
            )));
        }
    }
    let eff_anns = effective_annotations(annotations);
    let mut ann_by_trace: HashMap<String, Vec<Annotation>> = HashMap::new();
    let mut ann_by_thread: HashMap<String, Vec<Annotation>> = HashMap::new();
    for a in eff_anns {
        if let Some(ref tid) = a.trace_id {
            ann_by_trace.entry(tid.clone()).or_default().push(a);
        } else if let Some(ref th) = a.thread_id {
            ann_by_thread.entry(th.clone()).or_default().push(a);
        }
    }

    let has_window = req.window_start_ms.is_some() || req.window_end_ms.is_some();
    let mut primary_runs = Vec::new();
    let mut secondary_runs = Vec::new();
    for run in &manifest.live_runs {
        if only.is_some_and(|set| !set.iter().any(|&t| run.may_contain_trace(t))) {
            continue;
        }
        let overlaps = req.window_start_ms.map_or(true, |ws| run.max_start_ms >= ws)
            && req.window_end_ms.map_or(true, |we| run.min_start_ms <= we);
        if overlaps || !has_window || only.is_some() {
            primary_runs.push(run);
        } else {
            secondary_runs.push(run);
        }
    }

    let mut loaded_runs: Vec<LoadedRun> = Vec::with_capacity(primary_runs.len());
    let mut traces: BTreeMap<TraceId, Vec<CompactSpanRef>> = BTreeMap::new();
    let mut scanned_spans = 0usize;

    // Phase 1: load overlapping runs (or all runs when no window is specified) and collect candidate traces.
    for run in primary_runs {
        let cols = load_cols(io, run).await?.ok_or_else(|| {
            KuraError::InvalidInput(
                "legacy runs require POST /v1/compact before running trace pattern queries".into(),
            )
        })?;
        if need_tree && !cols.has_tree_cols {
            return Err(KuraError::InvalidInput(
                "legacy v1 ColsSidecar runs require POST /v1/compact before running tree queries"
                    .into(),
            ));
        }
        let routes = load_routes(io, run).await?;
        let mask = dd.mask(run);
        let n_rows = cols.start_time_ms.len();
        let ord_thread_idx = build_ordinal_thread_indices(&routes, n_rows);
        let run_idx = loaded_runs.len() as u32;
        for &(tid, ref intervals) in &routes.traces {
            if only.is_some_and(|set| !set.contains(&tid)) {
                continue;
            }
            // Superseded copies are dropped first: a stale copy must neither make its trace a
            // candidate (its winner may sit outside the window) nor use up the scan budget.
            let live = live_ords(intervals, n_rows, mask, run_idx);
            if live.is_empty() {
                continue;
            }
            scanned_spans += live.len();
            if scanned_spans > MAX_TRAJECTORY_SCAN_SPANS {
                return Err(scan_limit_error());
            }
            traces.entry(tid).or_default().extend(live);
        }
        loaded_runs.push(LoadedRun {
            cols,
            routes,
            ord_thread_idx,
        });
    }

    // Phase 2: if a time window skipped older/newer runs, complete any multi-run candidate trace
    // via Bloom pruning so a trace split across runs is NEVER cut in half before or after compaction.
    if has_window && !traces.is_empty() && !secondary_runs.is_empty() {
        let candidate_tids: Vec<TraceId> = traces.keys().copied().collect();
        for run in secondary_runs {
            let matching_tids: Vec<TraceId> = candidate_tids
                .iter()
                .copied()
                .filter(|&tid| run.may_contain_trace(tid))
                .collect();
            if matching_tids.is_empty() {
                continue;
            }
            let routes = load_routes(io, run).await?;
            let mask = dd.mask(run);
            let mut present: Vec<(TraceId, Vec<(u32, u32)>)> = Vec::new();
            for tid in matching_tids {
                if let Ok(pos) = routes.traces.binary_search_by_key(&tid, |(t, _)| *t) {
                    present.push((tid, routes.traces[pos].1.clone()));
                }
            }
            if present.is_empty() {
                continue;
            }
            let cols = load_cols(io, run).await?.ok_or_else(|| {
                KuraError::InvalidInput(
                    "legacy runs require POST /v1/compact before running trace pattern queries"
                        .into(),
                )
            })?;
            if need_tree && !cols.has_tree_cols {
                return Err(KuraError::InvalidInput(
                    "legacy v1 ColsSidecar runs require POST /v1/compact before running tree queries"
                        .into(),
                ));
            }
            let n_rows = cols.start_time_ms.len();
            let ord_thread_idx = build_ordinal_thread_indices(&routes, n_rows);
            let run_idx = loaded_runs.len() as u32;
            for (tid, intervals) in present {
                let live = live_ords(&intervals, n_rows, mask, run_idx);
                scanned_spans += live.len();
                if scanned_spans > MAX_TRAJECTORY_SCAN_SPANS {
                    return Err(scan_limit_error());
                }
                traces.entry(tid).or_default().extend(live);
            }
            loaded_runs.push(LoadedRun {
                cols,
                routes,
                ord_thread_idx,
            });
        }
    }

    let traces_scanned = traces.len();
    let mut hits: Vec<TracePatternHit> = Vec::new();
    let mut considered = Vec::new();

    for (tid, mut spans) in traces {
        if spans.is_empty() {
            continue;
        }
        // Compute tree depths BEFORE sorting so same-millisecond ties order parent before child!
        let (pre_depths, _, _) = compute_tree_depths(&loaded_runs, &spans);
        let mut order: Vec<usize> = (0..spans.len()).collect();
        order.sort_by_key(|&i| step_sort_key(spans[i].start_time_ms(&loaded_runs), pre_depths[i], spans[i].span_hash(&loaded_runs)));
        spans = order.into_iter().map(|i| spans[i]).collect();

        let trace_start = spans
            .iter()
            .map(|s| s.start_time_ms(&loaded_runs))
            .min()
            .unwrap_or(0);
        let trace_end = spans
            .iter()
            .map(|s| s.start_time_ms(&loaded_runs).saturating_add(s.duration_ms(&loaded_runs)))
            .max()
            .unwrap_or(trace_start);
        if let Some(ws) = req.window_start_ms {
            if trace_end < ws {
                continue;
            }
        }
        if let Some(we) = req.window_end_ms {
            if trace_start > we {
                continue;
            }
        }
        considered.push(tid);

        if let Some(ref agent_filter) = req.agent {
            if !spans
                .iter()
                .any(|s| s.agent(&loaded_runs).eq_ignore_ascii_case(agent_filter))
            {
                continue;
            }
        }

        let (depths, parent_idx, is_root) = compute_tree_depths(&loaded_runs, &spans);
        let all_have_tree_cols = spans.iter().all(|s| s.cols(&loaded_runs).has_tree_cols);
        let has_true_root = is_root.iter().any(|&r| r);
        // Remote-parent heuristic: when an upstream gateway starts a trace (`traceparent`) and
        // never exports to Kura, a finished multi-span agent trace has exactly ONE span whose
        // parent is missing (`parent_idx == None`) and whose `[start, end]` covers every other
        // span in the trace (with 1s clock tolerance). Treat that covering local root as closed!
        let has_covering_local_root = if !has_true_root && all_have_tree_cols && spans.len() >= 2 {
            let orphans: Vec<usize> = parent_idx
                .iter()
                .enumerate()
                .filter_map(|(i, p)| p.is_none().then_some(i))
                .collect();
            if orphans.len() == 1 {
                let top = orphans[0];
                let top_start = spans[top].start_time_ms(&loaded_runs);
                let top_end = top_start.saturating_add(spans[top].duration_ms(&loaded_runs));
                top_start <= trace_start.saturating_add(1_000)
                    && top_end.saturating_add(1_000) >= trace_end
            } else {
                false
            }
        } else {
            false
        };
        let has_root = if all_have_tree_cols {
            Some(has_true_root || has_covering_local_root)
        } else {
            None
        };
        let max_depth = depths.iter().copied().max().unwrap_or(0);
        let mut max_handoff_depth: Option<usize> = None;
        for (i, &s) in spans.iter().enumerate() {
            if let Some(p) = parent_idx[i] {
                let agent_changed = !s.agent(&loaded_runs).eq_ignore_ascii_case(spans[p].agent(&loaded_runs));
                let is_subagent = s.span_type(&loaded_runs).eq_ignore_ascii_case("agent") && depths[i] >= 1;
                if agent_changed || is_subagent {
                    max_handoff_depth = Some(max_handoff_depth.map_or(depths[i], |m| m.max(depths[i])));
                }
            }
        }

        let mut reasons = Vec::new();

        // 0. Open / in-flight trace predicate (child spans arrived, root span has not ended yet)
        if let Some(ref open_rule) = req.open {
            if has_root != Some(false) {
                continue;
            }
            if let Some(idle_ms) = open_rule.idle_for_ms {
                let idle_actual = now_ms.saturating_sub(trace_end).max(0);
                if idle_actual < idle_ms {
                    continue;
                }
                reasons.push(format!("open_idle_ms={idle_actual}"));
            } else {
                reasons.push("open_trace".into());
            }
        }

        // 1. Root predicate (true root spans with parent_hash == 0; never matches orphans)
        if let Some(ref root_pred) = req.root {
            let ok = spans
                .iter()
                .enumerate()
                .any(|(i, &s)| is_root[i] && span_matches_pred(&loaded_runs, s, root_pred));
            if !ok {
                continue;
            }
            reasons.push("root_match".into());
        }

        // 2. Any child predicate (spans with parent_hash != 0)
        if let Some(ref child_pred) = req.any_child {
            let ok = spans
                .iter()
                .enumerate()
                .any(|(i, &s)| !is_root[i] && span_matches_pred(&loaded_runs, s, child_pred));
            if !ok {
                continue;
            }
            reasons.push("child_match".into());
        }

        // 3. Any-node and no-node predicates
        if let Some(ref any_pred) = req.any_node {
            if !spans.iter().any(|&s| span_matches_pred(&loaded_runs, s, any_pred)) {
                continue;
            }
            reasons.push("any_node_match".into());
        }
        if let Some(ref no_pred) = req.no_node {
            if spans.iter().any(|&s| span_matches_pred(&loaded_runs, s, no_pred)) {
                continue;
            }
        }

        // 4. Tool count rule (e.g. `search` called > 5 times)
        if let Some(ref tc) = req.tool_count {
            let count = spans
                .iter()
                .filter(|s| s.tool_name(&loaded_runs).eq_ignore_ascii_case(&tc.tool_name))
                .count();
            if let Some(min_c) = tc.min_count {
                if count < min_c {
                    continue;
                }
            }
            if let Some(max_c) = tc.max_count {
                if count > max_c {
                    continue;
                }
            }
            reasons.push(format!("tool_count({})={count}", tc.tool_name));
        }

        // 5. Tree depth & sub-agent handoff depth
        if let Some(md) = req.min_depth {
            if max_depth < md {
                continue;
            }
            reasons.push(format!("max_depth={max_depth}"));
        }
        if let Some(mhd) = req.min_handoff_depth {
            match max_handoff_depth {
                Some(d) if d >= mhd => reasons.push(format!("handoff_depth={d}")),
                _ => continue,
            }
        }

        // 6. Ordered sequence / funnel pattern (greedy chronological subsequence)
        if !req.sequence.is_empty() {
            let mut seq_idx = 0usize;
            for &s in &spans {
                if span_matches_pred(&loaded_runs, s, &req.sequence[seq_idx]) {
                    seq_idx += 1;
                    if seq_idx == req.sequence.len() {
                        break;
                    }
                }
            }
            if seq_idx < req.sequence.len() {
                continue;
            }
            reasons.push(format!("sequence({})", req.sequence.len()));
        }

        // 6b. Ordered step pattern (quantifiers, gaps, back-references, absence; see `step_pattern`)
        let step_match = match step_pattern.as_ref().map(|p| p.match_spans(&loaded_runs, &spans)) {
            Some(None) => continue,
            Some(Some(m)) => {
                reasons.push(format!("step_pattern({})", m.steps.len()));
                Some(m)
            }
            None => None,
        };

        // 7. Ordering check (`first` before `second`, or `second` WITHOUT prior `first`)
        // `within_ms` limits how long before `second` a qualifying `first` may have started.
        if let Some(ref ord_rule) = req.ordering {
            let steps = spans.iter().map(|&s| (SpanView { runs: &loaded_runs, span: s }, s.start_time_ms(&loaded_runs)));
            if ordering_outcome(steps, ord_rule).matched_step(ord_rule).is_none() {
                continue;
            }
            reasons.push(if ord_rule.must_precede { "ordering_preceded" } else { "ordering_violated" }.into());
        }

        // 8. Loop detection (same tool + same tool_io_hash repeated consecutively)
        let repeat_loop = max_repeat_tool_loop(&loaded_runs, &spans);
        if let Some(min_loop) = req.min_repeat_tool_loop {
            if repeat_loop < min_loop {
                continue;
            }
            reasons.push(format!("tool_loop={repeat_loop}"));
        }

        // 9. Stuck agent detection (strictly growing LLM input_tokens streak)
        let growing_streak = max_growing_token_streak(&loaded_runs, &spans);
        if let Some(ref stuck) = req.stuck_agent {
            if growing_streak < stuck.min_growing_steps {
                continue;
            }
            if stuck.require_no_final_ok {
                let last_ok = spans.last().map_or(false, |s| {
                    s.status(&loaded_runs).eq_ignore_ascii_case("ok")
                        && !s.span_type(&loaded_runs).eq_ignore_ascii_case("tool")
                });
                if last_ok {
                    continue;
                }
            }
            reasons.push(format!("growing_tokens={growing_streak}"));
        }

        // 10. Total trace cost threshold (e.g. "traces costing > $5")
        let total_cost_usd: f64 = spans.iter().map(|s| s.cost_usd(&loaded_runs)).sum();
        if let Some(min_cost) = req.min_total_cost_usd {
            if total_cost_usd < min_cost {
                continue;
            }
            reasons.push(format!("total_cost_usd={total_cost_usd:.4}"));
        }

        // 11. Attached annotation / score filter (trace-level OR thread-level, latest-wins!)
        let tid_str = tid.to_ulid_string();
        let root_span = spans
            .iter()
            .enumerate()
            .find(|(i, _)| is_root[*i])
            .map(|(_, &s)| s)
            .unwrap_or(spans[0]);
        let root_thread = root_span.thread_id(&loaded_runs);
        let mut trace_anns = ann_by_trace.get(&tid_str).cloned().unwrap_or_default();
        if let Some(th_anns) = ann_by_thread.get(root_thread) {
            for ta in th_anns {
                if !trace_anns.iter().any(|x| x.id == ta.id) {
                    trace_anns.push(ta.clone());
                }
            }
        }
        if let Some(ref sf) = req.score_filter {
            if !trace_anns.iter().any(|a| annotation_matches_filter(a, sf)) {
                continue;
            }
            reasons.push("score_match".into());
        }

        let total_tokens: i64 = spans
            .iter()
            .map(|s| i64::from(s.input_tokens(&loaded_runs)) + i64::from(s.output_tokens(&loaded_runs)))
            .sum();

        hits.push(TracePatternHit {
            trace_id: tid_str,
            thread_id: root_thread.to_string(),
            root_agent: root_span.agent(&loaded_runs).to_string(),
            root_status: root_span.status(&loaded_runs).to_string(),
            start_time_ms: trace_start,
            end_time_ms: trace_end,
            span_count: spans.len(),
            has_root,
            max_depth,
            max_handoff_depth,
            max_repeat_tool_loop: repeat_loop,
            max_growing_token_streak: growing_streak,
            total_tokens,
            total_cost_usd,
            matched_reasons: reasons,
            step_match,
            annotations: trace_anns,
        });
    }

    Ok(TraceScan { hits, traces_scanned, considered })
}

/// Execute session / thread frustration & swarm-label queries (`POST /v1/threads/query`) with zero Parquet reads.
pub(crate) async fn execute_thread_pattern_query(
    io: &RunIo,
    manifest: &Manifest,
    annotations: &[Annotation],
    req: &ThreadPatternQuery,
) -> Result<ThreadPatternResponse> {
    let limit = req.limit.clamp(1, 500);
    let pager = crate::cursor::SortedPager::new(crate::cursor::CursorKind::ThreadQuery, req, req.cursor.as_deref(), 0)?;
    let mut hits = scan_thread_patterns(io, manifest, annotations, req, None).await?.hits;
    hits.sort_by(|a, b| b.last_start_ms.cmp(&a.last_start_ms).then_with(|| a.thread_id.cmp(&b.thread_id)));
    let total_matched_threads = hits.len();
    let next_cursor = pager.page(&mut hits, limit, |h| (h.last_start_ms, h.thread_id.as_str()))?;
    Ok(ThreadPatternResponse { total_matched_threads, hits, next_cursor })
}

/// One unpaged thread pattern scan: matching threads plus every thread judged (in the window).
pub(crate) struct ThreadScan {
    pub(crate) hits: Vec<ThreadPatternHit>,
    pub(crate) considered: Vec<String>,
}

/// Judge threads against `req` without paging; with `only`, judge exactly those threads.
pub(crate) async fn scan_thread_patterns(
    io: &RunIo,
    manifest: &Manifest,
    annotations: &[Annotation],
    req: &ThreadPatternQuery,
    only: Option<&HashSet<String>>,
) -> Result<ThreadScan> {
    let dd = crate::dedup::superseded(io, manifest).await?;
    if let (Some(ws), Some(we)) = (req.window_start_ms, req.window_end_ms) {
        if ws > we {
            return Err(KuraError::InvalidInput(format!(
                "window_start_ms ({ws}) must be <= window_end_ms ({we})"
            )));
        }
    }
    if let Some(ref sf) = req.score_filter {
        validate_score_filter(sf)?;
    }
    let eff_anns = effective_annotations(annotations);
    let mut ann_by_thread: HashMap<String, Vec<Annotation>> = HashMap::new();
    let mut ann_by_trace: HashMap<TraceId, Vec<Annotation>> = HashMap::new();
    for a in eff_anns {
        if let Some(ref tid_s) = a.trace_id {
            if let Ok(tid) = TraceId::parse(tid_s) {
                ann_by_trace.entry(tid).or_default().push(a);
            }
        } else if let Some(ref th) = a.thread_id {
            ann_by_thread.entry(th.clone()).or_default().push(a);
        }
    }

    struct ThreadAccum {
        agent: String,
        earliest_ts: i64,
        latest_ts: i64,
        last_status: String,
        last_turn: i32,
        span_count: usize,
        total_cost_usd: f64,
        trace_ids: HashSet<TraceId>,
        prompt_turns: HashMap<u64, HashSet<(TraceId, i32)>>,
    }

    let has_window = req.window_start_ms.is_some() || req.window_end_ms.is_some();
    let mut primary_runs = Vec::new();
    let mut secondary_runs = Vec::new();
    for run in &manifest.live_runs {
        if only.is_some_and(|set| !set.iter().any(|th| run.may_contain_thread(th))) {
            continue;
        }
        let overlaps = req.window_start_ms.map_or(true, |ws| run.max_start_ms >= ws)
            && req.window_end_ms.map_or(true, |we| run.min_start_ms <= we);
        if overlaps || !has_window || only.is_some() {
            primary_runs.push(run);
        } else {
            secondary_runs.push(run);
        }
    }

    let mut threads: BTreeMap<String, ThreadAccum> = BTreeMap::new();
    let mut scanned_spans = 0usize;

    let accumulate_run = |threads: &mut BTreeMap<String, ThreadAccum>,
                          cols: &ColsSidecar,
                          routes: &RoutesSidecar,
                          mask: Option<&roaring::RoaringBitmap>,
                          filter_threads: Option<&HashSet<String>>,
                          scanned_spans: &mut usize|
     -> Result<()> {
        let n_rows = cols.start_time_ms.len();
        let ord_threads = build_ordinal_threads(routes, n_rows);
        for &(tid, ref intervals) in &routes.traces {
            for &(lo, hi) in intervals {
                let start = (lo as usize).min(n_rows);
                let end = (hi as usize).min(n_rows);
                for ord in start..end {
                    if mask.is_some_and(|m| m.contains(ord as u32)) {
                        continue;
                    }
                    let th_name = ord_threads[ord];
                    if th_name.is_empty() {
                        continue;
                    }
                    if let Some(allowed) = filter_threads {
                        if !allowed.contains(th_name) {
                            continue;
                        }
                    }
                    *scanned_spans += 1;
                    if *scanned_spans > MAX_TRAJECTORY_SCAN_SPANS {
                        return Err(KuraError::InvalidInput(format!(
                            "thread pattern query exceeded {MAX_TRAJECTORY_SCAN_SPANS}-span scan limit; narrow window_start_ms/window_end_ms"
                        )));
                    }
                    let ts = cols.start_time_ms[ord];
                    let turn = cols.turn_index[ord];
                    let agent = cols
                        .agent_dict
                        .get(cols.agent_ids[ord] as usize)
                        .map(String::as_str)
                        .unwrap_or("");
                    let status = cols
                        .status_dict
                        .get(cols.status_ids[ord] as usize)
                        .map(String::as_str)
                        .unwrap_or("ok");
                    let ph = cols.prompt_hash[ord];
                    let cost = cols.cost_usd[ord];

                    let acc = threads.entry(th_name.to_string()).or_insert_with(|| ThreadAccum {
                        agent: agent.to_string(),
                        earliest_ts: ts,
                        latest_ts: ts,
                        last_status: status.to_string(),
                        last_turn: turn,
                        span_count: 0,
                        total_cost_usd: 0.0,
                        trace_ids: HashSet::new(),
                        prompt_turns: HashMap::new(),
                    });
                    acc.span_count += 1;
                    acc.total_cost_usd += cost;
                    acc.trace_ids.insert(tid);
                    if ph != 0 {
                        acc.prompt_turns.entry(ph).or_default().insert((tid, turn));
                    }
                    if ts < acc.earliest_ts {
                        acc.earliest_ts = ts;
                        acc.agent = agent.to_string();
                    }
                    if ts > acc.latest_ts || (ts == acc.latest_ts && turn >= acc.last_turn) {
                        acc.latest_ts = ts;
                        acc.last_turn = turn;
                        acc.last_status = status.to_string();
                    }
                }
            }
        }
        Ok(())
    };

    for run in primary_runs {
        let cols = load_cols(io, run).await?.ok_or_else(|| {
            KuraError::InvalidInput(
                "legacy runs require POST /v1/compact before running thread pattern queries".into(),
            )
        })?;
        if !cols.has_tree_cols {
            return Err(KuraError::InvalidInput(
                "legacy v1 ColsSidecar runs require POST /v1/compact before running thread pattern queries"
                    .into(),
            ));
        }
        let routes = load_routes(io, run).await?;
        accumulate_run(&mut threads, &cols, &routes, dd.mask(run), only, &mut scanned_spans)?;
    }

    // Phase 2: complete multi-run candidate threads across non-overlapping runs via Bloom pruning.
    if has_window && !threads.is_empty() && !secondary_runs.is_empty() {
        let candidate_threads: HashSet<String> = threads.keys().cloned().collect();
        for run in secondary_runs {
            if !candidate_threads.iter().any(|th| run.may_contain_thread(th)) {
                continue;
            }
            let routes = load_routes(io, run).await?;
            if !routes
                .threads
                .iter()
                .any(|(th, _, _)| candidate_threads.contains(th))
            {
                continue;
            }
            let cols = load_cols(io, run).await?.ok_or_else(|| {
                KuraError::InvalidInput(
                    "legacy runs require POST /v1/compact before running thread pattern queries"
                        .into(),
                )
            })?;
            if !cols.has_tree_cols {
                return Err(KuraError::InvalidInput(
                    "legacy v1 ColsSidecar runs require POST /v1/compact before running thread pattern queries"
                        .into(),
                ));
            }
            accumulate_run(
                &mut threads,
                &cols,
                &routes,
                dd.mask(run),
                Some(&candidate_threads),
                &mut scanned_spans,
            )?;
        }
    }

    let mut hits = Vec::new();
    let mut considered = Vec::new();
    for (thread_id, acc) in threads {
        if let Some(ws) = req.window_start_ms {
            if acc.latest_ts < ws {
                continue;
            }
        }
        if let Some(we) = req.window_end_ms {
            if acc.earliest_ts > we {
                continue;
            }
        }
        considered.push(thread_id.clone());
        if let Some(ref af) = req.agent {
            if !acc.agent.eq_ignore_ascii_case(af) {
                continue;
            }
        }
        let max_rep = acc
            .prompt_turns
            .values()
            .map(HashSet::len)
            .max()
            .unwrap_or(0);
        if let Some(min_rep) = req.min_repeated_prompts {
            if max_rep < min_rep {
                continue;
            }
        }
        if let Some(want_err) = req.ended_after_error {
            let is_err = acc.last_status.eq_ignore_ascii_case("error")
                || acc.last_status.eq_ignore_ascii_case("timeout");
            if is_err != want_err {
                continue;
            }
        }
        if let Some(min_t) = req.min_traces {
            if acc.trace_ids.len() < min_t {
                continue;
            }
        }
        let mut thread_anns = ann_by_thread.get(&thread_id).cloned().unwrap_or_default();
        for tid in &acc.trace_ids {
            if let Some(t_anns) = ann_by_trace.get(tid) {
                for a in t_anns {
                    if !thread_anns.iter().any(|x| x.id == a.id) {
                        thread_anns.push(a.clone());
                    }
                }
            }
        }
        if let Some(ref sf) = req.score_filter {
            if !thread_anns.iter().any(|a| annotation_matches_filter(a, sf)) {
                continue;
            }
        }
        hits.push(ThreadPatternHit {
            thread_id,
            agent: acc.agent,
            trace_count: acc.trace_ids.len(),
            span_count: acc.span_count,
            max_repeated_prompt_count: max_rep,
            last_status: acc.last_status,
            first_start_ms: acc.earliest_ts,
            last_start_ms: acc.latest_ts,
            total_cost_usd: acc.total_cost_usd,
            annotations: thread_anns,
        });
    }

    Ok(ThreadScan { hits, considered })
}

fn spans_to_steps(spans: Vec<Span>) -> Vec<TraceStepSummary> {
    let mut id_to_idx: HashMap<SpanId, usize> = HashMap::with_capacity(spans.len());
    for (i, s) in spans.iter().enumerate() {
        id_to_idx.entry(s.span_id).or_insert(i);
    }
    let mut depths = vec![0usize; spans.len()];
    let mut computed = vec![false; spans.len()];
    for i in 0..spans.len() {
        if computed[i] {
            continue;
        }
        let mut chain = Vec::new();
        let mut cur = i;
        let mut seen = HashSet::new();
        let mut cycle_start: Option<usize> = None;
        let base_depth = loop {
            if computed[cur] {
                break depths[cur];
            }
            if !seen.insert(cur) {
                cycle_start = chain.iter().position(|&n| n == cur);
                break 1;
            }
            chain.push(cur);
            match spans[cur]
                .parent_span_id
                .and_then(|pid| id_to_idx.get(&pid).copied())
                .filter(|&p| p != cur)
            {
                Some(p) => cur = p,
                None => break if spans[cur].parent_span_id.is_none() { 0 } else { 1 },
            }
        };
        if let Some(cs) = cycle_start {
            for &node in &chain[cs..] {
                depths[node] = 1;
                computed[node] = true;
            }
            let mut d = 2;
            for &node in chain[..cs].iter().rev() {
                depths[node] = d;
                computed[node] = true;
                d += 1;
            }
            continue;
        }
        let mut d = base_depth;
        if let Some(&top) = chain.last() {
            if let Some(p) = spans[top]
                .parent_span_id
                .and_then(|pid| id_to_idx.get(&pid).copied())
                .filter(|&p| p != top)
            {
                if computed[p] {
                    d += 1;
                }
            }
        }
        for &node in chain.iter().rev() {
            depths[node] = d;
            computed[node] = true;
            d += 1;
        }
    }
    let mut order: Vec<usize> = (0..spans.len()).collect();
    order.sort_by_key(|&i| step_sort_key(spans[i].start_time_ms, depths[i], hash_span_id64(spans[i].span_id)));
    let mut indexed: Vec<Option<Span>> = spans.into_iter().map(Some).collect();
    order
        .into_iter()
        .enumerate()
        .map(|(step_index, orig_idx)| {
            let s = indexed[orig_idx].take().unwrap();
            TraceStepSummary {
                step_index,
                span_id: s.span_id.to_ulid_string(),
                agent: s.agent,
                name: s.name,
                span_type: s.span_type,
                tool_name: s.tool_name,
                status: s.status,
                model: s.model,
                duration_ms: s.end_time_ms.saturating_sub(s.start_time_ms),
                input_tokens: s.input_tokens,
                output_tokens: s.output_tokens,
                cost_usd: s.cost_usd,
                tool_io_hash: hash_opt_text64(s.tool_io_text.as_deref()),
            }
        })
        .collect()
}

/// Compare two run trajectories step-by-step (`POST /v1/traces/diff`).
pub(crate) async fn execute_trace_diff(
    io: &RunIo,
    manifest: &Manifest,
    req: &TraceDiffRequest,
) -> Result<TraceDiffResponse> {
    let tid_a = TraceId::parse(&req.trace_a)?;
    let tid_b = TraceId::parse(&req.trace_b)?;
    let spans_a = execute_trace_detail_query(io, manifest, tid_a).await?;
    let spans_b = execute_trace_detail_query(io, manifest, tid_b).await?;
    if spans_a.is_empty() {
        return Err(KuraError::InvalidInput(format!(
            "trace_a '{}' not found",
            req.trace_a
        )));
    }
    if spans_b.is_empty() {
        return Err(KuraError::InvalidInput(format!(
            "trace_b '{}' not found",
            req.trace_b
        )));
    }

    let dur_a: i64 = spans_a
        .iter()
        .map(|s| s.end_time_ms)
        .max()
        .unwrap_or(0)
        .saturating_sub(spans_a.iter().map(|s| s.start_time_ms).min().unwrap_or(0));
    let dur_b: i64 = spans_b
        .iter()
        .map(|s| s.end_time_ms)
        .max()
        .unwrap_or(0)
        .saturating_sub(spans_b.iter().map(|s| s.start_time_ms).min().unwrap_or(0));

    let in_a: i64 = spans_a.iter().map(|s| i64::from(s.input_tokens)).sum();
    let in_b: i64 = spans_b.iter().map(|s| i64::from(s.input_tokens)).sum();
    let out_a: i64 = spans_a.iter().map(|s| i64::from(s.output_tokens)).sum();
    let out_b: i64 = spans_b.iter().map(|s| i64::from(s.output_tokens)).sum();
    let cost_a: f64 = spans_a.iter().map(|s| s.cost_usd).sum();
    let cost_b: f64 = spans_b.iter().map(|s| s.cost_usd).sum();

    let (prompts_a, prompts_b) = if req.align {
        let prompt_hashes = |spans: &[Span]| -> HashMap<String, u64> {
            spans
                .iter()
                .map(|s| (s.span_id.to_ulid_string(), hash_opt_text64(s.prompt.as_deref())))
                .collect()
        };
        (prompt_hashes(&spans_a), prompt_hashes(&spans_b))
    } else {
        (HashMap::new(), HashMap::new())
    };
    let steps_a = spans_to_steps(spans_a);
    let steps_b = spans_to_steps(spans_b);
    let alignment = req.align.then(|| {
        let in_step_order = |steps: &[TraceStepSummary], by_id: &HashMap<String, u64>| -> Vec<u64> {
            steps.iter().map(|s| by_id.get(&s.span_id).copied().unwrap_or(0)).collect()
        };
        let (pa, pb) = (in_step_order(&steps_a, &prompts_a), in_step_order(&steps_b, &prompts_b));
        align_steps(&steps_a, &pa, &steps_b, &pb, MAX_ALIGN_CELLS)
    });

    let tool_sequence_a: Vec<String> = steps_a
        .iter()
        .filter_map(|s| s.tool_name.clone())
        .collect();
    let tool_sequence_b: Vec<String> = steps_b
        .iter()
        .filter_map(|s| s.tool_name.clone())
        .collect();
    let set_a: HashSet<&str> = tool_sequence_a.iter().map(String::as_str).collect();
    let set_b: HashSet<&str> = tool_sequence_b.iter().map(String::as_str).collect();
    let mut tools_added: Vec<String> = set_b
        .difference(&set_a)
        .map(|s| (*s).to_string())
        .collect();
    let mut tools_removed: Vec<String> = set_a
        .difference(&set_b)
        .map(|s| (*s).to_string())
        .collect();
    tools_added.sort();
    tools_removed.sort();

    let mut first_divergence_step = None;
    let mut divergence_reason = None;
    let shared = steps_a.len().min(steps_b.len());
    for i in 0..shared {
        let a = &steps_a[i];
        let b = &steps_b[i];
        if a.span_type != b.span_type || a.tool_name != b.tool_name || a.name != b.name {
            first_divergence_step = Some(i);
            divergence_reason = Some(format!(
                "step {i}: action changed from {}/{:?} ({}) to {}/{:?} ({})",
                a.span_type, a.tool_name, a.name, b.span_type, b.tool_name, b.name
            ));
            break;
        }
        if a.status != b.status {
            first_divergence_step = Some(i);
            divergence_reason = Some(format!(
                "step {i}: status changed from '{}' to '{}'",
                a.status, b.status
            ));
            break;
        }
        if a.tool_io_hash != b.tool_io_hash {
            first_divergence_step = Some(i);
            divergence_reason = Some(format!(
                "step {i}: tool I/O payload diverged on {:?}",
                a.tool_name
            ));
            break;
        }
    }
    if first_divergence_step.is_none() && steps_a.len() != steps_b.len() {
        first_divergence_step = Some(shared);
        divergence_reason = Some(format!(
            "trace lengths differ ({} steps vs {} steps)",
            steps_a.len(),
            steps_b.len()
        ));
    }

    Ok(TraceDiffResponse {
        trace_a: tid_a.to_ulid_string(),
        trace_b: tid_b.to_ulid_string(),
        first_divergence_step,
        divergence_reason,
        tool_sequence_a,
        tool_sequence_b,
        tools_added,
        tools_removed,
        delta_spans: (steps_b.len() as i64) - (steps_a.len() as i64),
        delta_duration_ms: dur_b - dur_a,
        delta_input_tokens: in_b - in_a,
        delta_output_tokens: out_b - out_a,
        delta_cost_usd: cost_b - cost_a,
        steps_a,
        steps_b,
        alignment,
    })
}
