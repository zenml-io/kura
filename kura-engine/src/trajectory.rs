//! Wave 5A: Agent-native tree, sequence/trajectory, session frustration, and trajectory diff queries.
//!
//! All tree, loop, stuck-agent, and session queries operate exclusively on cached `RoutesSidecar` +
//! `ColsSidecar` v2 (`KRCL2`) + `Annotation` logs with ZERO Parquet payload reads.

use std::collections::{BTreeMap, HashMap, HashSet};

use crate::catalog::Manifest;
use crate::model::{
    Annotation, KuraError, Result, ScoreCmp, ScoreFilter, Span, SpanPredicate, ThreadPatternHit,
    ThreadPatternQuery, ThreadPatternResponse, TraceDiffRequest, TraceDiffResponse, TraceId,
    TracePatternHit, TracePatternQuery, TracePatternResponse, TraceStepSummary,
};
use crate::query::execute_trace_detail_query;
use crate::run::{hash_opt_text64, load_cols, load_routes, ColsSidecar};
use crate::store::RunIo;

#[derive(Clone, Debug)]
struct LightSpan {
    thread_id: String,
    agent: String,
    status: String,
    span_type: String,
    tool_name: String,
    model: String,
    name: String,
    start_time_ms: i64,
    duration_ms: i64,
    input_tokens: i32,
    output_tokens: i32,
    cost_usd: f64,
    tool_io_hash: u64,
    span_hash: u64,
    parent_hash: u64,
}

fn span_matches_pred(s: &LightSpan, p: &SpanPredicate) -> bool {
    if let Some(ref a) = p.agent {
        if !s.agent.eq_ignore_ascii_case(a) {
            return false;
        }
    }
    if let Some(ref st) = p.status {
        if !s.status.eq_ignore_ascii_case(st) {
            return false;
        }
    }
    if let Some(ref ty) = p.span_type {
        if !s.span_type.eq_ignore_ascii_case(ty) {
            return false;
        }
    }
    if let Some(ref tn) = p.tool_name {
        if !s.tool_name.eq_ignore_ascii_case(tn) {
            return false;
        }
    }
    if let Some(ref m) = p.model {
        if !s.model.eq_ignore_ascii_case(m) {
            return false;
        }
    }
    if let Some(ref nm) = p.name {
        if !s.name.eq_ignore_ascii_case(nm) {
            return false;
        }
    }
    if let Some(min_d) = p.min_duration_ms {
        if s.duration_ms < min_d {
            return false;
        }
    }
    if let Some(min_t) = p.min_input_tokens {
        if s.input_tokens < min_t {
            return false;
        }
    }
    if let Some(min_c) = p.min_cost_usd {
        if s.cost_usd < min_c {
            return false;
        }
    }
    true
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

fn light_span_from_cols(cols: &ColsSidecar, ord: usize, thread_id: &str) -> LightSpan {
    let agent = cols
        .agent_dict
        .get(cols.agent_ids[ord] as usize)
        .cloned()
        .unwrap_or_default();
    let status = cols
        .status_dict
        .get(cols.status_ids[ord] as usize)
        .cloned()
        .unwrap_or_default();
    let span_type = cols
        .span_type_dict
        .get(cols.span_type_ids[ord] as usize)
        .cloned()
        .unwrap_or_default();
    let tool_name = cols
        .tool_dict
        .get(cols.tool_ids[ord] as usize)
        .cloned()
        .unwrap_or_default();
    let model = cols
        .model_dict
        .get(cols.model_ids[ord] as usize)
        .cloned()
        .unwrap_or_default();
    let name = cols
        .name_dict
        .get(cols.name_ids[ord] as usize)
        .cloned()
        .unwrap_or_default();

    LightSpan {
        thread_id: thread_id.to_string(),
        agent,
        status,
        span_type,
        tool_name,
        model,
        name,
        start_time_ms: cols.start_time_ms[ord],
        duration_ms: cols.duration_ms[ord],
        input_tokens: cols.input_tokens[ord],
        output_tokens: cols.output_tokens[ord],
        cost_usd: cols.cost_usd[ord],
        tool_io_hash: cols.tool_io_hash[ord],
        span_hash: cols.span_hash[ord],
        parent_hash: cols.parent_hash[ord],
    }
}

/// Build an ordinal -> thread_id lookup slice from `routes.threads` (`(thread_id, lo, hi)`).
fn build_ordinal_threads(routes: &crate::run::RoutesSidecar, n_rows: usize) -> Vec<&str> {
    let mut out = vec![""; n_rows];
    for (th, lo, hi) in &routes.threads {
        let start = (*lo as usize).min(n_rows);
        let end = (*hi as usize).min(n_rows);
        for slot in &mut out[start..end] {
            *slot = th.as_str();
        }
    }
    out
}

/// Compute exact tree depths and parent indices for spans within one trace.
/// Guards against malformed parent cycles cleanly.
fn compute_tree_depths(spans: &[LightSpan]) -> (Vec<usize>, Vec<Option<usize>>) {
    let mut hash_to_idx: HashMap<u64, usize> = HashMap::with_capacity(spans.len());
    for (i, s) in spans.iter().enumerate() {
        if s.span_hash != 0 {
            hash_to_idx.entry(s.span_hash).or_insert(i);
        }
    }
    let parent_idx: Vec<Option<usize>> = spans
        .iter()
        .enumerate()
        .map(|(i, s)| {
            if s.parent_hash == 0 {
                None
            } else {
                hash_to_idx
                    .get(&s.parent_hash)
                    .copied()
                    .filter(|&p| p != i)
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
        let base_depth = loop {
            if computed[cur] {
                break depths[cur];
            }
            if !seen.insert(cur) {
                // Malformed cycle: break cleanly at depth 0.
                break 0;
            }
            chain.push(cur);
            match parent_idx[cur] {
                Some(p) => cur = p,
                None => break 0,
            }
        };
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
    (depths, parent_idx)
}

/// Compute longest consecutive identical `(tool_name, tool_io_hash)` loop among tool spans.
fn max_repeat_tool_loop(sorted_spans: &[LightSpan]) -> usize {
    let mut best = 0usize;
    let mut cur = 0usize;
    let mut prev: Option<(&str, u64)> = None;
    for s in sorted_spans {
        let is_tool = s.span_type.eq_ignore_ascii_case("tool") || !s.tool_name.is_empty();
        if !is_tool || s.tool_name.is_empty() || s.tool_io_hash == 0 {
            continue;
        }
        let key = (s.tool_name.as_str(), s.tool_io_hash);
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
fn max_growing_token_streak(sorted_spans: &[LightSpan]) -> usize {
    let mut best = 0usize;
    let mut cur = 0usize;
    let mut prev_tokens: Option<i32> = None;
    for s in sorted_spans {
        if !s.span_type.eq_ignore_ascii_case("llm") && s.input_tokens <= 0 {
            continue;
        }
        if s.input_tokens <= 0 {
            continue;
        }
        match prev_tokens {
            Some(pt) if s.input_tokens > pt => cur += 1,
            _ => cur = 1,
        }
        prev_tokens = Some(s.input_tokens);
        best = best.max(cur);
    }
    best
}

/// Execute tree-aware, sequence, loop, stuck-agent, and score trace queries (`POST /v1/traces/query`).
pub(crate) async fn execute_trace_pattern_query(
    io: &RunIo,
    manifest: &Manifest,
    annotations: &[Annotation],
    req: &TracePatternQuery,
) -> Result<TracePatternResponse> {
    let limit = req.limit.clamp(1, 500);
    let need_tree = req.root.is_some()
        || req.any_child.is_some()
        || req.min_depth.is_some()
        || req.min_handoff_depth.is_some();

    let mut ann_by_trace: HashMap<String, Vec<Annotation>> = HashMap::new();
    for a in annotations {
        ann_by_trace
            .entry(a.trace_id.clone())
            .or_default()
            .push(a.clone());
    }

    let mut traces: BTreeMap<TraceId, Vec<LightSpan>> = BTreeMap::new();
    for run in &manifest.live_runs {
        if let Some(ws) = req.window_start_ms {
            if run.max_start_ms < ws {
                continue;
            }
        }
        if let Some(we) = req.window_end_ms {
            if run.min_start_ms > we {
                continue;
            }
        }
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
        let n_rows = cols.start_time_ms.len();
        let ord_threads = build_ordinal_threads(&routes, n_rows);

        for &(tid, ref intervals) in &routes.traces {
            let entry = traces.entry(tid).or_default();
            for &(lo, hi) in intervals {
                let start = (lo as usize).min(n_rows);
                let end = (hi as usize).min(n_rows);
                for ord in start..end {
                    entry.push(light_span_from_cols(&cols, ord, ord_threads[ord]));
                }
            }
        }
    }

    let traces_scanned = traces.len();
    let mut hits: Vec<TracePatternHit> = Vec::new();

    for (tid, mut spans) in traces {
        if spans.is_empty() {
            continue;
        }
        spans.sort_by(|a, b| {
            a.start_time_ms
                .cmp(&b.start_time_ms)
                .then_with(|| a.span_hash.cmp(&b.span_hash))
        });

        let trace_start = spans.iter().map(|s| s.start_time_ms).min().unwrap_or(0);
        let trace_end = spans
            .iter()
            .map(|s| s.start_time_ms.saturating_add(s.duration_ms))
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

        if let Some(ref agent_filter) = req.agent {
            if !spans
                .iter()
                .any(|s| s.agent.eq_ignore_ascii_case(agent_filter))
            {
                continue;
            }
        }

        let (depths, parent_idx) = compute_tree_depths(&spans);
        let max_depth = depths.iter().copied().max().unwrap_or(0);
        let mut max_handoff_depth: Option<usize> = None;
        for (i, s) in spans.iter().enumerate() {
            if let Some(p) = parent_idx[i] {
                let agent_changed = !s.agent.eq_ignore_ascii_case(&spans[p].agent);
                let is_subagent = s.span_type.eq_ignore_ascii_case("agent") && depths[i] >= 1;
                if agent_changed || is_subagent {
                    max_handoff_depth = Some(max_handoff_depth.map_or(depths[i], |m| m.max(depths[i])));
                }
            }
        }

        let mut reasons = Vec::new();

        // 1. Root predicate (spans with depth == 0)
        if let Some(ref root_pred) = req.root {
            let ok = spans
                .iter()
                .enumerate()
                .any(|(i, s)| depths[i] == 0 && span_matches_pred(s, root_pred));
            if !ok {
                continue;
            }
            reasons.push("root_match".into());
        }

        // 2. Any child predicate (spans with depth >= 1)
        if let Some(ref child_pred) = req.any_child {
            let ok = spans
                .iter()
                .enumerate()
                .any(|(i, s)| depths[i] >= 1 && span_matches_pred(s, child_pred));
            if !ok {
                continue;
            }
            reasons.push("child_match".into());
        }

        // 3. Any-node and no-node predicates
        if let Some(ref any_pred) = req.any_node {
            if !spans.iter().any(|s| span_matches_pred(s, any_pred)) {
                continue;
            }
            reasons.push("any_node_match".into());
        }
        if let Some(ref no_pred) = req.no_node {
            if spans.iter().any(|s| span_matches_pred(s, no_pred)) {
                continue;
            }
        }

        // 4. Tool count rule (e.g. `search` called > 5 times)
        if let Some(ref tc) = req.tool_count {
            let count = spans
                .iter()
                .filter(|s| s.tool_name.eq_ignore_ascii_case(&tc.tool_name))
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
            for s in &spans {
                if span_matches_pred(s, &req.sequence[seq_idx]) {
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

        // 7. Ordering check (`first` before `second`, or `second` WITHOUT prior `first`)
        if let Some(ref ord_rule) = req.ordering {
            let first_pos = spans.iter().position(|s| span_matches_pred(s, &ord_rule.first));
            let second_positions: Vec<usize> = spans
                .iter()
                .enumerate()
                .filter(|(_, s)| span_matches_pred(s, &ord_rule.second))
                .map(|(i, _)| i)
                .collect();
            if ord_rule.must_precede {
                let ok = match first_pos {
                    Some(fp) => second_positions.iter().any(|&sp| sp > fp),
                    None => false,
                };
                if !ok {
                    continue;
                }
                reasons.push("ordering_preceded".into());
            } else {
                // Violation mode: `second` occurred without any earlier `first`!
                let violated = second_positions
                    .iter()
                    .any(|&sp| first_pos.map_or(true, |fp| fp >= sp));
                if !violated {
                    continue;
                }
                reasons.push("ordering_violated".into());
            }
        }

        // 8. Loop detection (same tool + same tool_io_hash repeated consecutively)
        let repeat_loop = max_repeat_tool_loop(&spans);
        if let Some(min_loop) = req.min_repeat_tool_loop {
            if repeat_loop < min_loop {
                continue;
            }
            reasons.push(format!("tool_loop={repeat_loop}"));
        }

        // 9. Stuck agent detection (strictly growing LLM input_tokens streak)
        let growing_streak = max_growing_token_streak(&spans);
        if let Some(ref stuck) = req.stuck_agent {
            if growing_streak < stuck.min_growing_steps {
                continue;
            }
            if stuck.require_no_final_ok {
                let last_ok = spans
                    .last()
                    .map_or(false, |s| s.status.eq_ignore_ascii_case("ok") && !s.span_type.eq_ignore_ascii_case("tool"));
                if last_ok {
                    continue;
                }
            }
            reasons.push(format!("growing_tokens={growing_streak}"));
        }

        // 10. Attached annotation / score filter (Wave 5B integration!)
        let tid_str = tid.to_ulid_string();
        let trace_anns = ann_by_trace.get(&tid_str).cloned().unwrap_or_default();
        if let Some(ref sf) = req.score_filter {
            if !trace_anns.iter().any(|a| annotation_matches_filter(a, sf)) {
                continue;
            }
            reasons.push("score_match".into());
        }

        let root_span = spans
            .iter()
            .enumerate()
            .find(|(i, _)| depths[*i] == 0)
            .map(|(_, s)| s)
            .unwrap_or(&spans[0]);
        let total_tokens: i64 = spans
            .iter()
            .map(|s| i64::from(s.input_tokens) + i64::from(s.output_tokens))
            .sum();
        let total_cost_usd: f64 = spans.iter().map(|s| s.cost_usd).sum();

        hits.push(TracePatternHit {
            trace_id: tid_str,
            thread_id: root_span.thread_id.clone(),
            root_agent: root_span.agent.clone(),
            root_status: root_span.status.clone(),
            start_time_ms: trace_start,
            end_time_ms: trace_end,
            span_count: spans.len(),
            max_depth,
            max_handoff_depth,
            max_repeat_tool_loop: repeat_loop,
            max_growing_token_streak: growing_streak,
            total_tokens,
            total_cost_usd,
            matched_reasons: reasons,
            annotations: trace_anns,
        });
    }

    hits.sort_by(|a, b| {
        b.start_time_ms
            .cmp(&a.start_time_ms)
            .then_with(|| a.trace_id.cmp(&b.trace_id))
    });
    let total_matched_traces = hits.len();
    hits.truncate(limit);

    Ok(TracePatternResponse {
        total_matched_traces,
        traces_scanned,
        hits,
    })
}

/// Execute session / thread frustration queries (`POST /v1/threads/query`) with zero Parquet reads.
pub(crate) async fn execute_thread_pattern_query(
    io: &RunIo,
    manifest: &Manifest,
    req: &ThreadPatternQuery,
) -> Result<ThreadPatternResponse> {
    let limit = req.limit.clamp(1, 500);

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

    let mut threads: BTreeMap<String, ThreadAccum> = BTreeMap::new();

    for run in &manifest.live_runs {
        if let Some(ws) = req.window_start_ms {
            if run.max_start_ms < ws {
                continue;
            }
        }
        if let Some(we) = req.window_end_ms {
            if run.min_start_ms > we {
                continue;
            }
        }
        let cols = load_cols(io, run).await?.ok_or_else(|| {
            KuraError::InvalidInput(
                "legacy runs require POST /v1/compact before running thread pattern queries".into(),
            )
        })?;
        let routes = load_routes(io, run).await?;
        let n_rows = cols.start_time_ms.len();
        let ord_threads = build_ordinal_threads(&routes, n_rows);

        for &(tid, ref intervals) in &routes.traces {
            for &(lo, hi) in intervals {
                let start = (lo as usize).min(n_rows);
                let end = (hi as usize).min(n_rows);
                for ord in start..end {
                    let th_name = ord_threads[ord];
                    if th_name.is_empty() {
                        continue;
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
    }

    let mut hits = Vec::new();
    for (thread_id, acc) in threads {
        if let Some(ref af) = req.agent {
            if !acc.agent.eq_ignore_ascii_case(af) {
                continue;
            }
        }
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
        });
    }

    hits.sort_by(|a, b| {
        b.last_start_ms
            .cmp(&a.last_start_ms)
            .then_with(|| a.thread_id.cmp(&b.thread_id))
    });
    let total_matched_threads = hits.len();
    hits.truncate(limit);

    Ok(ThreadPatternResponse {
        total_matched_threads,
        hits,
    })
}

fn spans_to_steps(mut spans: Vec<Span>) -> Vec<TraceStepSummary> {
    spans.sort_by(|a, b| {
        a.start_time_ms
            .cmp(&b.start_time_ms)
            .then_with(|| a.span_id.cmp(&b.span_id))
    });
    spans
        .into_iter()
        .enumerate()
        .map(|(i, s)| TraceStepSummary {
            step_index: i,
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

    let steps_a = spans_to_steps(spans_a);
    let steps_b = spans_to_steps(spans_b);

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
    })
}
