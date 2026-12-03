//! Trace variants (`POST /v1/traces/variants`, MCP `kura_trace_variants`).
//!
//! Groups traces by the order of their steps ("variant analysis" in process mining) so a caller
//! sees the common paths and the rare ones without guessing what to look for first.
//!
//! **How one trace becomes a sequence.**
//! 1. Its live spans (superseded copies of repeated spans removed, see `dedup.rs`) are put in the
//!    shared step order (`traj_span::step_sort_key`): `start_time_ms`, then tree depth, then
//!    `span_hash`, the same order `POST /v1/traces/diff` and step patterns use.
//! 2. Each span gives one step: its `tool_name`, `span_type` or `name` (`sequence_by`). Spans with
//!    an empty value are not steps (with `tool_name`, only tool calls count).
//! 3. `rename_rules` rewrite each step; the first rule that matches the whole value wins, and a
//!    rule whose `replace` is `""` drops the step.
//! 4. With `collapse_repeats`, a run of two or more identical consecutive steps `A, A, A` becomes
//!    the single step `A+` (one `A` stays `A`).
//! 5. Rows group traces by their first `max_steps` steps; `truncated` marks traces that had more.
//!
//! **Selection.** Without `q` or a window every trace is selected. Otherwise a trace is selected
//! when at least one of its live spans matches `q` (same grammar as `POST /v1/search`) and starts
//! inside `[window_start_ms, window_end_ms]`; the whole trace is then read from every run.
//!
//! **Zero payload reads.** Everything after selection comes from the `routes` and `cols` sidecars;
//! only verifying a `q` phrase can touch Parquet text columns.

use std::collections::{BTreeMap, HashMap, HashSet};

use serde::{Deserialize, Serialize};

use crate::aggregate::is_error_status;
use crate::catalog::Manifest;
use crate::dedup::{superseded, Superseded};
use crate::engine::Kura;
use crate::model::{KuraError, Result, TraceId};
use crate::paged_search::ExactQuery;
use crate::run::{load_cols, load_routes, ColsSidecar, RunRef};
use crate::search::parse_query;
use crate::store::RunIo;
use crate::traj_span::{step_sort_key, CompactSpanRef, LoadedRun};
use crate::trajectory::{compute_tree_depths, live_ords};

pub(crate) const DEFAULT_MAX_STEPS: usize = 30;
pub(crate) const MAX_MAX_STEPS: usize = 200;
const DEFAULT_LIMIT: usize = 20;
const MAX_LIMIT: usize = 1_000;
const DEFAULT_EXAMPLES: usize = 3;
const MAX_EXAMPLES: usize = 20;
const DEFAULT_DEVIATION_LIMIT: usize = 50;
const MAX_DEVIATION_LIMIT: usize = 1_000;
const MAX_RENAME_RULES: usize = 64;
const MAX_RULE_BYTES: usize = 256;
const MAX_REFERENCE_STEPS: usize = 1_000;
const MAX_SCAN_SPANS: usize = 1_000_000;
const MAX_TRACES: usize = 250_000;

/// Which span field names a step.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SequenceBy {
    #[default]
    ToolName,
    SpanType,
    Name,
}

impl SequenceBy {
    fn as_str(self) -> &'static str {
        match self {
            Self::ToolName => "tool_name",
            Self::SpanType => "span_type",
            Self::Name => "name",
        }
    }
}

/// How a rename rule's `pattern` is compared with the whole step value (case-sensitive).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RenameMatch {
    /// The value equals `pattern`.
    #[default]
    Exact,
    /// The value starts with `pattern`.
    Prefix,
    /// `pattern` with `*` (any run of characters, also none) and `?` (exactly one character).
    Glob,
}

/// One name-cleaning rule: a step whose value matches `pattern` becomes `replace` (`""` drops it).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RenameRule {
    #[serde(default, rename = "match")]
    pub kind: RenameMatch,
    pub pattern: String,
    pub replace: String,
}

/// Request body for `POST /v1/traces/variants` and MCP `kura_trace_variants`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TraceVariantsRequest {
    /// Optional search expression: only traces with a matching span are selected.
    #[serde(default)]
    pub q: Option<String>,
    #[serde(default)]
    pub window_start_ms: Option<i64>,
    #[serde(default)]
    pub window_end_ms: Option<i64>,
    #[serde(default, alias = "by")]
    pub sequence_by: SequenceBy,
    #[serde(default)]
    pub collapse_repeats: bool,
    /// Steps kept per sequence (default 30, at most 200).
    #[serde(default)]
    pub max_steps: Option<usize>,
    /// Variant rows returned (default 20, at most 1000), most common first.
    #[serde(default)]
    pub limit: Option<usize>,
    /// Example trace ids per row (default 3, at most 20), newest first.
    #[serde(default)]
    pub examples: Option<usize>,
    #[serde(default)]
    pub rename_rules: Vec<RenameRule>,
    /// Compare every selected trace with this sequence (taken as final steps, verbatim).
    #[serde(default)]
    pub reference_sequence: Option<Vec<String>>,
    /// Compare every selected trace with this trace's sequence (built like any other).
    #[serde(default)]
    pub reference_trace_id: Option<String>,
    /// Deviating traces returned (default 50, at most 1000).
    #[serde(default)]
    pub deviation_limit: Option<usize>,
}

/// One group of traces that share a step sequence.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TraceVariantRow {
    pub sequence: Vec<String>,
    /// The traces had more than `max_steps` steps; `sequence` is their common first `max_steps`.
    pub truncated: bool,
    pub trace_count: u64,
    /// `trace_count / total_traces`.
    pub share: f64,
    /// Traces with at least one span whose status is `error` or `timeout`.
    pub error_count: u64,
    pub error_rate: f64,
    /// Median trace duration (first span start to last span end).
    pub p50_duration_ms: i64,
    /// Mean of each trace's summed `cost_usd`.
    pub avg_cost_usd: f64,
    pub example_trace_ids: Vec<String>,
}

/// Where one selected trace first stops following the reference.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct VariantDeviation {
    pub trace_id: String,
    /// Index of the first differing step (equals the shorter length when one ends early).
    pub divergence_index: usize,
    /// `different_step`, `missing_step` (the trace ended first), or `extra_step` (the reference
    /// ended first).
    pub kind: String,
    /// Reference step at `divergence_index` (absent for `extra_step`).
    pub expected: Option<String>,
    /// Trace step at `divergence_index` (absent for `missing_step`).
    pub actual: Option<String>,
    /// Length of the trace's whole sequence (not cut at `max_steps`).
    pub steps: usize,
    pub error: bool,
    pub duration_ms: i64,
    pub cost_usd: f64,
}

/// Deviations of the selected traces from a reference sequence.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct VariantReference {
    pub sequence: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_id: Option<String>,
    pub matching_traces: u64,
    pub deviating_traces: u64,
    /// Ordered by `divergence_index`, then `trace_id`.
    pub deviations: Vec<VariantDeviation>,
    pub deviations_truncated: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TraceVariantsResponse {
    pub sequence_by: String,
    pub collapse_repeats: bool,
    pub max_steps: usize,
    /// Selected traces; `trace_count` sums to this over all variants.
    pub total_traces: u64,
    pub distinct_variants: u64,
    /// Ordered by `trace_count` (descending), then `sequence`, then `truncated`.
    pub variants: Vec<TraceVariantRow>,
    /// Variants and traces left out by `limit`.
    pub other_variants: u64,
    pub other_traces: u64,
    pub spans_scanned: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reference: Option<VariantReference>,
}

/// `*`/`?` wildcard match of the whole `text` (greedy with one backtrack point, O(n*m) worst case).
pub(crate) fn glob_match(pattern: &str, text: &str) -> bool {
    let (p, t): (Vec<char>, Vec<char>) = (pattern.chars().collect(), text.chars().collect());
    let (mut pi, mut ti) = (0usize, 0usize);
    let mut star: Option<(usize, usize)> = None;
    while ti < t.len() {
        if pi < p.len() && (p[pi] == '?' || (p[pi] != '*' && p[pi] == t[ti])) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star = Some((pi, ti));
            pi += 1;
        } else if let Some((sp, st)) = star {
            pi = sp + 1;
            ti = st + 1;
            star = Some((sp, st + 1));
        } else {
            return false;
        }
    }
    p[pi..].iter().all(|&c| c == '*')
}

/// The step value after `rules` (first match wins); `None` when the step is dropped.
pub(crate) fn apply_rename<'a>(rules: &'a [RenameRule], value: &'a str) -> Option<&'a str> {
    let hit = rules.iter().find(|r| match r.kind {
        RenameMatch::Exact => value == r.pattern,
        RenameMatch::Prefix => value.starts_with(r.pattern.as_str()),
        RenameMatch::Glob => glob_match(&r.pattern, value),
    });
    match hit {
        Some(r) if r.replace.is_empty() => None,
        Some(r) => Some(r.replace.as_str()),
        None => Some(value),
    }
}

/// Raw step values (already in step order) -> the trace's whole sequence (steps 2-4 above).
pub(crate) fn build_sequence<'a>(raw: impl IntoIterator<Item = &'a str>, rules: &[RenameRule], collapse: bool) -> Vec<String> {
    let renamed = raw.into_iter().filter(|v| !v.is_empty()).filter_map(|v| apply_rename(rules, v));
    if !collapse {
        return renamed.map(str::to_owned).collect();
    }
    let mut runs: Vec<(&str, usize)> = Vec::new();
    for v in renamed {
        match runs.last_mut() {
            Some((last, n)) if *last == v => *n += 1,
            _ => runs.push((v, 1)),
        }
    }
    runs.into_iter().map(|(v, n)| if n > 1 { format!("{v}+") } else { v.to_owned() }).collect()
}

/// First index where `seq` and `reference` differ: `(index, kind)`; `None` when they are equal.
pub(crate) fn first_divergence(seq: &[String], reference: &[String]) -> Option<(usize, &'static str)> {
    let shared = seq.len().min(reference.len());
    if let Some(i) = (0..shared).find(|&i| seq[i] != reference[i]) {
        return Some((i, "different_step"));
    }
    match seq.len().cmp(&reference.len()) {
        std::cmp::Ordering::Less => Some((shared, "missing_step")),
        std::cmp::Ordering::Greater => Some((shared, "extra_step")),
        std::cmp::Ordering::Equal => None,
    }
}

/// Everything the response needs about one selected trace.
#[derive(Clone, Debug)]
pub(crate) struct TraceFacts {
    pub trace_id: TraceId,
    pub start_ms: i64,
    pub duration_ms: i64,
    pub error: bool,
    pub cost_usd: f64,
    /// The whole sequence (renamed and collapsed, never cut at `max_steps`).
    pub sequence: Vec<String>,
}

/// Request limits after defaults and bounds.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Limits {
    pub max_steps: usize,
    pub limit: usize,
    pub examples: usize,
    pub deviation_limit: usize,
}

impl Limits {
    pub(crate) fn from_request(req: &TraceVariantsRequest) -> Self {
        Self {
            max_steps: req.max_steps.unwrap_or(DEFAULT_MAX_STEPS).clamp(1, MAX_MAX_STEPS),
            limit: req.limit.unwrap_or(DEFAULT_LIMIT).clamp(1, MAX_LIMIT),
            examples: req.examples.unwrap_or(DEFAULT_EXAMPLES).min(MAX_EXAMPLES),
            deviation_limit: req.deviation_limit.unwrap_or(DEFAULT_DEVIATION_LIMIT).min(MAX_DEVIATION_LIMIT),
        }
    }
}

#[derive(Default)]
struct VariantAccum {
    trace_count: u64,
    error_count: u64,
    durations: Vec<i64>,
    cost_sum: f64,
    /// `(start_ms, trace_id)` of every member; the newest `examples` are reported.
    members: Vec<(i64, TraceId)>,
}

/// Group `traces` into variant rows and compare them with `reference` (`(sequence, trace_id)`).
/// `traces` must be sorted by `trace_id` so float sums do not depend on storage layout.
pub(crate) fn summarize(
    traces: &[TraceFacts],
    req: &TraceVariantsRequest,
    lim: Limits,
    reference: Option<(Vec<String>, Option<String>)>,
    spans_scanned: u64,
) -> TraceVariantsResponse {
    let total = traces.len() as u64;
    let mut groups: HashMap<(&[String], bool), VariantAccum> = HashMap::new();
    for t in traces {
        let cut = t.sequence.len().min(lim.max_steps);
        let acc = groups.entry((&t.sequence[..cut], t.sequence.len() > cut)).or_default();
        acc.trace_count += 1;
        acc.error_count += u64::from(t.error);
        acc.durations.push(t.duration_ms);
        acc.cost_sum += t.cost_usd;
        acc.members.push((t.start_ms, t.trace_id));
    }
    let mut rows: Vec<TraceVariantRow> = groups
        .into_iter()
        .map(|((seq, truncated), mut acc)| {
            acc.durations.sort_unstable();
            acc.members.sort_unstable_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)));
            let n = acc.trace_count as f64;
            TraceVariantRow {
                sequence: seq.to_vec(),
                truncated,
                trace_count: acc.trace_count,
                share: if total == 0 { 0.0 } else { n / total as f64 },
                error_count: acc.error_count,
                error_rate: acc.error_count as f64 / n,
                p50_duration_ms: crate::aggregate_util::percentile_sorted(&acc.durations, 0.5),
                avg_cost_usd: acc.cost_sum / n,
                example_trace_ids: acc.members.iter().take(lim.examples).map(|(_, t)| t.to_ulid_string()).collect(),
            }
        })
        .collect();
    rows.sort_by(|a, b| {
        b.trace_count.cmp(&a.trace_count).then_with(|| a.sequence.cmp(&b.sequence)).then(a.truncated.cmp(&b.truncated))
    });
    let distinct = rows.len() as u64;
    let other_traces: u64 = rows.iter().skip(lim.limit).map(|r| r.trace_count).sum();
    rows.truncate(lim.limit);

    let reference = reference.map(|(sequence, trace_id)| {
        let mut devs: Vec<VariantDeviation> = traces
            .iter()
            .filter_map(|t| {
                let (i, kind) = first_divergence(&t.sequence, &sequence)?;
                Some(VariantDeviation {
                    trace_id: t.trace_id.to_ulid_string(),
                    divergence_index: i,
                    kind: kind.into(),
                    expected: sequence.get(i).cloned(),
                    actual: t.sequence.get(i).cloned(),
                    steps: t.sequence.len(),
                    error: t.error,
                    duration_ms: t.duration_ms,
                    cost_usd: t.cost_usd,
                })
            })
            .collect();
        devs.sort_by(|a, b| a.divergence_index.cmp(&b.divergence_index).then_with(|| a.trace_id.cmp(&b.trace_id)));
        let deviating = devs.len() as u64;
        let truncated = devs.len() > lim.deviation_limit;
        devs.truncate(lim.deviation_limit);
        VariantReference {
            sequence,
            trace_id,
            matching_traces: total - deviating,
            deviating_traces: deviating,
            deviations: devs,
            deviations_truncated: truncated,
        }
    });

    TraceVariantsResponse {
        sequence_by: req.sequence_by.as_str().into(),
        collapse_repeats: req.collapse_repeats,
        max_steps: lim.max_steps,
        total_traces: total,
        distinct_variants: distinct,
        other_variants: distinct - rows.len() as u64,
        other_traces,
        variants: rows,
        spans_scanned,
        reference,
    }
}

fn validate(req: &TraceVariantsRequest) -> Result<()> {
    let bad = |m: String| Err(KuraError::InvalidInput(m));
    if let (Some(ws), Some(we)) = (req.window_start_ms, req.window_end_ms) {
        if ws > we {
            return bad(format!("window_start_ms ({ws}) must be <= window_end_ms ({we})"));
        }
    }
    if req.reference_sequence.is_some() && req.reference_trace_id.is_some() {
        return bad("pass at most one of reference_sequence and reference_trace_id".into());
    }
    if req.rename_rules.len() > MAX_RENAME_RULES {
        return bad(format!("rename_rules accepts at most {MAX_RENAME_RULES} rules"));
    }
    for r in &req.rename_rules {
        if r.pattern.is_empty() || r.pattern.len() > MAX_RULE_BYTES || r.replace.len() > MAX_RULE_BYTES {
            return bad(format!("rename rule pattern must be 1..={MAX_RULE_BYTES} bytes and replace at most {MAX_RULE_BYTES} bytes"));
        }
    }
    if let Some(ref seq) = req.reference_sequence {
        if seq.len() > MAX_REFERENCE_STEPS || seq.iter().any(|s| s.len() > MAX_RULE_BYTES) {
            return bad(format!("reference_sequence accepts at most {MAX_REFERENCE_STEPS} steps of at most {MAX_RULE_BYTES} bytes"));
        }
    }
    Ok(())
}

fn legacy_error() -> KuraError {
    KuraError::InvalidInput("legacy runs require POST /v1/compact before running trace variants".into())
}

/// `cols` with tree columns (needed for the step order's depth key).
async fn tree_cols(io: &RunIo, run: &RunRef) -> Result<std::sync::Arc<ColsSidecar>> {
    match load_cols(io, run).await? {
        Some(c) if c.has_tree_cols => Ok(c),
        _ => Err(legacy_error()),
    }
}

/// Live spans of whole traces, gathered across runs.
#[derive(Default)]
pub(crate) struct Gathered {
    pub runs: Vec<LoadedRun>,
    pub traces: BTreeMap<TraceId, Vec<CompactSpanRef>>,
    pub spans_scanned: usize,
}

/// Add every live span of the traces in `want` (every trace when `None`) found in `runs`.
async fn gather(io: &RunIo, runs: &[&RunRef], dd: &Superseded, want: Option<&HashSet<TraceId>>, out: &mut Gathered) -> Result<()> {
    for run in runs {
        let routes = load_routes(io, run).await?;
        let picked: Vec<(TraceId, &[(u32, u32)])> = routes
            .traces
            .iter()
            .filter(|(t, _)| want.is_none_or(|w| w.contains(t)))
            .map(|(t, iv)| (*t, iv.as_slice()))
            .collect();
        if picked.is_empty() {
            continue;
        }
        let cols = tree_cols(io, run).await?;
        let n_rows = cols.start_time_ms.len();
        let run_idx = out.runs.len() as u32;
        for (tid, intervals) in picked {
            let live = live_ords(intervals, n_rows, dd.mask(run), run_idx);
            if live.is_empty() {
                continue;
            }
            out.spans_scanned += live.len();
            if out.spans_scanned > MAX_SCAN_SPANS {
                return Err(KuraError::InvalidInput(format!(
                    "trace variants exceeded the {MAX_SCAN_SPANS}-span scan limit; narrow window_start_ms/window_end_ms or q"
                )));
            }
            if !out.traces.contains_key(&tid) && out.traces.len() >= MAX_TRACES {
                return Err(KuraError::InvalidInput(format!(
                    "trace variants selected more than {MAX_TRACES} traces; narrow window_start_ms/window_end_ms or q"
                )));
            }
            out.traces.entry(tid).or_default().extend(live);
        }
        out.runs.push(LoadedRun { cols, routes: routes.clone(), ord_thread_idx: Vec::new() });
    }
    Ok(())
}

/// Traces with a live span that matches `q` and starts inside the window; `None` = no filter.
async fn select_traces(io: &RunIo, manifest: &Manifest, req: &TraceVariantsRequest, dd: &Superseded, now_ms: i64) -> Result<Option<HashSet<TraceId>>> {
    let q = req.q.as_deref().map(str::trim).filter(|q| !q.is_empty());
    if q.is_none() && req.window_start_ms.is_none() && req.window_end_ms.is_none() {
        return Ok(None);
    }
    let exact = match q {
        Some(q) => Some(ExactQuery::new(io, manifest, parse_query(q, now_ms)?, false).await?),
        None => None,
    };
    let (ws, we) = (req.window_start_ms.unwrap_or(i64::MIN), req.window_end_ms.unwrap_or(i64::MAX));
    let mut selected = HashSet::new();
    let mut verified = 0u64;
    for run in &manifest.live_runs {
        if run.max_start_ms < ws || run.min_start_ms > we || exact.as_ref().is_some_and(|e| !e.may_match_run(run)) {
            continue;
        }
        let routes = load_routes(io, run).await?;
        let cols = tree_cols(io, run).await?;
        let matched = match exact {
            Some(ref e) => e.eval_run(io, run, None, &mut verified).await?.matched,
            None => {
                let mut all = roaring::RoaringBitmap::new();
                all.insert_range(0..cols.start_time_ms.len() as u32);
                dd.strip(run, &mut all);
                all
            }
        };
        for (tid, intervals) in &routes.traces {
            let hit = intervals.iter().any(|&(lo, hi)| {
                matched.range(lo..hi).any(|o| cols.start_time_ms.get(o as usize).is_some_and(|&s| s >= ws && s <= we))
            });
            if hit {
                if !selected.contains(tid) && selected.len() >= MAX_TRACES {
                    return Err(KuraError::InvalidInput(format!(
                        "trace variants selected more than {MAX_TRACES} traces; narrow window_start_ms/window_end_ms or q"
                    )));
                }
                selected.insert(*tid);
            }
        }
    }
    Ok(Some(selected))
}

/// One trace's facts from its gathered spans.
fn trace_facts(runs: &[LoadedRun], tid: TraceId, spans: &[CompactSpanRef], req: &TraceVariantsRequest) -> TraceFacts {
    let (depths, _, _) = compute_tree_depths(runs, spans);
    let mut order: Vec<usize> = (0..spans.len()).collect();
    order.sort_by_key(|&i| step_sort_key(spans[i].start_time_ms(runs), depths[i], spans[i].span_hash(runs)));
    let step_value = |s: CompactSpanRef| match req.sequence_by {
        SequenceBy::ToolName => s.tool_name(runs),
        SequenceBy::SpanType => s.span_type(runs),
        SequenceBy::Name => s.name(runs),
    };
    let sequence = build_sequence(order.iter().map(|&i| step_value(spans[i])), &req.rename_rules, req.collapse_repeats);
    let start_ms = spans.iter().map(|s| s.start_time_ms(runs)).min().unwrap_or(0);
    let end_ms = spans.iter().map(|s| s.start_time_ms(runs).saturating_add(s.duration_ms(runs).max(0))).max().unwrap_or(start_ms);
    // Summed in step order so the total does not depend on which run a span sits in.
    let cost_usd = order.iter().map(|&i| spans[i].cost_usd(runs)).filter(|c| c.is_finite()).sum();
    TraceFacts {
        trace_id: tid,
        start_ms,
        duration_ms: end_ms.saturating_sub(start_ms),
        error: spans.iter().any(|s| is_error_status(s.status(runs))),
        cost_usd,
        sequence,
    }
}

/// Evaluate a variants request against one pinned manifest.
pub(crate) async fn execute_trace_variants(io: &RunIo, manifest: &Manifest, req: &TraceVariantsRequest, now_ms: i64) -> Result<TraceVariantsResponse> {
    validate(req)?;
    let lim = Limits::from_request(req);
    let ref_tid = req.reference_trace_id.as_deref().map(TraceId::parse).transpose()?;
    let dd = superseded(io, manifest).await?;
    let selected = select_traces(io, manifest, req, &dd, now_ms).await?;
    let runs: Vec<&RunRef> = match selected {
        Some(ref s) => manifest.live_runs.iter().filter(|r| s.iter().any(|&t| r.may_contain_trace(t))).collect(),
        None => manifest.live_runs.iter().collect(),
    };
    let mut g = Gathered::default();
    gather(io, &runs, &dd, selected.as_ref(), &mut g).await?;
    let traces: Vec<TraceFacts> = g.traces.iter().map(|(&tid, spans)| trace_facts(&g.runs, tid, spans, req)).collect();

    let reference = match (ref_tid, &req.reference_sequence) {
        (Some(tid), _) => {
            let seq = match traces.binary_search_by_key(&tid, |t| t.trace_id) {
                Ok(i) => traces[i].sequence.clone(),
                Err(_) => {
                    let mut rg = Gathered::default();
                    let ref_runs: Vec<&RunRef> = manifest.live_runs.iter().filter(|r| r.may_contain_trace(tid)).collect();
                    gather(io, &ref_runs, &dd, Some(&HashSet::from([tid])), &mut rg).await?;
                    let spans = rg.traces.get(&tid).ok_or_else(|| {
                        KuraError::InvalidInput(format!("reference_trace_id '{}' not found", tid.to_ulid_string()))
                    })?;
                    trace_facts(&rg.runs, tid, spans, req).sequence
                }
            };
            Some((seq, Some(tid.to_ulid_string())))
        }
        (None, Some(seq)) => Some((seq.clone(), None)),
        (None, None) => None,
    };
    Ok(summarize(&traces, req, lim, reference, g.spans_scanned as u64))
}

impl Kura {
    /// Group traces by step order (`POST /v1/traces/variants`), guarded like every read query.
    pub async fn trace_variants(&self, req: &TraceVariantsRequest) -> Result<TraceVariantsResponse> {
        self.run_guarded_query(async {
            let snap = self.catalog.pin();
            execute_trace_variants(&self.io, &snap, req, self.catalog.now_ms()).await
        })
        .await
    }
}
