//! Judging saved rules: one rule over a set of traces (or threads), the verdict annotations it
//! writes, dry-run, and backfill.
//!
//! **Exactness.** A rule's pattern is judged by the same scan that answers `POST /v1/traces/query`
//! (`trajectory::scan_trace_patterns`), restricted to the traces being judged, so a saved rule
//! and a one-off query can never disagree. `q` scoping uses the exact search evaluator
//! (`paged_search::ExactQuery`). Both skip superseded copies of repeated spans.
//!
//! **Verdict.** For every in-scope trace: `violation` when (`match_means: violation` and the
//! pattern matched) or (`match_means: pass` and it did not); otherwise `pass`. The annotation is
//! `key: "rule:<name>"`, `source: "kura-rule"`, `label: "pass" | "violation"`, `score: 0 | 1`
//! (so `score_keys` in `POST /v1/aggregate` gives the violation rate), and a comment that names
//! the rule version and, where one exists, the step and span id that broke the rule. The span id
//! goes in the comment, never in `span_id`: annotation identity is `(target, key, source)`, and
//! a span-level target would stop a later `pass` from replacing an older `violation`.
//!
//! **Repeat safety.** A verdict is written only when the effective annotation for that target
//! and rule differs in label or comment, and every batch carries an idempotency key derived from
//! its content plus the `id` of each target's current verdict. The comment is a pure function of
//! the rule version and the trace's live spans, so judging the same rule version on the same spans
//! twice writes nothing the second time. Including the current verdict's `id` matters for a trace
//! that goes `pass -> violation -> pass`: the second `pass` has the same content as the first, but
//! the `violation` in between has a new `id`, so the key differs and the write is not mistaken for
//! a retry of the first one. A retry before the commit still sees the same `id` and the same key.
//!
//! **Concurrent writers.** `write_verdicts` holds `Kura::rule_verdict_lock` from reading the
//! current verdicts to committing the new ones, so two overlapping evaluations (the watcher and a
//! backfill) cannot both see a verdict missing and both write it. Under the same lock it re-reads
//! `rules/CURRENT` and drops verdicts from a rule version that is no longer the saved one, so a
//! slow `v1` backfill can never replace a `v2` verdict written while it ran.

use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;

use serde::{Deserialize, Serialize};

use crate::catalog::{effective_annotations, Manifest};
use crate::engine::Kura;
use crate::model::{Annotation, AnnotationInput, KuraError, Result, Span, SpanPredicate, ThreadPatternQuery, TraceId, TracePatternHit, TracePatternQuery};
use crate::paged_search::ExactQuery;
use crate::rules::{rule_from_spec, MatchMeans, RuleSpec, SavedRule, VERDICT_SOURCE};
use crate::run::{hash_span_id64, load_routes, RunRef};
use crate::rules::RulesDoc;
use crate::store::RunIo;
use crate::traj_span::{ordering_outcome, pred_matches, StepAttrs};
use crate::trajectory::{scan_thread_patterns, scan_trace_patterns};

const ANNOTATION_BATCH: usize = 1_000;
const DEFAULT_DRY_RUN_LIMIT: usize = 100;
const MAX_DRY_RUN_LIMIT: usize = 1_000;
const DEFAULT_BACKFILL_TRACES: usize = 2_000;
const MAX_BACKFILL_TRACES: usize = 20_000;
const PAGE: usize = 500;

/// Which traces or threads one judgement covers.
#[derive(Clone, Copy)]
pub(crate) enum Scope<'a> {
    Traces(&'a HashSet<TraceId>),
    Threads(&'a HashSet<String>),
    /// Everything with live spans in `[start, end]` (dry-run).
    Window(Option<i64>, Option<i64>),
}

/// One rule's verdict on one trace or thread.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RuleVerdict {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_id: Option<String>,
    /// `pass` or `violation`.
    pub verdict: String,
    /// Whether the pattern itself matched (before `match_means` turns it into a verdict).
    pub matched: bool,
    /// 0-based step (trace order) of the span that broke the rule, when there is one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub span_id: Option<String>,
    /// The annotation comment this verdict writes.
    pub comment: String,
}

impl RuleVerdict {
    pub fn is_violation(&self) -> bool {
        self.verdict == "violation"
    }
}

/// Raw outcome before a witness is looked up.
struct Judged {
    trace: Option<TraceId>,
    thread: Option<String>,
    matched: bool,
    hit: Option<TracePatternHit>,
}

/// Traces and threads with at least one live span matching `q` (restricted by `only_*` Bloom
/// pruning when given; the result may still hold ids outside those sets).
async fn q_scope(
    io: &RunIo,
    manifest: &Manifest,
    q: &str,
    now_ms: i64,
    only_traces: Option<&HashSet<TraceId>>,
    only_threads: Option<&HashSet<String>>,
) -> Result<(HashSet<TraceId>, HashSet<String>)> {
    let exact = ExactQuery::new(io, manifest, crate::search::parse_query(q, now_ms)?, false).await?;
    let (mut traces, mut threads) = (HashSet::new(), HashSet::new());
    let mut verified = 0u64;
    let in_bounds = |r: &RunRef| {
        only_traces.is_none_or(|s| s.iter().any(|&t| r.may_contain_trace(t)))
            && only_threads.is_none_or(|s| s.iter().any(|t| r.may_contain_thread(t)))
    };
    let blooms = match only_traces.is_some() || only_threads.is_some() {
        true => crate::bloom_load::load_blooms(io, manifest.live_runs.iter().filter(|r| in_bounds(r))).await,
        false => Default::default(),
    };
    for run in &manifest.live_runs {
        if only_traces.is_some_and(|s| !s.iter().any(|&t| blooms.may_contain_trace(run, t)))
            || only_threads.is_some_and(|s| !s.iter().any(|t| blooms.may_contain_thread(run, t)))
        {
            continue;
        }
        let rm = exact.eval_run(io, run, None, &mut verified).await?;
        if rm.matched.is_empty() {
            continue;
        }
        let routes = match rm.routes {
            Some(r) => r,
            None => load_routes(io, run).await?,
        };
        let hit = |lo: u32, hi: u32| lo < hi && rm.matched.range_cardinality(lo..hi) > 0;
        for (tid, intervals) in &routes.traces {
            if intervals.iter().any(|&(lo, hi)| hit(lo, hi)) {
                traces.insert(*tid);
            }
        }
        for (th, lo, hi) in &routes.threads {
            if hit(*lo, *hi) {
                threads.insert(th.clone());
            }
        }
    }
    Ok((traces, threads))
}

/// Judge `rule` over `scope` against one pinned snapshot. Returns one entry per in-scope target
/// with live spans, sorted by id.
async fn judge(io: &RunIo, manifest: &Manifest, anns: &[Annotation], rule: &SavedRule, scope: Scope<'_>, now_ms: i64) -> Result<Vec<Judged>> {
    if let Some(ref pattern) = rule.traces {
        let mut req = pattern.clone();
        let only: Option<HashSet<TraceId>> = match scope {
            Scope::Traces(set) => Some(set.clone()),
            Scope::Window(s, e) => {
                (req.window_start_ms, req.window_end_ms) = (s, e);
                None
            }
            Scope::Threads(_) => return Err(KuraError::Internal("trace rule judged over threads".into())),
        };
        let in_scope = match rule.q {
            Some(ref q) => Some(q_scope(io, manifest, q, now_ms, only.as_ref(), None).await?.0),
            None => None,
        };
        let only = match (only, &in_scope) {
            (Some(set), Some(sc)) => Some(set.intersection(sc).copied().collect()),
            (only, _) => only,
        };
        let scan = scan_trace_patterns(io, manifest, anns, &req, now_ms, only.as_ref()).await?;
        let mut hits: HashMap<String, TracePatternHit> = scan.hits.into_iter().map(|h| (h.trace_id.clone(), h)).collect();
        let mut out: Vec<Judged> = scan
            .considered
            .into_iter()
            .filter(|t| in_scope.as_ref().is_none_or(|sc| sc.contains(t)))
            .map(|t| {
                let hit = hits.remove(&t.to_ulid_string());
                Judged { trace: Some(t), thread: None, matched: hit.is_some(), hit }
            })
            .collect();
        out.sort_by_key(|j| j.trace);
        return Ok(out);
    }
    let pattern = rule.threads.as_ref().ok_or_else(|| KuraError::Internal("rule without a pattern".into()))?;
    let mut req = pattern.clone();
    let only: Option<HashSet<String>> = match scope {
        Scope::Threads(set) => Some(set.clone()),
        Scope::Window(s, e) => {
            (req.window_start_ms, req.window_end_ms) = (s, e);
            None
        }
        Scope::Traces(_) => return Err(KuraError::Internal("thread rule judged over traces".into())),
    };
    let in_scope = match rule.q {
        Some(ref q) => Some(q_scope(io, manifest, q, now_ms, None, only.as_ref()).await?.1),
        None => None,
    };
    let only = match (only, &in_scope) {
        (Some(set), Some(sc)) => Some(set.intersection(sc).cloned().collect()),
        (only, _) => only,
    };
    let scan = scan_thread_patterns(io, manifest, anns, &req, only.as_ref()).await?;
    let matched: HashSet<String> = scan.hits.into_iter().map(|h| h.thread_id).collect();
    let mut out: Vec<Judged> = scan
        .considered
        .into_iter()
        .filter(|t| in_scope.as_ref().is_none_or(|sc| sc.contains(t)))
        .map(|t| Judged { matched: matched.contains(&t), trace: None, thread: Some(t), hit: None })
        .collect();
    out.sort_by(|a, b| a.thread.cmp(&b.thread));
    Ok(out)
}

impl StepAttrs for Span {
    fn agent(&self) -> &str {
        &self.agent
    }
    fn status(&self) -> &str {
        &self.status
    }
    fn span_type(&self) -> &str {
        &self.span_type
    }
    fn tool_name(&self) -> &str {
        self.tool_name.as_deref().unwrap_or("")
    }
    fn model(&self) -> &str {
        self.model.as_deref().unwrap_or("")
    }
    fn name(&self) -> &str {
        &self.name
    }
    fn duration_ms(&self) -> i64 {
        self.end_time_ms.saturating_sub(self.start_time_ms)
    }
    fn input_tokens(&self) -> i32 {
        self.input_tokens
    }
    fn cost_usd(&self) -> f64 {
        self.cost_usd
    }
    fn tool_io_hash(&self) -> u64 {
        crate::run::hash_opt_text64(self.tool_io_text.as_deref())
    }
}

/// Put a trace's spans in the trajectory step order: start time, then tree depth (parents before
/// children), then span hash.
fn step_order(mut spans: Vec<Span>) -> Vec<Span> {
    let by_id: HashMap<u128, usize> = spans.iter().enumerate().map(|(i, s)| (s.span_id.0, i)).collect();
    let depth = |i: usize| {
        let (mut d, mut cur) = (0usize, i);
        while let Some(p) = spans[cur].parent_span_id {
            match by_id.get(&p.0) {
                Some(&pi) if pi != cur && d < spans.len() => (d, cur) = (d + 1, pi),
                _ => return d + 1, // orphan: its parent is missing, so it sits one below a root
            }
        }
        d
    };
    let mut keyed: Vec<((i64, usize, u64), usize)> = (0..spans.len()).map(|i| ((spans[i].start_time_ms, depth(i), hash_span_id64(spans[i].span_id)), i)).collect();
    keyed.sort_unstable();
    let mut slots: Vec<Option<Span>> = spans.drain(..).map(Some).collect();
    keyed.into_iter().filter_map(|(_, i)| slots[i].take()).collect()
}

fn describe(p: &SpanPredicate) -> String {
    let fields = [("agent", &p.agent), ("status", &p.status), ("span_type", &p.span_type), ("tool_name", &p.tool_name), ("model", &p.model), ("name", &p.name)];
    let parts: Vec<String> = fields.iter().filter_map(|(k, v)| v.as_ref().map(|v| format!("{k}={v}"))).collect();
    if parts.is_empty() { "any span".into() } else { parts.join(",") }
}

/// The step that explains a verdict, and why. `None` when the pattern has no single culprit.
fn witness(pattern: &TracePatternQuery, matched: bool, hit: Option<&TracePatternHit>, steps: &[Span]) -> (Option<usize>, String) {
    let first = |p: &SpanPredicate| steps.iter().position(|s| pred_matches(s, p));
    let first_child = |p: &SpanPredicate| steps.iter().position(|s| s.parent_span_id.is_some() && pred_matches(s, p));
    let within = |o: &crate::model::OrderingRule| o.within_ms.map(|w| format!(" within {w} ms")).unwrap_or_default();
    if matched {
        if let Some(ref o) = pattern.ordering {
            let out = ordering_outcome(steps.iter().map(|s| (s, s.start_time_ms)), o);
            let why = if o.must_precede { "after" } else { "without an earlier" };
            return (out.matched_step(o), format!("ordering: {} {why} {}{}", describe(&o.second), describe(&o.first), within(o)));
        }
        if let Some(last) = hit.and_then(|h| h.step_match.as_ref()).and_then(|m| m.steps.last()) {
            let hash = u64::from_str_radix(&last.span_hash, 16).ok();
            return (steps.iter().position(|s| Some(hash_span_id64(s.span_id)) == hash), "step_pattern matched".into());
        }
        if let Some(ref p) = pattern.any_child {
            // A child is any span with a parent (an orphan counts too), as in `POST /v1/traces/query`.
            let root = pattern.root.as_ref().map(|r| format!("root {} with ", describe(r))).unwrap_or_default();
            return (first_child(p), format!("any_child: {root}child {}", describe(p)));
        }
        if let Some(ref p) = pattern.any_node {
            return (first(p), format!("any_node: {} present", describe(p)));
        }
        let reasons: Vec<&str> = hit.map(|h| h.matched_reasons.iter().map(|r| r.split(['=', '(']).next().unwrap_or("")).collect()).unwrap_or_default();
        return (None, if reasons.is_empty() { "pattern matched".into() } else { format!("pattern matched: {}", reasons.join(", ")) });
    }
    if let Some(ref p) = pattern.no_node {
        if let Some(i) = first(p) {
            return (Some(i), format!("no_node: {} present", describe(p)));
        }
    }
    if let Some(ref p) = pattern.any_node {
        if first(p).is_none() {
            return (None, format!("any_node: no {} span", describe(p)));
        }
    }
    if let Some(ref p) = pattern.any_child {
        if first_child(p).is_none() {
            return (None, format!("any_child: no {} child span", describe(p)));
        }
    }
    if let Some(ref o) = pattern.ordering {
        let out = ordering_outcome(steps.iter().map(|s| (s, s.start_time_ms)), o);
        if o.must_precede && out.preceded.is_none() {
            return (out.unpreceded, format!("ordering: {} without an earlier {}{}", describe(&o.second), describe(&o.first), within(o)));
        }
    }
    (None, "pattern did not match".into())
}

fn comment(rule: &SavedRule, verdict: &str, step: Option<usize>, span: Option<&str>, why: &str) -> String {
    let mut c = format!("v{} {verdict}: {why}", rule.version);
    if let (Some(step), Some(span)) = (step, span) {
        let _ = write!(c, " (step {step}, span {span})");
    }
    c.truncate(c.floor_char_boundary(4_000));
    c
}

/// Turn raw judgements into verdicts, looking up the culprit step for violations when `explain`.
async fn finish(io: &RunIo, manifest: &Manifest, rule: &SavedRule, judged: Vec<Judged>, explain: bool) -> Result<Vec<RuleVerdict>> {
    let mut out = Vec::with_capacity(judged.len());
    for j in judged {
        let violation = j.matched == (rule.match_means == MatchMeans::Violation);
        let verdict = if violation { "violation" } else { "pass" };
        let (mut step, mut span_id, mut why) = (None, None, if j.matched { "pattern matched".to_string() } else { "pattern did not match".to_string() });
        if let (Some(tid), Some(pattern)) = (j.trace, rule.traces.as_ref()) {
            if violation && explain {
                let steps = step_order(crate::trace_load::execute_trace_detail_query(io, manifest, tid).await?);
                let (s, w) = witness(pattern, j.matched, j.hit.as_ref(), &steps);
                step = s;
                span_id = s.and_then(|i| steps.get(i)).map(|sp| sp.span_id.to_ulid_string());
                why = w;
            }
        }
        if !violation && j.matched {
            why = "pattern matched".into();
        }
        out.push(RuleVerdict {
            trace_id: j.trace.map(|t| t.to_ulid_string()),
            thread_id: j.thread,
            verdict: verdict.into(),
            matched: j.matched,
            comment: comment(rule, verdict, step, span_id.as_deref(), &why),
            step,
            span_id,
        });
    }
    Ok(out)
}

/// `POST /v1/rules/dry-run` body: a saved rule by `name`, or an unsaved `rule`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuleDryRunRequest {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub rule: Option<RuleSpec>,
    #[serde(default)]
    pub window_start_ms: Option<i64>,
    #[serde(default)]
    pub window_end_ms: Option<i64>,
    /// Maximum verdicts returned (default 100, max 1000). Counts always cover every target.
    #[serde(default)]
    pub limit: Option<usize>,
    /// Also return `pass` verdicts (by default only violations are listed).
    #[serde(default)]
    pub include_passes: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RuleDryRunResponse {
    pub rule: String,
    pub version: u64,
    pub judged: usize,
    pub violations: usize,
    pub passes: usize,
    pub verdicts: Vec<RuleVerdict>,
    pub truncated: bool,
}

/// `POST /v1/rules/{name}/backfill` body.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RuleBackfillRequest {
    #[serde(default)]
    pub window_start_ms: Option<i64>,
    #[serde(default)]
    pub window_end_ms: Option<i64>,
    /// `next_cursor` from the previous call (same window) to continue.
    #[serde(default)]
    pub cursor: Option<String>,
    /// Traces (or threads) judged in this call (default 2000, max 20000).
    #[serde(default)]
    pub max_targets: Option<usize>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RuleBackfillResponse {
    pub rule: String,
    pub version: u64,
    pub judged: usize,
    pub violations: usize,
    pub passes: usize,
    /// Verdict annotations written (unchanged verdicts are skipped).
    pub written: usize,
    /// Pass back as `cursor` to continue; absent when every target in the window was judged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// Whether `thread_id` can be a verdict's target as it is: `add_annotations` rejects a blank id
/// or one over 256 bytes and trims spaces (which would point the verdict at another thread). One
/// bad id must not fail a whole watcher tick again and again, so such threads get no verdict.
pub(crate) fn valid_thread_target(thread_id: &str) -> bool {
    !thread_id.is_empty() && thread_id.len() <= 256 && thread_id.trim() == thread_id
}

/// Stable idempotency key for one verdict batch: each item's content plus the `id` of the verdict
/// it replaces (`""` when there was none). A retry before the commit gives the same key; the same
/// content written again after an intervening verdict (`pass -> violation -> pass`) does not.
fn batch_key(inputs: &[(String, AnnotationInput)]) -> String {
    let mut h = blake3::Hasher::new();
    for (prev_id, i) in inputs {
        for part in [Some(prev_id.as_str()), i.trace_id.as_deref(), i.thread_id.as_deref(), Some(i.key.as_str()), i.label.as_deref(), i.comment.as_deref()] {
            h.update(part.unwrap_or("").as_bytes());
            h.update(&[0]);
        }
    }
    format!("kura-rule:{}", &h.finalize().to_hex()[..32])
}

impl Kura {
    /// Reject a pattern that `POST /v1/traces/query` (or threads) would reject, by judging it
    /// over an empty target set.
    pub(crate) async fn check_rule_pattern(&self, rule: &SavedRule) -> Result<()> {
        let snap = self.catalog.pin();
        let now = self.catalog.now_ms();
        let (t, th) = (HashSet::new(), HashSet::new());
        let scope = if rule.traces.is_some() { Scope::Traces(&t) } else { Scope::Threads(&th) };
        judge(&self.io, &snap, &[], rule, scope, now).await.map(|_| ())
    }

    /// Judge `rule` over `scope` on the current snapshot (no query guard).
    #[cfg(test)]
    pub(crate) async fn judge_rule(&self, rule: &SavedRule, scope: Scope<'_>, explain: bool) -> Result<Vec<RuleVerdict>> {
        self.judge_rule_at(&self.catalog.pin(), self.catalog.now_ms(), rule, scope, explain).await
    }

    /// Judge `rule` over `scope` on the given snapshot, so a caller that picked its targets from
    /// that snapshot judges exactly the spans it looked at.
    pub(crate) async fn judge_rule_at(&self, snap: &Manifest, now_ms: i64, rule: &SavedRule, scope: Scope<'_>, explain: bool) -> Result<Vec<RuleVerdict>> {
        let anns = crate::catalog::load_all_annotations(&self.io, snap).await?;
        let judged = judge(&self.io, snap, &anns, rule, scope, now_ms).await?;
        finish(&self.io, snap, rule, judged, explain).await
    }

    /// Write the verdicts whose effective annotation differs; returns how many were written.
    /// Verdicts from a rule version that is no longer saved, and thread verdicts for an id that
    /// is not a valid annotation target (`valid_thread_target`), are dropped.
    pub(crate) async fn write_verdicts(&self, items: &[(SavedRule, RuleVerdict)]) -> Result<usize> {
        if items.is_empty() {
            return Ok(0);
        }
        let _serial = self.rule_verdict_lock.lock().await;
        // Read after taking the lock: a PUT that lands before this point wins over these verdicts.
        let (RulesDoc { rules: saved, .. }, _) = self.load_rules_doc().await?;
        let live: HashMap<&str, (u64, i64)> = saved.iter().map(|r| (r.name.as_str(), (r.version, r.created_at_ms))).collect();
        let snap = self.catalog.pin();
        type Current = (String, Option<String>, Option<String>);
        let current: HashMap<(Option<String>, Option<String>, String), Current> = effective_annotations(&crate::catalog::load_all_annotations(&self.io, &snap).await?)
            .into_iter()
            .filter(|a| a.source.eq_ignore_ascii_case(VERDICT_SOURCE) && a.span_id.is_none())
            .map(|a| ((a.trace_id, a.thread_id, a.key.to_ascii_lowercase()), (a.id, a.label, a.comment)))
            .collect();
        let inputs: Vec<(String, AnnotationInput)> = items
            .iter()
            .filter(|(rule, v)| live.get(rule.name.as_str()) == Some(&(rule.version, rule.created_at_ms)) && v.thread_id.as_deref().is_none_or(valid_thread_target))
            .filter_map(|(rule, v)| {
                let prev = current.get(&(v.trace_id.clone(), v.thread_id.clone(), rule.verdict_key().to_ascii_lowercase()));
                if prev.is_some_and(|(_, label, comment)| label.as_deref() == Some(v.verdict.as_str()) && comment.as_deref() == Some(v.comment.as_str())) {
                    return None;
                }
                let input = AnnotationInput {
                    trace_id: v.trace_id.clone(),
                    span_id: None,
                    thread_id: v.thread_id.clone(),
                    key: rule.verdict_key(),
                    score: Some(if v.is_violation() { 1.0 } else { 0.0 }),
                    label: Some(v.verdict.clone()),
                    comment: Some(v.comment.clone()),
                    source: VERDICT_SOURCE.into(),
                    idempotency_key: None,
                };
                Some((prev.map(|p| p.0.clone()).unwrap_or_default(), input))
            })
            .collect();
        let mut written = 0;
        for chunk in inputs.chunks(ANNOTATION_BATCH) {
            let key = batch_key(chunk);
            let batch = chunk.iter().map(|(_, i)| AnnotationInput { idempotency_key: Some(key.clone()), ..i.clone() }).collect();
            written += self.add_annotations(batch).await?.annotations_added;
        }
        Ok(written)
    }

    /// Dry-run: what a saved or unsaved rule would decide over a window. Writes nothing.
    pub async fn dry_run_rule(&self, req: &RuleDryRunRequest) -> Result<RuleDryRunResponse> {
        let name = req.name.as_deref().unwrap_or_default();
        self.dry_run_rule_opt(req).await?.ok_or_else(|| KuraError::InvalidInput(format!("no saved rule named '{name}'")))
    }

    /// Dry-run, with `None` when `name` names no saved rule (HTTP answers `404`). The rule lookup,
    /// the pattern check and the scan all run under the query guard.
    pub(crate) async fn dry_run_rule_opt(&self, req: &RuleDryRunRequest) -> Result<Option<RuleDryRunResponse>> {
        if req.name.is_some() == req.rule.is_some() {
            return Err(KuraError::InvalidInput("dry-run needs exactly one of `name` (a saved rule) or `rule` (an unsaved definition)".into()));
        }
        if let (Some(s), Some(e)) = (req.window_start_ms, req.window_end_ms) {
            if s > e {
                return Err(KuraError::InvalidInput(format!("window_start_ms ({s}) must be <= window_end_ms ({e})")));
            }
        }
        let limit = req.limit.unwrap_or(DEFAULT_DRY_RUN_LIMIT).clamp(1, MAX_DRY_RUN_LIMIT);
        self.run_guarded_query(async {
            let rule = match (&req.name, &req.rule) {
                (Some(name), _) => match self.get_rule(name).await? {
                    Some(rule) => rule,
                    None => return Ok(None),
                },
                (None, Some(spec)) => {
                    let name = spec.name.clone().unwrap_or_else(|| "draft".into());
                    let rule = rule_from_spec(&name, spec.clone(), self.catalog.now_ms())?;
                    self.check_rule_pattern(&rule).await?;
                    rule
                }
                (None, None) => unreachable!("checked above"),
            };
            let snap = self.catalog.pin();
            let anns = crate::catalog::load_all_annotations(&self.io, &snap).await?;
            let judged = judge(&self.io, &snap, &anns, &rule, Scope::Window(req.window_start_ms, req.window_end_ms), self.catalog.now_ms()).await?;
            let judged_n = judged.len();
            let violation_of = |j: &Judged| j.matched == (rule.match_means == MatchMeans::Violation);
            let violations = judged.iter().filter(|j| violation_of(j)).count();
            let mut listed: Vec<Judged> = judged.into_iter().filter(|j| req.include_passes || violation_of(j)).collect();
            let truncated = listed.len() > limit;
            listed.truncate(limit);
            let verdicts = finish(&self.io, &snap, &rule, listed, true).await?;
            Ok(Some(RuleDryRunResponse { rule: rule.name.clone(), version: rule.version, judged: judged_n, violations, passes: judged_n - violations, verdicts, truncated }))
        })
        .await
    }

    /// Backfill: judge a saved rule over existing traces (or threads) page by page, using the
    /// `POST /v1/traces/query` (`/v1/threads/query`) paging cursors, and write the verdicts.
    pub async fn backfill_rule(&self, name: &str, req: &RuleBackfillRequest) -> Result<RuleBackfillResponse> {
        self.backfill_rule_opt(name, req).await?.ok_or_else(|| KuraError::InvalidInput(format!("no saved rule named '{name}'")))
    }

    /// Backfill, with `None` when no rule is saved under `name` (HTTP answers `404`). Judges and
    /// writes at most `max_targets` targets: every page asks for no more than the budget left.
    pub(crate) async fn backfill_rule_opt(&self, name: &str, req: &RuleBackfillRequest) -> Result<Option<RuleBackfillResponse>> {
        if self.cfg.read_only {
            return Err(KuraError::ReadOnly("read-only replica cannot write rule verdicts".into()));
        }
        let budget = req.max_targets.unwrap_or(DEFAULT_BACKFILL_TRACES).clamp(1, MAX_BACKFILL_TRACES);
        self.run_guarded_query(async {
            let Some(rule) = self.get_rule(name).await? else { return Ok(None) };
            let mut resp = RuleBackfillResponse { rule: rule.name.clone(), version: rule.version, judged: 0, violations: 0, passes: 0, written: 0, next_cursor: None };
            let mut cursor = req.cursor.clone();
            let mut paged = 0usize;
            loop {
                let page_size = PAGE.min(budget.saturating_sub(paged));
                // One snapshot per page: the page's targets are judged on the spans that listed them.
                let snap = self.catalog.pin();
                let now = self.catalog.now_ms();
                let anns = crate::catalog::load_all_annotations(&self.io, &snap).await?;
                let (verdicts, next) = if rule.traces.is_some() {
                    let page = TracePatternQuery { window_start_ms: req.window_start_ms, window_end_ms: req.window_end_ms, limit: page_size, cursor: cursor.clone(), ..Default::default() };
                    let res = crate::trajectory::execute_trace_pattern_query(&self.io, &snap, &anns, &page, now).await?;
                    let ids: HashSet<TraceId> = res.hits.iter().map(|h| TraceId::parse(&h.trace_id)).collect::<Result<_>>()?;
                    paged += ids.len();
                    (self.judge_rule_at(&snap, now, &rule, Scope::Traces(&ids), true).await?, res.next_cursor)
                } else {
                    let page = ThreadPatternQuery { window_start_ms: req.window_start_ms, window_end_ms: req.window_end_ms, limit: page_size, cursor: cursor.clone(), ..Default::default() };
                    let res = crate::trajectory::execute_thread_pattern_query(&self.io, &snap, &anns, &page).await?;
                    let ids: HashSet<String> = res.hits.into_iter().map(|h| h.thread_id).collect();
                    paged += ids.len();
                    (self.judge_rule_at(&snap, now, &rule, Scope::Threads(&ids), true).await?, res.next_cursor)
                };
                resp.judged += verdicts.len();
                resp.violations += verdicts.iter().filter(|v| v.is_violation()).count();
                let items: Vec<(SavedRule, RuleVerdict)> = verdicts.into_iter().map(|v| (rule.clone(), v)).collect();
                resp.written += self.write_verdicts(&items).await?;
                cursor = next;
                if cursor.is_none() || paged >= budget {
                    break;
                }
            }
            resp.passes = resp.judged - resp.violations;
            resp.next_cursor = cursor;
            Ok(Some(resp))
        })
        .await
    }

    /// Every distinct `thread_id` among the live spans of `traces` in `snap`, for thread rules. A
    /// trace can carry spans from more than one thread; all of them are judged. Ids that cannot be
    /// an annotation target (`valid_thread_target`: blank, padded, too long) are skipped.
    pub(crate) async fn threads_of(&self, snap: &Manifest, traces: &HashSet<TraceId>) -> Result<HashSet<String>> {
        let dd = crate::dedup::superseded(&self.io, snap).await?;
        let blooms = crate::bloom_load::load_blooms_for_traces(&self.io, &snap.live_runs, traces.iter()).await;
        let mut out = HashSet::new();
        for run in snap.live_runs.iter().filter(|r| traces.iter().any(|&t| blooms.may_contain_trace(r, t))) {
            let routes = load_routes(&self.io, run).await?;
            let n_rows = u32::try_from(run.row_count).unwrap_or(u32::MAX);
            let mut live = roaring::RoaringBitmap::new();
            for t in traces {
                if let Ok(i) = routes.traces.binary_search_by_key(t, |(x, _)| *x) {
                    for &(lo, hi) in &routes.traces[i].1 {
                        live.insert_range(lo.min(n_rows)..hi.min(n_rows));
                    }
                }
            }
            if let Some(m) = dd.mask(run) {
                live -= m;
            }
            for (th, lo, hi) in routes.threads.iter().filter(|(th, lo, hi)| lo < hi && valid_thread_target(th)) {
                if live.range_cardinality(*lo..*hi) > 0 {
                    out.insert(th.clone());
                }
            }
        }
        Ok(out)
    }
}
