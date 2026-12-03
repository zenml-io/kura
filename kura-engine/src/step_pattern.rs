//! Ordered step-pattern queries over one trace (`step_pattern` on `POST /v1/traces/query`).
//!
//! A pattern is a JSON sequence of *step* elements (a `SpanPredicate` with a repeat range) and
//! *gap* elements (any steps, bounded or not), plus optional anchors, `absent` rules ("no step
//! matching P between element i and j"), and local back-references ("same tool / same tool input
//! as the previous step element", "every repeat identical to the one before").
//!
//! **Step order.** The steps of a trace are its spans sorted by `start_time_ms`, then tree depth
//! (parents before children), then the 64-bit `span_hash` from the `cols` sidecar. `among`
//! optionally narrows the steps to the spans matching one predicate before matching starts.
//!
//! **Matching.** The pattern compiles to a linear NFA (one boundary node per element plus one
//! node per counted repeat, at most `MAX_NODES`) simulated with a bitset: every step updates
//! every live node at most once, so a trace costs `O(steps x nodes)` time whatever the pattern
//! and data look like. There is no backtracking over alternatives. Back-references never fork
//! the simulation: a reference to the directly preceding step is a local comparison, and a
//! reference across a gap is answered from a per-element map of "latest feasible position per
//! value", which is exact because every gap constraint is a lower bound on that position.
//!
//! Everything here reads only the `routes`/`cols` sidecars: zero Parquet reads.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};

use crate::model::{KuraError, Result, SpanPredicate};
use crate::traj_span::{pred_matches, CompactSpanRef, LoadedRun, SpanView, StepAttrs};

/// Maximum number of elements in `sequence`.
pub const MAX_STEP_PATTERN_ELEMENTS: usize = 32;
/// Maximum number of `absent` rules.
pub const MAX_STEP_PATTERN_ABSENT: usize = 16;
/// Maximum NFA size after expanding counted repeats and bounded gaps.
pub const MAX_STEP_PATTERN_NODES: usize = 512;

/// Ordered step pattern matched inside one trace.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StepPattern {
    /// Elements matched in order. Consecutive elements are adjacent unless a `gap` sits between them.
    pub sequence: Vec<StepElement>,
    /// Only spans matching this predicate count as steps (for example `{"span_type": "tool"}`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub among: Option<SpanPredicate>,
    /// The first element must start at the first step of the trace.
    #[serde(default)]
    pub anchor_start: bool,
    /// The last element must end at the last step of the trace.
    #[serde(default)]
    pub anchor_end: bool,
    /// Steps that must NOT occur in a region of the match.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub absent: Vec<AbsentRule>,
}

/// One sequence element: exactly one of `step` or `gap`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StepElement {
    /// Match consecutive steps satisfying this predicate (`{}` matches any step).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step: Option<SpanPredicate>,
    /// Skip steps without constraining them (except through `absent`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gap: Option<GapSpec>,
    /// Minimum repeats of `step` (default 1; 0 makes the element optional).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min: Option<u32>,
    /// Maximum repeats of `step` (default: same as `min`, or 1 when `min` is 0).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max: Option<u32>,
    /// No upper bound on repeats (`min` or more). Mutually exclusive with `max`.
    #[serde(default)]
    pub or_more: bool,
    /// The first step of this element must call the same tool as the last step matched by the
    /// preceding step element (only a `gap` may sit in between).
    #[serde(default)]
    pub same_tool_as_prev: bool,
    /// Like `same_tool_as_prev`, comparing the tool input/output hash (`tool_io_hash`).
    #[serde(default)]
    pub same_input_as_prev: bool,
    /// Every repeat after the first must call the same tool as the repeat before it.
    #[serde(default)]
    pub repeat_same_tool: bool,
    /// Every repeat after the first must have the same `tool_io_hash` as the repeat before it.
    #[serde(default)]
    pub repeat_same_input: bool,
}

/// Number of unconstrained steps a `gap` may skip. `{}` means any number, including none.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GapSpec {
    #[serde(default)]
    pub min_steps: u32,
    /// Omitted means unbounded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_steps: Option<u32>,
}

/// No step matching `step` may be consumed by any element positioned strictly between sequence
/// elements `after` and `before` (0-based indexes into `sequence`). Omit `after` to start at the
/// beginning of the trace and omit `before` to run to the end of the trace; the elements `after`
/// and `before` themselves are never restricted.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AbsentRule {
    pub step: SpanPredicate,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub before: Option<usize>,
}

/// One witness for a matched `step_pattern`: the steps consumed by `step` elements, in order.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepMatch {
    pub steps: Vec<MatchedStep>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MatchedStep {
    /// Index into `sequence` of the element that consumed this step.
    pub element: usize,
    /// 0-based position of the span in the trace's step order (all spans, before `among`).
    pub step_index: usize,
    /// 1-based step number (`step_index + 1`), the same number `kura_get_trace` and
    /// `POST /v1/traces/diff` give this span (see `step_order.rs`).
    #[serde(default)]
    pub step: usize,
    /// 16-hex-digit `span_hash` from the `cols` sidecar (blake3 prefix of the span id).
    pub span_hash: String,
    pub start_time_ms: i64,
}

/// How the first step of an element is tied to the previous step element.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BackRef {
    None,
    /// The previous step element is directly adjacent: compare with step `i - 1`.
    Adjacent,
    /// A gap sits in between; `usize` indexes `CompiledStepPattern::gap_refs`.
    AcrossGap(usize),
}

#[derive(Clone, Debug)]
struct El {
    /// Predicate-table bit a consumed step must have; `None` for gaps (any step).
    pred_bit: Option<u32>,
    min: usize,
    /// Number of counted repeat nodes (`max` when bounded, `max(min, 1)` when unbounded).
    cap: usize,
    unbounded: bool,
    /// Predicate-table bits no step consumed by this element may have (`absent` rules).
    forbid: u64,
    back_ref: BackRef,
    ref_tool: bool,
    ref_input: bool,
    rep_tool: bool,
    rep_input: bool,
    /// Node index of this element's boundary; repeat `k` (1-based) is node `base + k`.
    base: usize,
    /// Index in the user's `sequence` (`None` for the implicit leading/trailing gaps).
    user: Option<usize>,
}

/// A back-reference whose target is separated from the referencing element by one gap.
#[derive(Clone, Debug)]
struct GapRef {
    /// Boundary node of the gap: active after step `p` iff the target element can end at `p`.
    gap_boundary: usize,
    gap_min: usize,
    gap_max: Option<usize>,
    gap_forbid: u64,
    ref_tool: bool,
    ref_input: bool,
}

/// One step of a trace reduced to what the matcher needs.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct StepRow {
    /// Bit `k` is set iff the step satisfies predicate `k` of the compiled predicate table.
    pub(crate) mask: u64,
    /// Per-trace interned tool name (ASCII-lowercased); `0` when the step has no tool.
    pub(crate) tool: u32,
    /// `tool_io_hash`; `0` when the step has no tool I/O payload.
    pub(crate) io: u64,
}

/// A validated `StepPattern` compiled to a linear NFA.
#[derive(Debug)]
pub(crate) struct CompiledStepPattern {
    among: Option<SpanPredicate>,
    preds: Vec<SpanPredicate>,
    els: Vec<El>,
    gap_refs: Vec<GapRef>,
    /// `node_info[node] = (element index, repeat count)`; repeat `0` is the element boundary.
    node_info: Vec<(usize, usize)>,
    final_node: usize,
    words: usize,
    /// Once accepted the match can never be lost (unanchored end, nothing forbidden in the tail).
    sticky_accept: bool,
    needs_tool: bool,
    /// Node visits performed by `simulate` (tests assert the `rows x nodes` bound with it).
    #[cfg(test)]
    pub(crate) work: std::sync::atomic::AtomicU64,
}

fn invalid<T>(msg: impl Into<String>) -> Result<T> {
    Err(KuraError::InvalidInput(format!("step_pattern: {}", msg.into())))
}

#[inline]
fn bit(set: &[u64], i: usize) -> bool {
    set[i >> 6] >> (i & 63) & 1 == 1
}

#[inline]
fn set_bit(set: &mut [u64], i: usize) {
    set[i >> 6] |= 1u64 << (i & 63);
}

impl CompiledStepPattern {
    /// Validate a pattern and compile it. Every limit violation is an `InvalidInput` error.
    pub(crate) fn compile(p: &StepPattern) -> Result<Self> {
        let n = p.sequence.len();
        if n == 0 {
            return invalid("sequence must contain at least one element");
        }
        if n > MAX_STEP_PATTERN_ELEMENTS {
            return invalid(format!("sequence has {n} elements (max {MAX_STEP_PATTERN_ELEMENTS})"));
        }
        if p.absent.len() > MAX_STEP_PATTERN_ABSENT {
            return invalid(format!(
                "{} absent rules (max {MAX_STEP_PATTERN_ABSENT})",
                p.absent.len()
            ));
        }
        for (r, rule) in p.absent.iter().enumerate() {
            if rule.after.is_some_and(|a| a >= n) || rule.before.is_some_and(|b| b >= n) {
                return invalid(format!("absent[{r}]: after/before must index sequence (0..{n})"));
            }
            if let (Some(a), Some(b)) = (rule.after, rule.before) {
                if a >= b {
                    return invalid(format!("absent[{r}]: after ({a}) must be < before ({b})"));
                }
            }
        }

        let mut preds: Vec<SpanPredicate> = Vec::new();
        let mut els: Vec<El> = Vec::new();
        let mut gap_refs: Vec<GapRef> = Vec::new();
        let implicit_gap = || El {
            pred_bit: None,
            min: 0,
            cap: 1,
            unbounded: true,
            forbid: 0,
            back_ref: BackRef::None,
            ref_tool: false,
            ref_input: false,
            rep_tool: false,
            rep_input: false,
            base: 0,
            user: None,
        };
        if !p.anchor_start {
            els.push(implicit_gap());
        }
        let lead = els.len();
        for (i, e) in p.sequence.iter().enumerate() {
            let mut el = implicit_gap();
            el.user = Some(i);
            match (&e.step, &e.gap) {
                (Some(_), Some(_)) | (None, None) => {
                    return invalid(format!("sequence[{i}] must set exactly one of 'step' or 'gap'"));
                }
                (None, Some(g)) => {
                    if e.min.is_some()
                        || e.max.is_some()
                        || e.or_more
                        || e.same_tool_as_prev
                        || e.same_input_as_prev
                        || e.repeat_same_tool
                        || e.repeat_same_input
                    {
                        return invalid(format!(
                            "sequence[{i}]: a gap only takes gap.min_steps / gap.max_steps"
                        ));
                    }
                    if i > 0 && p.sequence[i - 1].gap.is_some() {
                        return invalid(format!("sequence[{i}]: merge consecutive gaps into one"));
                    }
                    el.min = g.min_steps as usize;
                    match g.max_steps {
                        Some(mx) if (mx as usize) < el.min => {
                            return invalid(format!("sequence[{i}]: gap.max_steps < gap.min_steps"));
                        }
                        Some(mx) => {
                            el.cap = mx as usize;
                            el.unbounded = false;
                        }
                        None => el.cap = el.min.max(1),
                    }
                }
                (Some(pred), None) => {
                    el.pred_bit = Some(preds.len() as u32);
                    preds.push(pred.clone());
                    el.min = e.min.unwrap_or(1) as usize;
                    el.unbounded = e.or_more;
                    if e.or_more {
                        if e.max.is_some() {
                            return invalid(format!("sequence[{i}]: set either 'max' or 'or_more'"));
                        }
                        el.cap = el.min.max(1);
                    } else {
                        el.cap = e.max.map_or(el.min.max(1), |m| m as usize);
                        if el.cap == 0 || el.cap < el.min {
                            return invalid(format!("sequence[{i}]: max must be >= 1 and >= min"));
                        }
                    }
                    el.rep_tool = e.repeat_same_tool;
                    el.rep_input = e.repeat_same_input;
                    el.ref_tool = e.same_tool_as_prev;
                    el.ref_input = e.same_input_as_prev;
                    if el.ref_tool || el.ref_input {
                        let is_target = |j: usize| {
                            p.sequence[j].step.is_some() && p.sequence[j].min.unwrap_or(1) >= 1
                        };
                        let via_gap = i >= 2 && p.sequence[i - 1].gap.is_some() && is_target(i - 2);
                        if i >= 1 && is_target(i - 1) {
                            el.back_ref = BackRef::Adjacent;
                        } else if via_gap {
                            // Filled in below once the gap's node index and forbid mask are known.
                            el.back_ref = BackRef::AcrossGap(usize::MAX);
                        } else {
                            return invalid(format!(
                                "sequence[{i}]: same_*_as_prev needs a preceding step element with min >= 1 (at most one gap in between)"
                            ));
                        }
                    }
                }
            }
            els.push(el);
        }
        if !p.anchor_end {
            els.push(implicit_gap());
        }

        // `absent` predicates share the predicate table; mark the elements each rule covers.
        for rule in &p.absent {
            let bit_idx = preds.len();
            preds.push(rule.step.clone());
            for (x, el) in els.iter_mut().enumerate() {
                let after_ok = rule.after.is_none_or(|a| x > a + lead);
                let before_ok = rule.before.is_none_or(|b| x < b + lead);
                if after_ok && before_ok {
                    el.forbid |= 1u64 << bit_idx;
                }
            }
        }

        let mut next_base = 0usize;
        let mut node_info = Vec::new();
        for (x, el) in els.iter_mut().enumerate() {
            el.base = next_base;
            next_base = next_base.saturating_add(el.cap.saturating_add(1));
            if next_base > MAX_STEP_PATTERN_NODES {
                return invalid(format!(
                    "pattern expands to more than {MAX_STEP_PATTERN_NODES} states; lower min/max/max_steps bounds"
                ));
            }
            node_info.extend((0..=el.cap).map(|k| (x, k)));
        }
        let final_node = next_base;
        node_info.push((els.len(), 0));

        for x in 0..els.len() {
            if els[x].back_ref == BackRef::AcrossGap(usize::MAX) {
                let gap = &els[x - 1];
                let gr = GapRef {
                    gap_boundary: gap.base,
                    gap_min: gap.min,
                    gap_max: (!gap.unbounded).then_some(gap.cap),
                    gap_forbid: gap.forbid,
                    ref_tool: els[x].ref_tool,
                    ref_input: els[x].ref_input,
                };
                els[x].back_ref = BackRef::AcrossGap(gap_refs.len());
                gap_refs.push(gr);
            }
        }

        let sticky_accept = !p.anchor_end && els.last().is_some_and(|t| t.forbid == 0);
        let needs_tool = els.iter().any(|e| e.ref_tool || e.rep_tool);
        Ok(Self {
            among: p.among.clone(),
            preds,
            els,
            gap_refs,
            node_info,
            final_node,
            words: (final_node + 64) / 64,
            sticky_accept,
            needs_tool,
            #[cfg(test)]
            work: std::sync::atomic::AtomicU64::new(0),
        })
    }

    /// Number of NFA nodes (the per-step cost bound).
    #[cfg(test)]
    pub(crate) fn node_count(&self) -> usize {
        self.final_node + 1
    }

    /// Reduce steps to matcher rows, applying `among`. Returns the rows and, for each row, the
    /// index of its step in the input order.
    pub(crate) fn rows<S: StepAttrs>(&self, steps: impl Iterator<Item = S>) -> (Vec<StepRow>, Vec<usize>) {
        let mut rows = Vec::new();
        let mut origin = Vec::new();
        let mut tools: HashMap<String, u32> = HashMap::new();
        for (idx, s) in steps.enumerate() {
            if self.among.as_ref().is_some_and(|a| !pred_matches(&s, a)) {
                continue;
            }
            let mut mask = 0u64;
            for (k, p) in self.preds.iter().enumerate() {
                if pred_matches(&s, p) {
                    mask |= 1u64 << k;
                }
            }
            let tool = if self.needs_tool && !s.tool_name().is_empty() {
                let next_id = tools.len() as u32 + 1;
                *tools.entry(s.tool_name().to_ascii_lowercase()).or_insert(next_id)
            } else {
                0
            };
            rows.push(StepRow { mask, tool, io: s.tool_io_hash() });
            origin.push(idx);
        }
        (rows, origin)
    }

    /// Match a trace whose spans are already in step order; returns one witness.
    pub(crate) fn match_spans(&self, runs: &[LoadedRun], spans: &[CompactSpanRef]) -> Option<StepMatch> {
        let (rows, origin) = self.rows(spans.iter().map(|&span| SpanView { runs, span }));
        let witness = self.match_rows(&rows)?;
        let steps = witness
            .into_iter()
            .map(|(element, row)| {
                let span = spans[origin[row]];
                MatchedStep {
                    element,
                    step_index: origin[row],
                    step: origin[row] + 1,
                    span_hash: format!("{:016x}", span.span_hash(runs)),
                    start_time_ms: span.start_time_ms(runs),
                }
            })
            .collect();
        Some(StepMatch { steps })
    }

    /// Does the pattern match? Runs one history-free pass: `O(rows x nodes)` time, `O(nodes)` space
    /// plus one bit per row for each back-reference that crosses a gap.
    #[cfg(test)]
    pub(crate) fn is_match(&self, rows: &[StepRow]) -> bool {
        self.simulate(rows, rows.len(), None).is_some()
    }

    /// Match and reconstruct one witness as `(sequence element index, row index)` pairs in step
    /// order. The witness is deterministic; when the end is unanchored and no `absent` rule covers
    /// the tail it is a match that ends at the earliest possible step.
    pub(crate) fn match_rows(&self, rows: &[StepRow]) -> Option<Vec<(usize, usize)>> {
        let end = self.simulate(rows, rows.len(), None)?;
        let mut hist = Vec::with_capacity((end + 1) * self.words);
        self.simulate(rows, end, Some(&mut hist))?;
        Some(self.backtrack(rows, end, &hist))
    }

    /// Equality key of row `i` for a back-reference; `None` when a compared attribute is missing.
    #[inline]
    fn key(rows: &[StepRow], i: usize, tool: bool, input: bool) -> Option<(u32, u64)> {
        let r = &rows[i];
        if (tool && r.tool == 0) || (input && r.io == 0) {
            return None;
        }
        Some((if tool { r.tool } else { 0 }, if input { r.io } else { 0 }))
    }

    #[inline]
    fn same(rows: &[StepRow], i: usize, j: usize, tool: bool, input: bool) -> bool {
        let k = Self::key(rows, i, tool, input);
        k.is_some() && k == Self::key(rows, j, tool, input)
    }

    #[inline]
    fn consumable(el: &El, row: &StepRow) -> bool {
        el.pred_bit.is_none_or(|b| row.mask >> b & 1 == 1) && row.mask & el.forbid == 0
    }

    /// Add every boundary reachable without consuming a step (one forward sweep: `O(nodes)`).
    fn close(&self, set: &mut [u64]) {
        for (x, el) in self.els.iter().enumerate() {
            let done = (el.min == 0 && bit(set, el.base))
                || (el.min.max(1)..=el.cap).any(|k| bit(set, el.base + k));
            if done {
                let next = self.els.get(x + 1).map_or(self.final_node, |n| n.base);
                set_bit(set, next);
            }
        }
    }

    /// Simulate the NFA over `rows[..limit]`. Returns the number of consumed rows at which the
    /// pattern is accepted (`limit`, or earlier when acceptance is sticky), or `None`.
    /// With `hist`, appends the node set after every prefix (`limit + 1` sets of `words` words).
    fn simulate(&self, rows: &[StepRow], limit: usize, mut hist: Option<&mut Vec<u64>>) -> Option<usize> {
        let w = self.words;
        let mut cur = vec![0u64; w];
        let mut next = vec![0u64; w];
        set_bit(&mut cur, 0);
        self.close(&mut cur);
        if let Some(h) = hist.as_deref_mut() {
            h.extend_from_slice(&cur);
        }
        // Per gap-crossing back-reference: can the target element end at row p (`feasible[p]`),
        // the latest such row per value, and the last row a gap may not skip.
        let mut feasible: Vec<Vec<bool>> = self.gap_refs.iter().map(|_| vec![false; limit]).collect();
        let mut latest: Vec<HashMap<(u32, u64), usize>> = self.gap_refs.iter().map(|_| HashMap::new()).collect();
        let mut last_forbidden: Vec<Option<usize>> = vec![None; self.gap_refs.len()];

        for i in 0..limit {
            if self.sticky_accept && bit(&cur, self.final_node) {
                return Some(i);
            }
            for (r, gr) in self.gap_refs.iter().enumerate() {
                if let Some(p) = i.checked_sub(1 + gr.gap_min) {
                    if feasible[r][p] {
                        if let Some(k) = Self::key(rows, p, gr.ref_tool, gr.ref_input) {
                            latest[r].insert(k, p);
                        }
                    }
                }
            }
            next.iter_mut().for_each(|x| *x = 0);
            let row = &rows[i];
            let mut any = false;
            for (wi, &word) in cur.iter().enumerate() {
                let mut bits = word;
                while bits != 0 {
                    let node = wi * 64 + bits.trailing_zeros() as usize;
                    bits &= bits - 1;
                    let (x, k) = self.node_info[node];
                    #[cfg(test)]
                    self.work.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    let Some(el) = self.els.get(x) else { continue };
                    if !Self::consumable(el, row) {
                        continue;
                    }
                    let target = if k == 0 {
                        let ok = el.cap >= 1
                            && match el.back_ref {
                                BackRef::None => true,
                                BackRef::Adjacent => i >= 1 && Self::same(rows, i, i - 1, el.ref_tool, el.ref_input),
                                BackRef::AcrossGap(r) => {
                                    let gr = &self.gap_refs[r];
                                    Self::key(rows, i, gr.ref_tool, gr.ref_input)
                                        .and_then(|key| latest[r].get(&key).copied())
                                        .is_some_and(|p| {
                                            last_forbidden[r].is_none_or(|f| p >= f)
                                                && gr.gap_max.is_none_or(|mx| i - 1 - p <= mx)
                                        })
                                }
                            };
                        ok.then_some(el.base + 1)
                    } else if (el.rep_tool || el.rep_input) && !Self::same(rows, i, i - 1, el.rep_tool, el.rep_input) {
                        None
                    } else if k < el.cap {
                        Some(node + 1)
                    } else {
                        el.unbounded.then_some(node)
                    };
                    if let Some(t) = target {
                        set_bit(&mut next, t);
                        any = true;
                    }
                }
            }
            if !any {
                return None;
            }
            self.close(&mut next);
            for (r, gr) in self.gap_refs.iter().enumerate() {
                feasible[r][i] = bit(&next, gr.gap_boundary);
                if row.mask & gr.gap_forbid != 0 {
                    last_forbidden[r] = Some(i);
                }
            }
            std::mem::swap(&mut cur, &mut next);
            if let Some(h) = hist.as_deref_mut() {
                h.extend_from_slice(&cur);
            }
        }
        bit(&cur, self.final_node).then_some(limit)
    }

    /// Walk the recorded node sets backwards from acceptance; every hop picks an active
    /// predecessor whose edge condition holds, so the result is a real match.
    fn backtrack(&self, rows: &[StepRow], end: usize, hist: &[u64]) -> Vec<(usize, usize)> {
        let w = self.words;
        let at = |t: usize, node: usize| bit(&hist[t * w..(t + 1) * w], node);
        let mut out = Vec::new();
        let (mut node, mut t) = (self.final_node, end);
        loop {
            let (x, k) = self.node_info[node];
            if k == 0 {
                if x == 0 {
                    break;
                }
                let prev = &self.els[x - 1];
                node = (prev.min.max(1)..=prev.cap)
                    .map(|k| prev.base + k)
                    .find(|&n| at(t, n))
                    .unwrap_or(prev.base);
                continue;
            }
            let el = &self.els[x];
            let i = t - 1;
            if let Some(u) = el.user.filter(|_| el.pred_bit.is_some()) {
                out.push((u, i));
            }
            let rep_ok = !(el.rep_tool || el.rep_input)
                || (i >= 1 && Self::same(rows, i, i - 1, el.rep_tool, el.rep_input));
            if k > 1 || (el.unbounded && k == el.cap && rep_ok && at(i, node)) {
                // Prefer staying in an unbounded loop; otherwise step down one repeat.
                if !(el.unbounded && k == el.cap && rep_ok && at(i, node)) {
                    node -= 1;
                }
                t = i;
                continue;
            }
            // k == 1 entered from the element boundary.
            if let BackRef::AcrossGap(r) = el.back_ref {
                let gr = &self.gap_refs[r];
                let key = Self::key(rows, i, gr.ref_tool, gr.ref_input);
                // Latest feasible target row at or before `i - 1 - gap_min` with the same value.
                let mut p = i - 1 - gr.gap_min;
                while !(at(p + 1, gr.gap_boundary) && Self::key(rows, p, gr.ref_tool, gr.ref_input) == key) {
                    p -= 1;
                }
                node = gr.gap_boundary;
                t = p + 1;
            } else {
                node = el.base;
                t = i;
            }
        }
        out.reverse();
        out
    }
}
