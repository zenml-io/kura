//! Unit, differential, and worst-case tests for the `step_pattern` matcher.
//!
//! The differential test compares the bitset NFA against `brute`, an exponential but obviously
//! correct recursion over the *user-facing* pattern (it never looks at the compiled NFA), on
//! thousands of random small traces and patterns. The seed is fixed; override it with
//! `KURA_FUZZ_SEED=<u64>` and scale the budget with `KURA_FUZZ_ITERS=<n>` like `fuzz_tests.rs`.

use std::sync::atomic::Ordering;

use serde_json::{json, Value};

use crate::model::SpanPredicate;
use crate::step_pattern::{CompiledStepPattern, StepPattern, MAX_STEP_PATTERN_NODES};
use crate::traj_span::{pred_matches, StepAttrs};

#[derive(Clone, Debug, Default)]
struct TStep {
    span_type: &'static str,
    tool: &'static str,
    status: &'static str,
    io: u64,
    duration_ms: i64,
}

impl StepAttrs for &TStep {
    fn agent(&self) -> &str {
        "agent"
    }
    fn status(&self) -> &str {
        self.status
    }
    fn span_type(&self) -> &str {
        self.span_type
    }
    fn tool_name(&self) -> &str {
        self.tool
    }
    fn model(&self) -> &str {
        ""
    }
    fn name(&self) -> &str {
        self.tool
    }
    fn duration_ms(&self) -> i64 {
        self.duration_ms
    }
    fn input_tokens(&self) -> i32 {
        0
    }
    fn cost_usd(&self) -> f64 {
        0.0
    }
    fn tool_io_hash(&self) -> u64 {
        self.io
    }
}

fn tool(name: &'static str, status: &'static str, io: u64) -> TStep {
    TStep { span_type: "tool", tool: name, status, io, duration_ms: 10 }
}

fn llm(status: &'static str) -> TStep {
    TStep { span_type: "llm", tool: "", status, io: 0, duration_ms: 10 }
}

fn pattern(v: Value) -> StepPattern {
    serde_json::from_value(v).expect("valid step_pattern JSON")
}

/// Compile and match; returns the witness as `(sequence element, step index)` pairs.
fn find(v: Value, steps: &[TStep]) -> Option<Vec<(usize, usize)>> {
    let p = pattern(v);
    let c = CompiledStepPattern::compile(&p).expect("pattern compiles");
    let (rows, origin) = c.rows(steps.iter());
    let got = c.match_rows(&rows);
    assert_eq!(got.is_some(), c.is_match(&rows));
    assert_eq!(got.is_some(), brute(&p, steps, None), "NFA and brute force disagree");
    got.map(|w| w.into_iter().map(|(e, r)| (e, origin[r])).collect())
}

fn compile_err(v: Value) -> String {
    let p: StepPattern = serde_json::from_value(v).expect("JSON shape is valid");
    CompiledStepPattern::compile(&p).expect_err("pattern must be rejected").to_string()
}

// ---------------------------------------------------------------------------------------------
// Brute-force reference matcher (exponential; tiny inputs only)
// ---------------------------------------------------------------------------------------------

fn same_attr(a: &TStep, b: &TStep, tool: bool, input: bool) -> bool {
    (!tool || (!a.tool.is_empty() && a.tool.eq_ignore_ascii_case(b.tool)))
        && (!input || (a.io != 0 && a.io == b.io))
}

/// Is `step` forbidden for sequence position `el` (`-1` = before the pattern, `len` = after it)?
fn forbidden(p: &StepPattern, el: isize, step: &TStep) -> bool {
    p.absent.iter().any(|r| {
        r.after.is_none_or(|a| el > a as isize)
            && r.before.is_none_or(|b| el < b as isize)
            && pred_matches(&step, &r.step)
    })
}

/// Try every way to assign `steps[pos..]` to `sequence[el..]`. `prev` is the last step consumed
/// by the most recent step element. With `fixed`, step elements must consume exactly those steps.
fn brute_rec(
    p: &StepPattern,
    steps: &[&TStep],
    el: usize,
    pos: usize,
    prev: Option<usize>,
    fixed: Option<&[(usize, usize)]>,
) -> bool {
    let n = steps.len();
    if el == p.sequence.len() {
        return if p.anchor_end {
            pos == n
        } else {
            (pos..n).all(|i| !forbidden(p, el as isize, steps[i]))
        };
    }
    let e = &p.sequence[el];
    if let Some(g) = &e.gap {
        let max = g.max_steps.map_or(n - pos, |m| (m as usize).min(n - pos));
        for c in g.min_steps as usize..=max {
            if (pos..pos + c).any(|i| forbidden(p, el as isize, steps[i])) {
                break;
            }
            if brute_rec(p, steps, el + 1, pos + c, prev, fixed) {
                return true;
            }
        }
        return false;
    }
    let pred = e.step.as_ref().unwrap();
    let min = e.min.unwrap_or(1) as usize;
    let max = if e.or_more { n } else { e.max.map_or(min.max(1), |m| m as usize) }.min(n - pos);
    for c in 0..=max {
        if c >= 1 {
            let i = pos + c - 1;
            let mut ok = pred_matches(&steps[i], pred) && !forbidden(p, el as isize, steps[i]);
            if c == 1 && (e.same_tool_as_prev || e.same_input_as_prev) {
                ok &= prev.is_some_and(|q| {
                    same_attr(steps[q], steps[i], e.same_tool_as_prev, e.same_input_as_prev)
                });
            }
            if c >= 2 && (e.repeat_same_tool || e.repeat_same_input) {
                ok &= same_attr(steps[i - 1], steps[i], e.repeat_same_tool, e.repeat_same_input);
            }
            if !ok {
                break;
            }
        }
        if c < min {
            continue;
        }
        if let Some(f) = fixed {
            let want: Vec<usize> = f.iter().filter(|(x, _)| *x == el).map(|&(_, r)| r).collect();
            if want != (pos..pos + c).collect::<Vec<_>>() {
                continue;
            }
        }
        let new_prev = if c >= 1 { Some(pos + c - 1) } else { None };
        if brute_rec(p, steps, el + 1, pos + c, new_prev, fixed) {
            return true;
        }
    }
    false
}

/// Reference semantics: does `p` match `steps`? `fixed` restricts the search to one witness
/// (pairs of sequence element and index into the `among`-filtered steps).
fn brute(p: &StepPattern, steps: &[TStep], fixed: Option<&[(usize, usize)]>) -> bool {
    let universe: Vec<&TStep> = steps
        .iter()
        .filter(|s| p.among.as_ref().is_none_or(|a| pred_matches(s, a)))
        .collect();
    let starts = if p.anchor_start { 0..=0 } else { 0..=universe.len() };
    for start in starts {
        if (0..start).any(|i| forbidden(p, -1, universe[i])) {
            break;
        }
        if brute_rec(p, &universe, 0, start, None, fixed) {
            return true;
        }
    }
    false
}

// ---------------------------------------------------------------------------------------------
// Unit tests
// ---------------------------------------------------------------------------------------------

#[test]
fn empty_trace_matches_only_patterns_that_can_be_empty() {
    assert_eq!(find(json!({"sequence": [{"gap": {}}], "anchor_start": true, "anchor_end": true}), &[]), Some(vec![]));
    assert_eq!(find(json!({"sequence": [{"step": {}, "min": 0}]}), &[]), Some(vec![]));
    assert_eq!(find(json!({"sequence": [{"step": {}}]}), &[]), None);
    assert_eq!(find(json!({"sequence": [{"gap": {"min_steps": 1}}]}), &[]), None);
    // `among` can empty a non-empty trace.
    let steps = [llm("ok"), llm("ok")];
    assert_eq!(find(json!({"sequence": [{"step": {}}], "among": {"span_type": "tool"}}), &steps), None);
}

#[test]
fn quantifier_bounds_are_exact() {
    let a3 = [tool("a", "ok", 1), tool("a", "ok", 1), tool("a", "ok", 1)];
    let anchored = |min: u32, max: Option<u32>, or_more: bool| {
        let mut el = json!({"step": {"tool_name": "a"}, "min": min, "or_more": or_more});
        if let Some(m) = max {
            el["max"] = json!(m);
        }
        find(json!({"sequence": [el], "anchor_start": true, "anchor_end": true}), &a3).is_some()
    };
    assert!(anchored(3, None, false)); // exactly 3 (max defaults to min)
    assert!(!anchored(2, None, false)); // exactly 2: one step left over
    assert!(!anchored(4, None, false));
    assert!(anchored(2, Some(3), false));
    assert!(anchored(0, Some(3), false));
    assert!(!anchored(0, Some(2), false));
    assert!(anchored(1, None, true));
    assert!(anchored(3, None, true));
    assert!(!anchored(4, None, true));
    // Unanchored: a shorter run is found inside the longer one.
    assert!(find(json!({"sequence": [{"step": {"tool_name": "a"}, "min": 2}]}), &a3).is_some());
    // min 0 defaults max to 1 (an optional single step).
    let w = find(
        json!({"sequence": [{"step": {"tool_name": "x"}, "min": 0}, {"step": {"tool_name": "a"}}], "anchor_start": true}),
        &a3,
    );
    assert_eq!(w, Some(vec![(1, 0)]));
}

#[test]
fn gaps_bound_the_distance_between_steps() {
    let steps = [tool("a", "ok", 1), llm("ok"), llm("ok"), llm("ok"), tool("b", "ok", 2)];
    let with_gap = |gap: Value| {
        find(json!({"sequence": [{"step": {"tool_name": "a"}}, {"gap": gap}, {"step": {"tool_name": "b"}}]}), &steps)
    };
    assert_eq!(with_gap(json!({})), Some(vec![(0, 0), (2, 4)]));
    assert!(with_gap(json!({"max_steps": 3})).is_some());
    assert!(with_gap(json!({"max_steps": 2})).is_none());
    assert!(with_gap(json!({"min_steps": 3, "max_steps": 3})).is_some());
    assert!(with_gap(json!({"min_steps": 4})).is_none());
    assert!(with_gap(json!({"max_steps": 0})).is_none());
    // Without a gap the two steps must be adjacent.
    assert!(find(json!({"sequence": [{"step": {"tool_name": "a"}}, {"step": {"tool_name": "b"}}]}), &steps).is_none());
    assert!(find(json!({"sequence": [{"step": {"span_type": "llm"}}, {"step": {"tool_name": "b"}}]}), &steps).is_some());
}

#[test]
fn back_references_find_retries_and_loops() {
    // search fails, the agent thinks, retries search (different input), then submit succeeds.
    let retry = [
        llm("ok"),
        tool("search", "error", 7),
        llm("ok"),
        tool("search", "ok", 8),
        tool("submit", "ok", 9),
    ];
    let p = json!({"sequence": [
        {"step": {"span_type": "tool", "status": "error"}},
        {"gap": {"max_steps": 2}},
        {"step": {"span_type": "tool"}, "same_tool_as_prev": true},
        {"gap": {}},
        {"step": {"tool_name": "submit", "status": "ok"}}
    ]});
    assert_eq!(find(p.clone(), &retry), Some(vec![(0, 1), (2, 3), (4, 4)]));
    // A different tool after the failure is not a retry.
    let mut other = retry.clone();
    other[3].tool = "lookup";
    assert_eq!(find(p, &other), None);
    // Same tool AND same input across the gap.
    let same_input = json!({"sequence": [
        {"step": {"status": "error"}},
        {"gap": {}},
        {"step": {}, "same_tool_as_prev": true, "same_input_as_prev": true}
    ]});
    assert_eq!(find(same_input.clone(), &retry), None);
    let mut identical = retry.clone();
    identical[3].io = 7;
    assert_eq!(find(same_input, &identical), Some(vec![(0, 1), (2, 3)]));

    // Adjacent reference (no gap) inside the tool-only step universe.
    let adjacent = json!({"among": {"span_type": "tool"}, "sequence": [
        {"step": {"status": "error"}},
        {"step": {"status": "ok"}, "same_tool_as_prev": true}
    ]});
    assert_eq!(find(adjacent, &retry), Some(vec![(0, 1), (1, 3)]));

    // Loop: the same tool with identical input at least 3 times in a row.
    let looped = json!({"among": {"span_type": "tool"}, "sequence": [
        {"step": {}, "min": 3, "or_more": true, "repeat_same_tool": true, "repeat_same_input": true}
    ]});
    let spin = [
        tool("search", "ok", 1),
        llm("ok"),
        tool("search", "ok", 5),
        llm("ok"),
        tool("search", "ok", 5),
        tool("search", "ok", 5),
        tool("fetch", "ok", 5),
    ];
    assert_eq!(find(looped.clone(), &spin), Some(vec![(0, 2), (0, 4), (0, 5)]));
    assert_eq!(find(looped.clone(), &spin[..5]), None);
    // Steps without a tool or without an input hash never satisfy a back-reference.
    let blanks = [llm("ok"), llm("ok"), llm("ok")];
    assert_eq!(find(json!({"sequence": [{"step": {}, "min": 3, "repeat_same_tool": true}]}), &blanks), None);
    let no_io = [tool("t", "ok", 0), tool("t", "ok", 0), tool("t", "ok", 0)];
    assert!(find(json!({"sequence": [{"step": {}, "min": 3, "repeat_same_tool": true}]}), &no_io).is_some());
    assert_eq!(find(looped, &no_io), None);
}

#[test]
fn back_reference_across_gap_uses_the_right_candidate() {
    // Two failures: only the earlier one has a same-tool step inside the gap window.
    let steps = [
        tool("a", "error", 1),
        tool("b", "error", 2),
        llm("ok"),
        tool("a", "ok", 3),
    ];
    let p = |max: u32| {
        json!({"sequence": [
            {"step": {"status": "error"}},
            {"gap": {"min_steps": 1, "max_steps": max}},
            {"step": {"status": "ok"}, "same_tool_as_prev": true}
        ]})
    };
    assert_eq!(find(p(2), &steps), Some(vec![(0, 0), (2, 3)]));
    assert_eq!(find(p(1), &steps), None);
    // An `absent` rule over the gap blocks the only candidate.
    let mut blocked = p(2);
    blocked["absent"] = json!([{"step": {"span_type": "llm"}, "after": 0, "before": 2}]);
    assert_eq!(find(blocked, &steps), None);
    // The referenced element may repeat: the reference compares with its LAST step.
    let run = [tool("a", "error", 1), tool("b", "error", 2), llm("ok"), tool("b", "ok", 3)];
    let last = json!({"anchor_start": true, "sequence": [
        {"step": {"status": "error"}, "min": 1, "or_more": true},
        {"gap": {}},
        {"step": {"status": "ok"}, "same_tool_as_prev": true}
    ]});
    assert_eq!(find(last, &run), Some(vec![(0, 0), (0, 1), (2, 3)]));
}

#[test]
fn absent_rules_express_negation() {
    let verified = [llm("ok"), tool("verify", "ok", 1), llm("ok"), tool("submit", "ok", 2)];
    let unverified = [llm("ok"), tool("search", "ok", 1), tool("submit", "ok", 2), tool("verify", "ok", 3)];
    // "submit happened without a preceding verify".
    let p = json!({
        "sequence": [{"step": {"tool_name": "submit"}}],
        "absent": [{"step": {"tool_name": "verify"}, "before": 0}]
    });
    assert_eq!(find(p.clone(), &verified), None);
    assert_eq!(find(p, &unverified), Some(vec![(0, 2)]));
    // "no step matching P between element 0 and element 2".
    let between = json!({
        "sequence": [{"step": {"span_type": "llm"}}, {"gap": {}}, {"step": {"tool_name": "submit"}}],
        "absent": [{"step": {"tool_name": "verify"}, "after": 0, "before": 2}]
    });
    // The first llm has a verify before submit, the second llm does not.
    assert_eq!(find(between.clone(), &verified), Some(vec![(0, 2), (2, 3)]));
    let only_first = [llm("ok"), tool("verify", "ok", 1), tool("submit", "ok", 2)];
    assert_eq!(find(between, &only_first), None);
    // "after the error, nothing succeeds": absent with only `after` covers the tail.
    let tail = json!({
        "sequence": [{"step": {"status": "error"}}],
        "absent": [{"step": {"status": "ok"}, "after": 0}]
    });
    assert_eq!(find(tail.clone(), &[llm("ok"), tool("a", "error", 1), llm("error")]), Some(vec![(0, 1)]));
    assert_eq!(find(tail, &[llm("ok"), tool("a", "error", 1), llm("ok")]), None);
    // No `after`/`before`: the predicate may not match any step outside... nor inside the match.
    let nowhere = json!({"sequence": [{"step": {}}], "absent": [{"step": {"status": "error"}}]});
    assert!(find(nowhere.clone(), &[llm("ok"), llm("ok")]).is_some());
    assert_eq!(find(nowhere, &[llm("ok"), llm("error")]), None);
}

#[test]
fn anchors_pin_the_match_to_trace_start_and_end() {
    // "any LLM step, then a tool error, then no further steps".
    let p = json!({
        "sequence": [{"step": {"span_type": "llm"}}, {"gap": {}}, {"step": {"span_type": "tool", "status": "error"}}],
        "anchor_end": true
    });
    let dies = [llm("ok"), tool("a", "ok", 1), tool("b", "error", 2)];
    let recovers = [llm("ok"), tool("b", "error", 2), llm("ok")];
    assert_eq!(find(p.clone(), &dies), Some(vec![(0, 0), (2, 2)]));
    assert_eq!(find(p, &recovers), None);
    let starts_with_tool = json!({"sequence": [{"step": {"span_type": "tool"}}], "anchor_start": true});
    assert_eq!(find(starts_with_tool.clone(), &dies), None);
    assert_eq!(find(starts_with_tool, &dies[1..]), Some(vec![(0, 0)]));
    // Both anchors: the pattern must cover the whole trace.
    let whole = json!({"sequence": [{"step": {"span_type": "llm"}}, {"step": {"span_type": "tool"}, "min": 2}], "anchor_start": true, "anchor_end": true});
    assert_eq!(find(whole.clone(), &dies), Some(vec![(0, 0), (1, 1), (1, 2)]));
    assert_eq!(find(whole, &recovers), None);
}

#[test]
fn witness_reports_original_step_indexes_and_earliest_end() {
    let steps = [llm("ok"), tool("a", "ok", 1), llm("ok"), tool("a", "OK", 1), tool("A", "ok", 1)];
    // Predicates and back-references compare ASCII-case-insensitively.
    let p = json!({"among": {"span_type": "TOOL"}, "sequence": [
        {"step": {"tool_name": "A", "status": "ok"}, "min": 2, "repeat_same_tool": true}
    ]});
    assert_eq!(find(p, &steps), Some(vec![(0, 1), (0, 3)]));
    // Duration range predicate.
    let mut slow = steps.to_vec();
    slow[3].duration_ms = 900;
    let d = json!({"sequence": [{"step": {"min_duration_ms": 500, "max_duration_ms": 1000}}]});
    assert_eq!(find(d.clone(), &slow), Some(vec![(0, 3)]));
    slow[3].duration_ms = 1001;
    assert_eq!(find(d, &slow), None);
}

#[test]
fn invalid_patterns_are_rejected() {
    assert!(compile_err(json!({"sequence": []})).contains("at least one element"));
    assert!(compile_err(json!({"sequence": [{}]})).contains("exactly one of"));
    assert!(compile_err(json!({"sequence": [{"step": {}, "gap": {}}]})).contains("exactly one of"));
    assert!(compile_err(json!({"sequence": [{"gap": {}, "min": 2}]})).contains("gap only takes"));
    assert!(compile_err(json!({"sequence": [{"gap": {}}, {"gap": {}}]})).contains("consecutive gaps"));
    assert!(compile_err(json!({"sequence": [{"gap": {"min_steps": 3, "max_steps": 2}}]})).contains("max_steps"));
    assert!(compile_err(json!({"sequence": [{"step": {}, "min": 3, "max": 2}]})).contains("max must be"));
    assert!(compile_err(json!({"sequence": [{"step": {}, "max": 0}]})).contains("max must be"));
    assert!(compile_err(json!({"sequence": [{"step": {}, "max": 2, "or_more": true}]})).contains("or_more"));
    // Back-references need a mandatory step element right before (at most one gap between).
    assert!(compile_err(json!({"sequence": [{"step": {}, "same_tool_as_prev": true}]})).contains("same_*_as_prev"));
    assert!(compile_err(json!({"sequence": [{"gap": {}}, {"step": {}, "same_input_as_prev": true}]})).contains("same_*_as_prev"));
    assert!(compile_err(json!({"sequence": [{"step": {}, "min": 0}, {"step": {}, "same_tool_as_prev": true}]})).contains("same_*_as_prev"));
    assert!(compile_err(json!({"sequence": [{"step": {}}, {"step": {}}, {"gap": {}}, {"gap": {"min_steps": 1}}]})).contains("consecutive gaps"));
    // Absent indexes.
    assert!(compile_err(json!({"sequence": [{"step": {}}], "absent": [{"step": {}, "before": 1}]})).contains("must index sequence"));
    assert!(compile_err(json!({"sequence": [{"step": {}}, {"step": {}}], "absent": [{"step": {}, "after": 1, "before": 1}]})).contains("must be <"));
    // Size guards.
    let many: Vec<Value> = (0..33).map(|_| json!({"step": {}})).collect();
    assert!(compile_err(json!({"sequence": many})).contains("33 elements"));
    let rules: Vec<Value> = (0..17).map(|_| json!({"step": {}})).collect();
    assert!(compile_err(json!({"sequence": [{"step": {}}], "absent": rules})).contains("17 absent rules"));
    assert!(compile_err(json!({"sequence": [{"step": {}, "min": 600}]})).contains("states"));
    assert!(compile_err(json!({"sequence": [{"gap": {"max_steps": 4_000_000_000u32}}]})).contains("states"));
    // Unknown fields are a JSON error (deny_unknown_fields), as on the rest of the request.
    assert!(serde_json::from_value::<StepPattern>(json!({"sequence": [{"step": {}, "repeat": 2}]})).is_err());
    assert!(serde_json::from_value::<StepPattern>(json!({"sequence": [{"step": {"tool": "x"}}]})).is_err());
    assert!(serde_json::from_value::<StepPattern>(json!({"seq": []})).is_err());
    // The largest legal pattern stays within the node budget.
    let biggest: Vec<Value> = (0..32).map(|_| json!({"step": {}, "min": 0, "max": 14})).collect();
    let c = CompiledStepPattern::compile(&pattern(json!({"sequence": biggest}))).unwrap();
    assert!(c.node_count() <= MAX_STEP_PATTERN_NODES + 1);
}

// ---------------------------------------------------------------------------------------------
// Differential test against the brute-force reference
// ---------------------------------------------------------------------------------------------

/// xorshift64* (same generator as `fuzz_tests.rs`).
struct Rng(u64);

impl Rng {
    fn new(salt: u64) -> Self {
        let seed = std::env::var("KURA_FUZZ_SEED")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(0x4b55_5241_2026_1203);
        Rng((seed ^ salt.wrapping_mul(0x9E37_79B9_7F4A_7C15)) | 1)
    }
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n.max(1) as u64) as usize
    }
    fn chance(&mut self, percent: usize) -> bool {
        self.below(100) < percent
    }
}

fn budget(default: usize) -> usize {
    let mult = std::env::var("KURA_FUZZ_ITERS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(1)
        .max(1);
    default * mult
}

const TOOLS: [&str; 3] = ["a", "b", "c"];
const STATUSES: [&str; 2] = ["ok", "error"];

fn random_step(rng: &mut Rng) -> TStep {
    if rng.chance(25) {
        return llm(STATUSES[rng.below(2)]);
    }
    tool(TOOLS[rng.below(3)], STATUSES[rng.below(2)], rng.below(3) as u64)
}

fn random_pred(rng: &mut Rng) -> SpanPredicate {
    let mut p = SpanPredicate::default();
    if rng.chance(45) {
        p.tool_name = Some(TOOLS[rng.below(3)].to_string());
    }
    if rng.chance(35) {
        p.status = Some(STATUSES[rng.below(2)].to_string());
    }
    if rng.chance(15) {
        p.span_type = Some(if rng.chance(50) { "tool" } else { "llm" }.to_string());
    }
    p
}

/// Patterns built around the hardest feature: a back-reference that crosses a gap which an
/// `absent` rule also constrains (uniform sampling almost never combines the three).
fn focused_pattern(rng: &mut Rng) -> Value {
    let mut first = json!({"step": serde_json::to_value(random_pred(rng)).unwrap()});
    if rng.chance(40) {
        first["min"] = json!(1 + rng.below(2));
        first["or_more"] = json!(rng.chance(50));
    }
    let gap_min = rng.below(2);
    let mut gap = json!({"min_steps": gap_min});
    if rng.chance(50) {
        gap["max_steps"] = json!(gap_min + rng.below(4));
    }
    let mut second = json!({"step": serde_json::to_value(random_pred(rng)).unwrap()});
    let by_tool = rng.chance(70);
    second["same_tool_as_prev"] = json!(by_tool);
    second["same_input_as_prev"] = json!(!by_tool || rng.chance(30));
    if rng.chance(30) {
        second["min"] = json!(rng.below(3));
        second["or_more"] = json!(rng.chance(50));
    }
    let mut seq = vec![first, json!({"gap": gap}), second];
    if rng.chance(30) {
        seq.push(json!({"step": serde_json::to_value(random_pred(rng)).unwrap(), "min": rng.below(2)}));
    }
    let mut absent = Vec::new();
    if rng.chance(75) {
        absent.push(json!({"step": serde_json::to_value(random_pred(rng)).unwrap(), "after": 0, "before": 2}));
    }
    if rng.chance(20) {
        absent.push(json!({"step": serde_json::to_value(random_pred(rng)).unwrap(), "before": rng.below(seq.len())}));
    }
    json!({"sequence": seq, "anchor_start": rng.chance(20), "anchor_end": rng.chance(20), "absent": absent})
}

fn random_pattern(rng: &mut Rng) -> Value {
    if rng.chance(30) {
        return focused_pattern(rng);
    }
    let len = 1 + rng.below(4);
    let mut seq: Vec<Value> = Vec::new();
    for _ in 0..len {
        let prev_is_gap = seq.last().is_some_and(|e: &Value| e.get("gap").is_some());
        if rng.chance(30) && !prev_is_gap {
            let min = rng.below(3);
            let mut g = json!({"min_steps": min});
            if rng.chance(55) {
                g["max_steps"] = json!(min + rng.below(3));
            }
            seq.push(json!({"gap": g}));
            continue;
        }
        let mut el = json!({"step": serde_json::to_value(random_pred(rng)).unwrap()});
        match rng.below(6) {
            0 => {}
            1 => el["min"] = json!(rng.below(3)),
            2 => {
                let min = rng.below(3);
                el["min"] = json!(min);
                el["max"] = json!(min.max(1) + rng.below(3));
            }
            3 => {
                el["min"] = json!(rng.below(3));
                el["or_more"] = json!(true);
            }
            _ => el["min"] = json!(1 + rng.below(2)),
        }
        // Back-references: only where the pattern is valid (mandatory step element before, <= 1 gap).
        let mandatory = |e: &Value| e.get("step").is_some() && e.get("min").is_none_or(|m| m.as_u64() != Some(0));
        let target_ok = match seq.len() {
            0 => false,
            1 => mandatory(&seq[0]),
            n => mandatory(&seq[n - 1]) || (seq[n - 1].get("gap").is_some() && mandatory(&seq[n - 2])),
        };
        if target_ok && rng.chance(40) {
            el["same_tool_as_prev"] = json!(rng.chance(70));
            el["same_input_as_prev"] = json!(rng.chance(40));
        }
        if rng.chance(25) {
            el["repeat_same_tool"] = json!(rng.chance(70));
            el["repeat_same_input"] = json!(rng.chance(50));
        }
        seq.push(el);
    }
    let n = seq.len();
    let mut absent: Vec<Value> = Vec::new();
    for _ in 0..rng.below(3) {
        if !rng.chance(50) {
            continue;
        }
        let mut rule = json!({"step": serde_json::to_value(random_pred(rng)).unwrap()});
        let (a, b) = (rng.below(n), rng.below(n));
        match rng.below(4) {
            0 => rule["before"] = json!(a),
            1 => rule["after"] = json!(a),
            2 if a != b => {
                rule["after"] = json!(a.min(b));
                rule["before"] = json!(a.max(b));
            }
            _ => {}
        }
        absent.push(rule);
    }
    let mut p = json!({
        "sequence": seq,
        "anchor_start": rng.chance(25),
        "anchor_end": rng.chance(25),
        "absent": absent,
    });
    if rng.chance(15) {
        p["among"] = json!({"span_type": "tool"});
    }
    p
}

#[test]
fn differential_nfa_matches_brute_force_reference() {
    let mut rng = Rng::new(0x57e9_7a77);
    let cases = budget(12_000);
    let (mut matched, mut unmatched, mut with_refs, mut with_absent) = (0usize, 0usize, 0usize, 0usize);
    for case in 0..cases {
        let pv = random_pattern(&mut rng);
        let p = pattern(pv.clone());
        let c = CompiledStepPattern::compile(&p).unwrap_or_else(|e| panic!("case {case}: generator produced an invalid pattern {pv}: {e}"));
        // Several traces per pattern, biased short so the brute force stays cheap.
        for _ in 0..3 {
            let steps: Vec<TStep> = (0..rng.below(10)).map(|_| random_step(&mut rng)).collect();
            let (rows, _) = c.rows(steps.iter());
            let expected = brute(&p, &steps, None);
            let got = c.match_rows(&rows);
            assert_eq!(
                got.is_some(),
                expected,
                "case {case}: NFA={:?} brute={expected}\npattern={pv}\nsteps={steps:?}",
                got
            );
            assert_eq!(c.is_match(&rows), expected, "case {case}: is_match disagrees\npattern={pv}\nsteps={steps:?}");
            match got {
                Some(w) => {
                    // The witness must itself be a valid assignment under the reference semantics.
                    assert!(
                        brute(&p, &steps, Some(&w)),
                        "case {case}: invalid witness {w:?}\npattern={pv}\nsteps={steps:?}"
                    );
                    assert!(w.windows(2).all(|x| x[0].0 <= x[1].0 && x[0].1 < x[1].1));
                    matched += 1;
                    let has_ref = p.sequence.iter().any(|e| {
                        e.same_tool_as_prev || e.same_input_as_prev || e.repeat_same_tool || e.repeat_same_input
                    });
                    with_refs += usize::from(has_ref);
                    with_absent += usize::from(!p.absent.is_empty());
                }
                None => unmatched += 1,
            }
        }
    }
    // Guard against a vacuous run: both outcomes and the interesting features must be exercised.
    let total = matched + unmatched;
    assert_eq!(total, cases * 3);
    assert!(matched * 10 >= total, "only {matched}/{total} cases matched");
    assert!(unmatched * 10 >= total, "only {unmatched}/{total} cases did not match");
    assert!(with_refs * 50 >= total, "only {with_refs} matches used back-references");
    assert!(with_absent * 50 >= total, "only {with_absent} matches used absent rules");
}

// ---------------------------------------------------------------------------------------------
// Worst-case behaviour
// ---------------------------------------------------------------------------------------------

/// `(a*){31} b` on a long run of `a` makes a backtracking matcher explore an exponential number
/// of splits. The NFA visits each live node once per step, so the work is bounded by
/// `steps x nodes` exactly, and doubling the trace doubles the work.
#[test]
fn pathological_pattern_costs_at_most_steps_times_nodes() {
    let mut seq: Vec<Value> = (0..31)
        .map(|_| json!({"step": {"tool_name": "a"}, "min": 0, "or_more": true, "repeat_same_tool": true}))
        .collect();
    seq.push(json!({"step": {"tool_name": "b"}}));
    let p = pattern(json!({"sequence": seq, "anchor_start": true, "anchor_end": true}));
    let c = CompiledStepPattern::compile(&p).unwrap();
    let nodes = c.node_count() as u64;

    let work_for = |n: usize| {
        let steps: Vec<TStep> = (0..n).map(|_| tool("a", "ok", 1)).collect();
        let (rows, _) = c.rows(steps.iter());
        c.work.store(0, Ordering::Relaxed);
        let started = std::time::Instant::now();
        assert!(!c.is_match(&rows), "there is no trailing b");
        (c.work.load(Ordering::Relaxed), started.elapsed())
    };
    let (w1, _) = work_for(20_000);
    let (w2, t2) = work_for(40_000);
    assert!(w1 <= 20_000 * nodes, "work {w1} exceeds steps x nodes");
    assert!(w2 <= 40_000 * nodes, "work {w2} exceeds steps x nodes");
    assert!(w2 <= 2 * w1 + nodes, "work must grow linearly with the trace: {w1} -> {w2}");
    assert!(t2.as_secs() < 20, "40k steps took {t2:?}");

    // The same holds when the pattern matches and a witness is rebuilt (two passes), and for a
    // gap-crossing back-reference over a trace where every step has a distinct tool input.
    let p = pattern(json!({"sequence": [
        {"step": {"span_type": "tool"}},
        {"gap": {}},
        {"step": {}, "same_input_as_prev": true},
        {"gap": {"min_steps": 2, "max_steps": 40}},
        {"step": {"status": "error"}, "min": 2, "max": 30}
    ]}));
    let c = CompiledStepPattern::compile(&p).unwrap();
    let n = 60_000usize;
    let mut steps: Vec<TStep> = (0..n).map(|i| tool("a", "ok", 1 + i as u64)).collect();
    let (rows, _) = c.rows(steps.iter());
    c.work.store(0, Ordering::Relaxed);
    assert!(c.match_rows(&rows).is_none());
    assert!(c.work.load(Ordering::Relaxed) <= n as u64 * c.node_count() as u64);
    // Plant one match at the very end.
    steps[n - 10].io = 7;
    steps[n - 6].io = 7;
    steps[n - 2].status = "error";
    steps[n - 1].status = "error";
    let (rows, _) = c.rows(steps.iter());
    c.work.store(0, Ordering::Relaxed);
    let w = c.match_rows(&rows).expect("planted match");
    assert_eq!(w, vec![(0, n - 10), (2, n - 6), (4, n - 2), (4, n - 1)]);
    assert!(c.work.load(Ordering::Relaxed) <= 2 * n as u64 * c.node_count() as u64);
}
