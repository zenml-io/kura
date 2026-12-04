//! Exactness of saved rules: a small independent reference evaluator compared with the real one
//! on random traces and random rules (absence, ordering with `within_ms`, `any_node`, `sequence`,
//! tool loops, `q` scoping, both `match_means`), thread rules and the `any_child` witness against
//! the same reference, verdicts unchanged by compaction, and re-evaluation after late spans
//! converging to one final verdict whatever the arrival order.

use std::collections::{BTreeMap, HashMap, HashSet};

use serde_json::{json, Value};

use crate::model::{Span, SpanPredicate, ThreadId, TraceId};
use crate::rules::{rule_from_spec, MatchMeans, RuleSpec, SavedRule};
use crate::rules_eval::{RuleDryRunRequest, RuleVerdict, Scope};
use crate::rules_tests::{fresh, ingest, open, span, spec, tick, T0};
use crate::rules_watch::{RuleWatcherConfig, WatchState};
use crate::run::hash_span_id64;

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn chance(&mut self, pct: u64) -> bool {
        self.below(100) < pct
    }
    fn pick<'a>(&mut self, xs: &[&'a str]) -> &'a str {
        xs[self.below(xs.len() as u64) as usize]
    }
}

const TOOLS: [&str; 3] = ["a", "b", "c"];

/// A random trace: one root, then up to 7 steps with random tools, statuses, tool input, parents
/// and start times on a 100 ms grid (so ties happen).
fn random_trace(rng: &mut Rng, tid: u128) -> Vec<Span> {
    let base = T0 + tid as i64 * 100_000;
    let mut root = span(tid, tid * 100, None, base, "");
    root.agent = rng.pick(&["alpha", "beta"]).into();
    let mut out = vec![root];
    for i in 1..=rng.below(8) as u128 {
        let tool = if rng.chance(25) { "" } else { rng.pick(&TOOLS) };
        let parent = out[rng.below(out.len() as u64) as usize].span_id.0;
        let mut s = span(tid, tid * 100 + i, Some(parent), base + rng.below(10) as i64 * 100, tool);
        if tool.is_empty() {
            s.span_type = "llm".into();
            s.name = "llm.chat".into();
        }
        s.agent = out[0].agent.clone();
        s.status = if rng.chance(20) { "error".into() } else { "ok".into() };
        s.tool_io_text = match rng.below(3) {
            0 => None,
            1 => Some("x".into()),
            _ => Some("y".into()),
        };
        out.push(s);
    }
    out
}

fn random_pred(rng: &mut Rng) -> Value {
    let mut p = serde_json::Map::new();
    if rng.chance(80) {
        p.insert("tool_name".into(), json!(rng.pick(&TOOLS)));
    }
    if p.is_empty() || rng.chance(25) {
        p.insert("status".into(), json!(rng.pick(&["ok", "error"])));
    }
    Value::Object(p)
}

fn random_rule(rng: &mut Rng, i: usize) -> SavedRule {
    let mut pattern = serde_json::Map::new();
    for _ in 0..1 + rng.below(2) {
        match rng.below(5) {
            0 => pattern.insert("no_node".into(), random_pred(rng)),
            1 => pattern.insert("any_node".into(), random_pred(rng)),
            2 => {
                let within = rng.chance(50).then(|| rng.below(6) * 100);
                pattern.insert("ordering".into(), json!({"first": random_pred(rng), "second": random_pred(rng), "must_precede": rng.chance(50), "within_ms": within}))
            }
            3 => pattern.insert("sequence".into(), json!((0..1 + rng.below(3)).map(|_| random_pred(rng)).collect::<Vec<_>>())),
            _ => pattern.insert("min_repeat_tool_loop".into(), json!(2 + rng.below(2))),
        };
    }
    let mut body = json!({"traces": Value::Object(pattern), "match_means": if rng.chance(50) { "violation" } else { "pass" }});
    if rng.chance(40) {
        body["q"] = json!("agent:alpha");
    }
    rule_from_spec(&format!("r{i}"), spec(&format!("r{i}"), body), T0).unwrap()
}

// ---------------------------------------------------------------------------------------------
// Independent reference: plain loops over in-memory spans, written from the documented semantics.
// ---------------------------------------------------------------------------------------------

fn ref_pred(s: &Span, p: &SpanPredicate) -> bool {
    p.tool_name.as_ref().is_none_or(|t| s.tool_name.as_deref().unwrap_or("") == t) && p.status.as_ref().is_none_or(|st| &s.status == st)
}

/// Documented step order: start time, then depth (root 0), then the span-id hash.
fn ref_steps(spans: &[Span]) -> Vec<Span> {
    let depth = |s: &Span| {
        let mut d = 0;
        let mut cur = s.parent_span_id;
        while let Some(p) = cur {
            d += 1;
            cur = spans.iter().find(|x| x.span_id == p).and_then(|x| x.parent_span_id);
        }
        d
    };
    let mut out = spans.to_vec();
    out.sort_by_key(|s| (s.start_time_ms, depth(s), hash_span_id64(s.span_id)));
    out
}

fn ref_matches(rule: &SavedRule, spans: &[Span]) -> bool {
    let p = rule.traces.as_ref().unwrap();
    let st = ref_steps(spans);
    if let Some(ref n) = p.no_node {
        if st.iter().any(|s| ref_pred(s, n)) {
            return false;
        }
    }
    if let Some(ref a) = p.any_node {
        if !st.iter().any(|s| ref_pred(s, a)) {
            return false;
        }
    }
    if !p.sequence.is_empty() {
        let mut k = 0;
        for s in &st {
            if k < p.sequence.len() && ref_pred(s, &p.sequence[k]) {
                k += 1;
            }
        }
        if k < p.sequence.len() {
            return false;
        }
    }
    if let Some(ref o) = p.ordering {
        let qualifies = |i: usize, j: usize| i < j && ref_pred(&st[i], &o.first) && o.within_ms.is_none_or(|w| (st[j].start_time_ms - st[i].start_time_ms) as u64 <= w);
        let seconds: Vec<usize> = (0..st.len()).filter(|&j| ref_pred(&st[j], &o.second)).collect();
        let ok = if o.must_precede {
            seconds.iter().any(|&j| (0..j).any(|i| qualifies(i, j)))
        } else {
            seconds.iter().any(|&j| !(0..j).any(|i| qualifies(i, j)))
        };
        if !ok {
            return false;
        }
    }
    if let Some(m) = p.min_repeat_tool_loop {
        let (mut best, mut run, mut prev) = (0, 0, None);
        for s in st.iter().filter(|s| s.tool_name.is_some() && s.tool_io_text.is_some()) {
            let key = (s.tool_name.clone(), s.tool_io_text.clone());
            run = if prev.as_ref() == Some(&key) { run + 1 } else { 1 };
            prev = Some(key);
            best = best.max(run);
        }
        if best < m {
            return false;
        }
    }
    true
}

/// Reference verdicts: `trace_id -> "pass" | "violation"` for every in-scope trace.
fn ref_verdicts(rule: &SavedRule, traces: &BTreeMap<u128, Vec<Span>>) -> BTreeMap<String, String> {
    traces
        .iter()
        .filter(|(_, sp)| rule.q.is_none() || sp.iter().any(|s| s.agent == "alpha"))
        .map(|(&tid, sp)| {
            let violation = ref_matches(rule, sp) == (rule.match_means == MatchMeans::Violation);
            (TraceId(tid).to_ulid_string(), if violation { "violation" } else { "pass" }.to_string())
        })
        .collect()
}

fn as_map(vs: &[RuleVerdict]) -> BTreeMap<String, String> {
    vs.iter().map(|v| (v.trace_id.clone().unwrap(), v.verdict.clone())).collect()
}

#[tokio::test]
async fn differential_rule_verdicts_match_independent_reference() {
    let seed = std::env::var("KURA_FUZZ_SEED").ok().and_then(|s| s.parse().ok()).unwrap_or(0x5eed_u64);
    let rounds = std::env::var("KURA_FUZZ_ITERS").ok().and_then(|s| s.parse().ok()).unwrap_or(3u64);
    let mut checked = 0usize;
    for round in 0..rounds {
        let mut rng = Rng(seed.wrapping_mul(2_654_435_761).wrapping_add(round) | 1);
        let (store, clock) = fresh();
        let k = open(&store, &clock, false).await;
        let traces: BTreeMap<u128, Vec<Span>> = (1..=60u128).map(|t| (t, random_trace(&mut rng, t))).collect();
        // Spread every trace over up to three WAL batches so traces span runs.
        let mut batches: Vec<Vec<Span>> = vec![Vec::new(); 3];
        for s in traces.values().flatten() {
            batches[rng.below(3) as usize].push(s.clone());
        }
        for b in batches.into_iter().filter(|b| !b.is_empty()) {
            ingest(&k, b).await;
        }
        if round % 2 == 1 {
            k.compact_all().await.unwrap();
        }
        let all: HashSet<TraceId> = traces.keys().map(|&t| TraceId(t)).collect();
        for i in 0..40 {
            let rule = random_rule(&mut rng, i);
            let want = ref_verdicts(&rule, &traces);
            let got = as_map(&k.judge_rule(&rule, Scope::Traces(&all), false).await.unwrap());
            assert_eq!(got, want, "seed {seed} round {round} rule {}", serde_json::to_string(&rule).unwrap());
            // The window path used by dry-run judges the same set the same way.
            let unsaved = RuleSpec { name: Some(rule.name.clone()), description: None, traces: rule.traces.clone(), threads: None, q: rule.q.clone(), match_means: rule.match_means, settled_for_ms: None, enabled: true };
            let dry = RuleDryRunRequest { rule: Some(unsaved), include_passes: true, limit: Some(1_000), ..Default::default() };
            assert_eq!(as_map(&k.dry_run_rule(&dry).await.unwrap().verdicts), want, "dry-run, rule {i}");
            checked += want.len();
        }
    }
    assert!(checked > 1_000, "only {checked} verdicts compared");
}

/// The same span, re-sent later with a changed status: the later copy wins (`dedup.rs`).
fn resend(s: &Span) -> Span {
    let mut c = s.clone();
    c.arrival_time_ms += 10_000;
    c.status = if c.status == "ok" { "error".into() } else { "ok".into() };
    c
}

#[tokio::test]
async fn verdicts_are_identical_before_and_after_compaction() {
    let mut rng = Rng(0xc0ffee);
    let (store, clock) = fresh();
    let k = open(&store, &clock, false).await;
    let traces: Vec<Vec<Span>> = (1..=40u128).map(|t| random_trace(&mut rng, t)).collect();
    for chunk in traces.chunks(7) {
        let mut b: Vec<Span> = chunk.iter().flatten().cloned().collect();
        let n = b.len();
        b.truncate(n - n / 3); // hold back a third of the spans for a later batch
        ingest(&k, b).await;
    }
    let late: Vec<Span> = traces.iter().flat_map(|t| t.iter().rev().take(2).cloned()).collect();
    ingest(&k, late.clone()).await;
    ingest(&k, late.iter().step_by(3).map(resend).collect()).await;
    let all: HashSet<TraceId> = (1..=40u128).map(TraceId).collect();
    let rules: Vec<SavedRule> = (0..30).map(|i| random_rule(&mut rng, i)).collect();
    let mut before = Vec::new();
    for r in &rules {
        before.push(k.judge_rule(r, Scope::Traces(&all), true).await.unwrap());
    }
    let report = k.compact_all().await.unwrap();
    assert!(report.runs_compacted > 1, "{report:?}");
    for (r, want) in rules.iter().zip(&before) {
        assert_eq!(&k.judge_rule(r, Scope::Traces(&all), true).await.unwrap(), want, "rule {}", r.name);
    }
}

#[tokio::test]
async fn late_span_reevaluation_converges_for_any_arrival_order() {
    let mut rng = Rng(0xfeed);
    let traces: Vec<Vec<Span>> = (1..=6u128).map(|t| random_trace(&mut rng, t)).collect();
    let all_spans: Vec<Span> = traces.iter().flatten().cloned().collect();
    let names = ["ord-within", "no-error", "seq"];
    let bodies = [
        json!({"traces": {"ordering": {"first": {"tool_name": "a"}, "second": {"tool_name": "b"}, "must_precede": false, "within_ms": 300}}, "match_means": "violation", "settled_for_ms": 0}),
        json!({"traces": {"no_node": {"status": "error"}}, "match_means": "pass", "settled_for_ms": 0}),
        json!({"traces": {"sequence": [{"tool_name": "a"}, {"tool_name": "c"}]}, "q": "agent:alpha", "match_means": "pass", "settled_for_ms": 0}),
    ];
    let mut finals: Vec<BTreeMap<(String, Option<String>), (Option<String>, Option<String>)>> = Vec::new();
    for order in 0..6 {
        let (store, clock) = fresh();
        let k = open(&store, &clock, false).await;
        for (n, b) in names.iter().zip(&bodies) {
            k.create_rule(spec(n, b.clone())).await.unwrap();
        }
        let mut st = WatchState::new(RuleWatcherConfig::default());
        tick(&k, &clock, &mut st).await;
        let mut spans = all_spans.clone();
        if order > 0 {
            for i in (1..spans.len()).rev() {
                spans.swap(i, rng.below(i as u64 + 1) as usize);
            }
        }
        // Order 0 ingests everything at once; the others arrive in random batches with a
        // watcher pass (and so a verdict) after every batch.
        let mut rest = spans.as_slice();
        while !rest.is_empty() {
            let take = if order == 0 { rest.len() } else { 1 + rng.below(4.min(rest.len() as u64)) as usize };
            ingest(&k, rest[..take].to_vec()).await;
            rest = &rest[take..];
            tick(&k, &clock, &mut st).await;
        }
        tick(&k, &clock, &mut st).await;
        let mut got = BTreeMap::new();
        for n in names {
            for a in crate::rules_tests::verdicts(&k, &format!("rule:{n}")).await {
                got.insert((n.to_string(), a.trace_id.clone()), (a.label.clone(), a.comment.clone()));
            }
        }
        finals.push(got);
    }
    assert!(!finals[0].is_empty());
    for (i, f) in finals.iter().enumerate().skip(1) {
        assert_eq!(f, &finals[0], "arrival order {i} ended with different verdicts");
    }
    let ids: HashMap<String, usize> = traces.iter().map(|t| (t[0].trace_id.to_ulid_string(), t.len())).collect();
    assert!(finals[0].keys().all(|(_, t)| t.as_ref().is_some_and(|t| ids.contains_key(t))));
}

#[tokio::test]
async fn thread_rules_and_any_child_witnesses_match_the_reference() {
    let mut rng = Rng(0x7e4d);
    let (store, clock) = fresh();
    let k = open(&store, &clock, false).await;
    // 40 random traces spread over 8 conversations.
    let mut traces: BTreeMap<u128, Vec<Span>> = BTreeMap::new();
    for t in 1..=40u128 {
        let th = ThreadId(format!("conv-{}", rng.below(8)));
        let mut sp = random_trace(&mut rng, t);
        sp.iter_mut().for_each(|s| s.thread_id = th.clone());
        traces.insert(t, sp);
    }
    ingest(&k, traces.values().flatten().cloned().collect()).await;
    let all: HashSet<TraceId> = traces.keys().map(|&t| TraceId(t)).collect();

    // Thread rule: a conversation needs at least 3 traces.
    let mut per_thread: BTreeMap<String, usize> = BTreeMap::new();
    traces.values().for_each(|sp| *per_thread.entry(sp[0].thread_id.0.clone()).or_default() += 1);
    let want: BTreeMap<String, String> = per_thread.iter().map(|(th, &n)| (th.clone(), if n >= 3 { "pass" } else { "violation" }.to_string())).collect();
    let threads = k.threads_of(&k.catalog.pin(), &all).await.unwrap();
    assert_eq!(threads, per_thread.keys().cloned().collect::<HashSet<_>>(), "threads_of finds every conversation");
    let rule = rule_from_spec("min3", spec("min3", json!({"threads": {"min_traces": 3}, "match_means": "pass"})), T0).unwrap();
    let got: BTreeMap<String, String> = k.judge_rule(&rule, Scope::Threads(&threads), true).await.unwrap().into_iter().map(|v| (v.thread_id.unwrap(), v.verdict)).collect();
    assert_eq!(got, want);

    // `any_child` witness: the first child (a span with a parent) in step order that failed.
    let rule = rule_from_spec("hidden", spec("hidden", json!({"traces": {"any_child": {"status": "error"}}, "match_means": "violation"})), T0).unwrap();
    let by_ulid: HashMap<String, u128> = traces.keys().map(|&t| (TraceId(t).to_ulid_string(), t)).collect();
    let mut named = 0;
    for v in k.judge_rule(&rule, Scope::Traces(&all), true).await.unwrap() {
        let st = ref_steps(&traces[&by_ulid[v.trace_id.as_ref().unwrap()]]);
        let culprit = st.iter().position(|s| s.parent_span_id.is_some() && s.status == "error");
        assert_eq!(v.is_violation(), culprit.is_some(), "{v:?}");
        if let Some(i) = culprit {
            // Step numbers count from 1, as `kura_get_trace` shows them (`[S1]`, `[S2]`, ...).
            assert_eq!((v.step, v.span_id.clone()), (Some(i + 1), Some(st[i].span_id.to_ulid_string())), "{v:?}");
            assert!(v.comment.contains(&format!("(step {}, span {})", i + 1, st[i].span_id.to_ulid_string())), "{}", v.comment);
            named += 1;
        }
    }
    assert!(named >= 5, "only {named} violations named a culprit");
}
