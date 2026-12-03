//! Trace variant tests (issue #15): counts add up, results do not depend on run layout, the
//! engine matches an independent reference built from the full list of spans, the step order is
//! the one `POST /v1/traces/diff` uses, and no Parquet payload bytes are read.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::ops::Range;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path as ObjPath;
use object_store::{
    GetOptions, GetRange, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, PutMultipartOptions,
    PutOptions, PutPayload, PutResult, Result as OsResult,
};
use serde_json::{json, Value};

use crate::catalog::SystemClock;
use crate::engine::{Config, Kura};
use crate::fuzz_tests::{budget, random_spans, ref_eval, ref_random_query, RefNode, Rng};
use crate::model::{Span, SpanBatch, SpanId, TraceDiffRequest, TraceId};
use crate::run::hash_span_id64;
use crate::variants::{
    apply_rename, build_sequence, first_divergence, glob_match, RenameMatch, RenameRule, SequenceBy, TraceVariantRow,
    TraceVariantsRequest, TraceVariantsResponse, VariantDeviation, VariantReference,
};

const PATH: &[&str] = &["verify_identity", "lookup_order", "issue_refund"];
const OTHER_TOOLS: &[&str] = &["escalate", "lookup_order_v2", "search_kb", "notify_user", "issue_credit"];
const BASE_MS: i64 = 1_700_000_000_000;

fn wal_only() -> Config {
    Config { auto_compact_wal_runs: 0, auto_compact_wal_rows: 0, ..Config::default() }
}

fn small_runs() -> Config {
    Config { compact_batch_max_rows: 48, max_spans_per_compacted_run: 48, ..wal_only() }
}

fn shuffle<T>(rng: &mut Rng, xs: &mut [T]) {
    for i in (1..xs.len()).rev() {
        xs.swap(i, rng.below(i + 1));
    }
}

/// Agent-like traces: a root, then tool calls that mostly follow `PATH` with skips, repeats and
/// swaps, LLM calls in between, frequent same-millisecond starts, nesting and missing parents.
/// Returns the stored winners plus losing copies (earlier `arrival_time_ms`) of some of them.
fn corpus(rng: &mut Rng, n_traces: usize) -> (Vec<Span>, Vec<Span>) {
    let mut donors = random_spans(rng, n_traces * 12).into_iter();
    let mut next_id = 7_000_000u128;
    let (mut winners, mut losers) = (Vec::new(), Vec::new());
    for t in 0..n_traces {
        let trace_id = TraceId(50_000 + t as u128);
        let base = BASE_MS + rng.below(5_000_000) as i64;
        let mut make = |rng: &mut Rng, start: i64, parent: Option<SpanId>, kind: &str, tool: Option<&str>| {
            let mut s = donors.next().unwrap();
            let dur = s.end_time_ms - s.start_time_ms;
            next_id += 1;
            s.trace_id = trace_id;
            s.span_id = SpanId(next_id);
            s.parent_span_id = parent;
            s.start_time_ms = start;
            s.end_time_ms = start + dur;
            s.span_type = kind.into();
            s.name = match kind { "agent" => "agent.run".into(), "llm" => "llm.chat".into(), _ => format!("tool.{}", tool.unwrap_or("x")) };
            s.tool_name = tool.map(str::to_owned);
            if rng.chance(5) {
                s.name = String::new();
            }
            s
        };
        let root = (!rng.chance(10)).then(|| make(rng, base, None, "agent", None));
        let root_id = root.as_ref().map(|r| r.span_id);
        winners.extend(root);
        let mut steps: Vec<&str> = Vec::new();
        for &p in PATH {
            match rng.below(20) {
                0 | 1 => {}
                2..=4 => steps.extend([p, p]),
                5 | 6 => steps.push(*rng.pick(OTHER_TOOLS)),
                _ => steps.push(p),
            }
        }
        let (mut offset, mut prev): (i64, Option<SpanId>) = (0, None);
        for tool in steps {
            if rng.chance(30) {
                let s = make(rng, base + offset, root_id, "llm", None);
                winners.push(s);
            }
            offset += *rng.pick(&[0i64, 0, 1, 10, 250]);
            let parent = match rng.below(20) {
                0..=3 => prev.or(root_id),
                4 => Some(SpanId(1)),
                _ => root_id,
            };
            let s = make(rng, base + offset, parent, "tool", Some(tool));
            prev = Some(s.span_id);
            winners.push(s);
        }
    }
    for w in &winners {
        if rng.chance(10) {
            let mut l = w.clone();
            l.arrival_time_ms -= 5_000;
            l.tool_name = l.tool_name.as_ref().map(|_| "stale_tool".into());
            l.name = "stale.name".into();
            l.status = "error".into();
            l.cost_usd = 7.0;
            l.start_time_ms -= 3_000_000;
            l.end_time_ms -= 3_000_000;
            losers.push(l);
        }
    }
    (winners, losers)
}

async fn ingest_chunks(k: &Kura, spans: &[Span], chunk: usize) {
    for c in spans.chunks(chunk.max(1)) {
        k.ingest(SpanBatch { batch_id: None, spans: c.to_vec() }).await.unwrap();
    }
}

fn rule(kind: RenameMatch, pattern: &str, replace: &str) -> RenameRule {
    RenameRule { kind, pattern: pattern.into(), replace: replace.into() }
}

fn rule_pool() -> Vec<RenameRule> {
    vec![
        rule(RenameMatch::Exact, "lookup_order_v2", "lookup_order"),
        rule(RenameMatch::Prefix, "lookup_", "lookup"),
        rule(RenameMatch::Glob, "*_kb", "kb"),
        rule(RenameMatch::Glob, "llm.*", ""),
        rule(RenameMatch::Exact, "escalate", "handoff"),
        rule(RenameMatch::Glob, "?ssue_*", "issue"),
        rule(RenameMatch::Exact, "agent", ""),
        rule(RenameMatch::Glob, "tool.*_*", "tool"),
    ]
}

/// A random request plus the reference form of its `q`.
fn random_request(rng: &mut Rng, trace_ids: &[TraceId]) -> (TraceVariantsRequest, Option<RefNode>) {
    let mut req = TraceVariantsRequest {
        sequence_by: *rng.pick(&[SequenceBy::ToolName, SequenceBy::ToolName, SequenceBy::SpanType, SequenceBy::Name]),
        collapse_repeats: rng.chance(50),
        max_steps: rng.chance(70).then(|| *rng.pick(&[1usize, 2, 3, 5, 30])),
        limit: rng.chance(60).then(|| *rng.pick(&[1usize, 3, 1000])),
        examples: rng.chance(50).then(|| *rng.pick(&[0usize, 1, 5])),
        deviation_limit: rng.chance(50).then(|| *rng.pick(&[0usize, 2, 1000])),
        ..Default::default()
    };
    let pool = rule_pool();
    for _ in 0..rng.below(4) {
        req.rename_rules.push(rng.pick(&pool).clone());
    }
    if rng.chance(40) {
        req.window_start_ms = Some(BASE_MS + rng.below(5_000_000) as i64);
        req.window_end_ms = req.window_start_ms.map(|w| w + rng.below(3_000_000) as i64);
    }
    let q = rng.chance(40).then(|| ref_random_query(rng, 2));
    req.q = q.as_ref().map(|(s, _)| s.clone());
    match rng.below(3) {
        0 => req.reference_trace_id = Some(rng.pick(trace_ids).to_ulid_string()),
        1 => {
            let vocab: Vec<&str> = PATH.iter().chain(OTHER_TOOLS).copied().collect();
            req.reference_sequence = Some((0..rng.below(5)).map(|_| (*rng.pick(&vocab)).to_string()).collect());
        }
        _ => {}
    }
    (req, q.map(|(_, n)| n))
}

// ---------- independent reference ----------

fn ref_glob(p: &[char], t: &[char]) -> bool {
    match (p.first(), t.first()) {
        (None, None) => true,
        (Some('*'), _) => ref_glob(&p[1..], t) || (!t.is_empty() && ref_glob(p, &t[1..])),
        (Some('?'), Some(_)) => ref_glob(&p[1..], &t[1..]),
        (Some(a), Some(b)) if a == b => ref_glob(&p[1..], &t[1..]),
        _ => false,
    }
}

fn ref_rename(rules: &[RenameRule], v: &str) -> Option<String> {
    for r in rules {
        let hit = match r.kind {
            RenameMatch::Exact => v == r.pattern,
            RenameMatch::Prefix => v.len() >= r.pattern.len() && v[..r.pattern.len()] == r.pattern,
            RenameMatch::Glob => ref_glob(&r.pattern.chars().collect::<Vec<_>>(), &v.chars().collect::<Vec<_>>()),
        };
        if hit {
            return (!r.replace.is_empty()).then(|| r.replace.clone());
        }
    }
    Some(v.to_owned())
}

fn ref_depth(by_id: &HashMap<SpanId, &Span>, s: &Span) -> usize {
    match s.parent_span_id {
        None => 0,
        Some(p) => by_id.get(&p).map_or(1, |ps| ref_depth(by_id, ps) + 1),
    }
}

struct RefTrace {
    tid: TraceId,
    start: i64,
    dur: i64,
    err: bool,
    cost: f64,
    seq: Vec<String>,
}

fn ref_trace(spans: &[&Span], req: &TraceVariantsRequest) -> RefTrace {
    let by_id: HashMap<SpanId, &Span> = spans.iter().map(|s| (s.span_id, *s)).collect();
    let mut ordered: Vec<&Span> = spans.to_vec();
    ordered.sort_by_key(|s| (s.start_time_ms, ref_depth(&by_id, s), hash_span_id64(s.span_id)));
    let mut seq: Vec<String> = Vec::new();
    for s in &ordered {
        let v = match req.sequence_by {
            SequenceBy::ToolName => s.tool_name.clone().unwrap_or_default(),
            SequenceBy::SpanType => s.span_type.clone(),
            SequenceBy::Name => s.name.clone(),
        };
        if v.is_empty() {
            continue;
        }
        if let Some(v) = ref_rename(&req.rename_rules, &v) {
            seq.push(v);
        }
    }
    if req.collapse_repeats {
        let mut out: Vec<String> = Vec::new();
        let mut i = 0;
        while i < seq.len() {
            let j = (i..seq.len()).find(|&j| seq[j] != seq[i]).unwrap_or(seq.len());
            let esc = seq[i].replace('\\', "\\\\").replace('+', "\\+");
            out.push(if j - i > 1 { format!("{esc}+") } else { esc });
            i = j;
        }
        seq = out;
    }
    let start = spans.iter().map(|s| s.start_time_ms).min().unwrap();
    let end = spans.iter().map(|s| s.start_time_ms + (s.end_time_ms - s.start_time_ms).max(0)).max().unwrap();
    RefTrace {
        tid: spans[0].trace_id,
        start,
        dur: end - start,
        err: spans.iter().any(|s| s.status == "error" || s.status == "timeout"),
        cost: ordered.iter().map(|s| s.cost_usd).sum(),
        seq,
    }
}

/// The response computed from the full list of stored (winning) spans.
fn reference(winners: &[Span], req: &TraceVariantsRequest, q: Option<&RefNode>) -> TraceVariantsResponse {
    let max_steps = req.max_steps.unwrap_or(30).clamp(1, 200);
    let (limit, examples, dev_limit) =
        (req.limit.unwrap_or(20).clamp(1, 1000), req.examples.unwrap_or(3).min(20), req.deviation_limit.unwrap_or(50).min(1000));
    let mut by_trace: BTreeMap<TraceId, Vec<&Span>> = BTreeMap::new();
    for s in winners {
        by_trace.entry(s.trace_id).or_default().push(s);
    }
    let filtered = req.q.is_some() || req.window_start_ms.is_some() || req.window_end_ms.is_some();
    let in_window = |s: &Span| req.window_start_ms.is_none_or(|w| s.start_time_ms >= w) && req.window_end_ms.is_none_or(|w| s.start_time_ms <= w);
    let selected: Vec<RefTrace> = by_trace
        .values()
        .filter(|spans| !filtered || spans.iter().any(|s| in_window(s) && q.is_none_or(|n| ref_eval(n, s))))
        .map(|spans| ref_trace(spans, req))
        .collect();
    let scanned: usize = by_trace.iter().filter(|(t, _)| selected.iter().any(|r| r.tid == **t)).map(|(_, v)| v.len()).sum();
    let total = selected.len() as u64;
    let mut groups: BTreeMap<(Vec<String>, bool), Vec<&RefTrace>> = BTreeMap::new();
    for r in &selected {
        let cut = r.seq.len().min(max_steps);
        groups.entry((r.seq[..cut].to_vec(), r.seq.len() > cut)).or_default().push(r);
    }
    let mut rows: Vec<TraceVariantRow> = groups
        .into_iter()
        .map(|((sequence, truncated), members)| {
            let n = members.len();
            let mut durs: Vec<i64> = members.iter().map(|m| m.dur).collect();
            durs.sort();
            let mut newest: Vec<&&RefTrace> = members.iter().collect();
            newest.sort_by(|a, b| b.start.cmp(&a.start).then(a.tid.cmp(&b.tid)));
            let errs = members.iter().filter(|m| m.err).count() as u64;
            TraceVariantRow {
                sequence,
                truncated,
                trace_count: n as u64,
                share: n as f64 / total as f64,
                error_count: errs,
                error_rate: errs as f64 / n as f64,
                p50_duration_ms: durs[(((n - 1) as f64) * 0.5).round() as usize],
                avg_cost_usd: members.iter().map(|m| m.cost).sum::<f64>() / n as f64,
                example_trace_ids: newest.iter().take(examples).map(|m| m.tid.to_ulid_string()).collect(),
            }
        })
        .collect();
    rows.sort_by(|a, b| b.trace_count.cmp(&a.trace_count).then(a.sequence.cmp(&b.sequence)).then(a.truncated.cmp(&b.truncated)));
    let distinct = rows.len() as u64;
    let other_traces = rows.iter().skip(limit).map(|r| r.trace_count).sum();
    rows.truncate(limit);
    let refseq = match (&req.reference_trace_id, &req.reference_sequence) {
        (Some(t), _) => {
            let tid = TraceId::parse(t).unwrap();
            Some((ref_trace(&by_trace[&tid], req).seq, Some(tid.to_ulid_string())))
        }
        (None, Some(s)) => Some((s.clone(), None)),
        _ => None,
    };
    let reference = refseq.map(|(sequence, trace_id)| {
        let mut devs = Vec::new();
        for r in &selected {
            let i = (0..r.seq.len().max(sequence.len())).find(|&i| r.seq.get(i) != sequence.get(i));
            let Some(i) = i else { continue };
            let kind = match (sequence.get(i), r.seq.get(i)) {
                (Some(_), Some(_)) => "different_step",
                (Some(_), None) => "missing_step",
                _ => "extra_step",
            };
            devs.push(VariantDeviation {
                trace_id: r.tid.to_ulid_string(),
                divergence_index: i,
                kind: kind.into(),
                expected: sequence.get(i).cloned(),
                actual: r.seq.get(i).cloned(),
                steps: r.seq.len(),
                error: r.err,
                duration_ms: r.dur,
                cost_usd: r.cost,
            });
        }
        devs.sort_by(|a, b| (a.divergence_index, &a.trace_id).cmp(&(b.divergence_index, &b.trace_id)));
        let n = devs.len() as u64;
        let truncated = devs.len() > dev_limit;
        devs.truncate(dev_limit);
        VariantReference { sequence, trace_id, matching_traces: total - n, deviating_traces: n, deviations: devs, deviations_truncated: truncated }
    });
    TraceVariantsResponse {
        sequence_by: serde_json::to_value(req.sequence_by).unwrap().as_str().unwrap().into(),
        collapse_repeats: req.collapse_repeats,
        max_steps,
        total_traces: total,
        distinct_variants: distinct,
        other_variants: distinct - rows.len() as u64,
        other_traces,
        variants: rows,
        spans_scanned: scanned as u64,
        reference,
    }
}

/// Round floats so sums accumulated in a different order compare equal.
fn norm(v: Value) -> Value {
    match v {
        Value::Number(n) if n.is_f64() => json!((n.as_f64().unwrap() * 1e9).round() / 1e9),
        Value::Array(a) => Value::Array(a.into_iter().map(norm).collect()),
        Value::Object(o) => Value::Object(o.into_iter().map(|(k, v)| (k, norm(v))).collect()),
        v => v,
    }
}

fn js<T: serde::Serialize>(x: &T) -> Value {
    norm(serde_json::to_value(x).unwrap())
}

fn check_counts(r: &TraceVariantsResponse, ctx: &str) {
    assert_eq!(r.distinct_variants, r.variants.len() as u64 + r.other_variants, "{ctx}");
    let counted: u64 = r.variants.iter().map(|v| v.trace_count).sum::<u64>() + r.other_traces;
    assert_eq!(counted, r.total_traces, "trace counts must add up to the selected traces: {ctx}");
    if r.other_variants == 0 && r.total_traces > 0 {
        let share: f64 = r.variants.iter().map(|v| v.share).sum();
        assert!((share - 1.0).abs() < 1e-9, "shares must sum to 1, got {share}: {ctx}");
    }
    if let Some(ref rf) = r.reference {
        assert_eq!(rf.matching_traces + rf.deviating_traces, r.total_traces, "{ctx}");
    }
}

// ---------- the three checks from the issue ----------

#[tokio::test]
async fn variant_counts_add_up_to_selected_traces() {
    let mut rng = Rng::new(151);
    let (winners, losers) = corpus(&mut rng, 120);
    let k = Kura::open_in_memory(wal_only()).await.unwrap();
    ingest_chunks(&k, &winners, 40).await;
    ingest_chunks(&k, &losers, 40).await;
    let all = k.trace_variants(&TraceVariantsRequest::default()).await.unwrap();
    assert_eq!(all.total_traces, 120);
    assert!(all.distinct_variants > 3, "corpus should produce several variants: {}", all.distinct_variants);
    check_counts(&all, "default");
    let ids: Vec<TraceId> = (0..120).map(|t| TraceId(50_000 + t)).collect();
    for round in 0..budget(30) {
        let (req, _) = random_request(&mut rng, &ids);
        let r = k.trace_variants(&req).await.unwrap();
        check_counts(&r, &format!("round {round}: {req:?}"));
    }
}

#[tokio::test]
async fn variants_are_invariant_to_run_layout() {
    let mut rng = Rng::new(152);
    let (winners, losers) = corpus(&mut rng, 90);
    let mut mixed: Vec<Span> = winners.iter().chain(&losers).cloned().collect();
    shuffle(&mut rng, &mut mixed);
    let many = Kura::open_in_memory(wal_only()).await.unwrap();
    ingest_chunks(&many, &mixed, 7).await;
    let one = Kura::open_in_memory(wal_only()).await.unwrap();
    ingest_chunks(&one, &mixed, 64).await;
    one.compact_all().await.unwrap();
    let several = Kura::open_in_memory(small_runs()).await.unwrap();
    ingest_chunks(&several, &mixed, 11).await;
    several.compact_all().await.unwrap();
    let runs = |k: &Kura| k.pin_manifest().live_runs.len();
    assert!(runs(&many) > 20 && runs(&one) == 1 && runs(&several) > 2, "{} {} {}", runs(&many), runs(&one), runs(&several));
    let ids: Vec<TraceId> = (0..90).map(|t| TraceId(50_000 + t)).collect();
    for round in 0..budget(40) {
        let (req, _) = random_request(&mut rng, &ids);
        let a = serde_json::to_value(many.trace_variants(&req).await.unwrap()).unwrap();
        let b = serde_json::to_value(one.trace_variants(&req).await.unwrap()).unwrap();
        let c = serde_json::to_value(several.trace_variants(&req).await.unwrap()).unwrap();
        assert_eq!(a, b, "many WAL runs vs one compacted run, round {round}: {req:?}");
        assert_eq!(a, c, "many WAL runs vs several compacted runs, round {round}: {req:?}");
    }
}

#[tokio::test]
async fn differential_variants_match_reference_from_full_span_list() {
    let mut rng = Rng::new(153);
    let (winners, losers) = corpus(&mut rng, 100);
    let k = Kura::open_in_memory(small_runs()).await.unwrap();
    let mut mixed: Vec<Span> = winners.iter().chain(&losers).cloned().collect();
    shuffle(&mut rng, &mut mixed);
    ingest_chunks(&k, &mixed, 23).await;
    let ids: Vec<TraceId> = (0..100).map(|t| TraceId(50_000 + t)).collect();
    let total = budget(80);
    let mut with_reference = 0;
    for round in 0..total {
        if round == total / 2 {
            k.compact_all().await.unwrap();
        }
        let (req, q) = random_request(&mut rng, &ids);
        let got = k.trace_variants(&req).await.unwrap();
        let want = reference(&winners, &req, q.as_ref());
        assert_eq!(js(&got), js(&want), "round {round}: {req:?}");
        check_counts(&got, &format!("round {round}"));
        with_reference += usize::from(got.reference.as_ref().is_some_and(|r| r.deviating_traces > 0));
    }
    assert!(with_reference > total / 10, "campaign should exercise deviations ({with_reference}/{total})");
}

// ---------- step order matches `POST /v1/traces/diff` ----------

#[tokio::test]
async fn step_order_matches_trace_diff() {
    let mut rng = Rng::new(154);
    let (winners, losers) = corpus(&mut rng, 40);
    let k = Kura::open_in_memory(small_runs()).await.unwrap();
    ingest_chunks(&k, &winners, 9).await;
    ingest_chunks(&k, &losers, 9).await;
    for t in 0..40u128 {
        let tid = TraceId(50_000 + t).to_ulid_string();
        let diff = k.diff_traces(&TraceDiffRequest { trace_a: tid.clone(), trace_b: tid.clone(), align: false }).await.unwrap();
        for by in [SequenceBy::Name, SequenceBy::ToolName] {
            let req = TraceVariantsRequest { sequence_by: by, max_steps: Some(200), reference_trace_id: Some(tid.clone()), ..Default::default() };
            let got = k.trace_variants(&req).await.unwrap().reference.unwrap().sequence;
            let want: Vec<String> = match by {
                SequenceBy::Name => diff.steps_a.iter().map(|s| s.name.clone()).filter(|n| !n.is_empty()).collect(),
                _ => diff.tool_sequence_a.clone(),
            };
            assert_eq!(got, want, "trace {tid} by {by:?}");
        }
    }
}

// ---------- zero Parquet payload reads ----------

/// `InMemory` wrapper that records every ranged read.
#[derive(Default)]
struct RecordingStore {
    inner: InMemory,
    reads: Mutex<Vec<(String, Range<u64>)>>,
}

impl RecordingStore {
    fn note(&self, loc: &ObjPath, r: Range<u64>) {
        self.reads.lock().unwrap().push((loc.to_string(), r));
    }
}

impl fmt::Debug for RecordingStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "RecordingStore")
    }
}

impl fmt::Display for RecordingStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "RecordingStore")
    }
}

#[async_trait]
impl ObjectStore for RecordingStore {
    async fn put_opts(&self, l: &ObjPath, p: PutPayload, o: PutOptions) -> OsResult<PutResult> {
        self.inner.put_opts(l, p, o).await
    }
    async fn put_multipart_opts(&self, l: &ObjPath, o: PutMultipartOptions) -> OsResult<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(l, o).await
    }
    async fn get_opts(&self, l: &ObjPath, o: GetOptions) -> OsResult<GetResult> {
        match o.range {
            Some(GetRange::Bounded(ref r)) => self.note(l, r.clone()),
            _ => self.note(l, 0..u64::MAX),
        }
        self.inner.get_opts(l, o).await
    }
    async fn get_range(&self, l: &ObjPath, r: Range<u64>) -> OsResult<Bytes> {
        self.note(l, r.clone());
        self.inner.get_range(l, r).await
    }
    async fn get_ranges(&self, l: &ObjPath, rs: &[Range<u64>]) -> OsResult<Vec<Bytes>> {
        rs.iter().for_each(|r| self.note(l, r.clone()));
        self.inner.get_ranges(l, rs).await
    }
    async fn delete(&self, l: &ObjPath) -> OsResult<()> {
        self.inner.delete(l).await
    }
    fn list(&self, p: Option<&ObjPath>) -> BoxStream<'static, OsResult<ObjectMeta>> {
        self.inner.list(p)
    }
    async fn list_with_delimiter(&self, p: Option<&ObjPath>) -> OsResult<ListResult> {
        self.inner.list_with_delimiter(p).await
    }
    async fn copy(&self, f: &ObjPath, t: &ObjPath) -> OsResult<()> {
        self.inner.copy(f, t).await
    }
    async fn copy_if_not_exists(&self, f: &ObjPath, t: &ObjPath) -> OsResult<()> {
        self.inner.copy_if_not_exists(f, t).await
    }
}

/// Byte ranges of every live run's payload column chunks (`prompt`, `completion`,
/// `tool_io_text`), read from the Parquet footer kept in the `routes` sidecar.
async fn payload_regions(k: &Kura) -> Vec<(String, Range<u64>)> {
    let mut out = Vec::new();
    for run in &k.pin_manifest().live_runs {
        let routes = crate::run::load_routes(&k.io, run).await.unwrap();
        let md = crate::run::decode_footer_metadata(&routes.parquet_footer_bytes).unwrap();
        for rg in md.row_groups() {
            for col in rg.columns() {
                if ["prompt", "completion", "tool_io_text"].contains(&col.column_path().string().as_str()) {
                    let (off, len) = col.byte_range();
                    out.push((run.object_key.clone(), run.parquet.offset + off..run.parquet.offset + off + len));
                }
            }
        }
    }
    assert!(!out.is_empty(), "every run has payload columns");
    out
}

/// Recorded reads that overlap a payload column chunk.
fn parquet_reads(regions: &[(String, Range<u64>)], store: &RecordingStore) -> Vec<(String, Range<u64>)> {
    let reads = store.reads.lock().unwrap();
    reads
        .iter()
        .filter(|(key, r)| regions.iter().any(|(k, g)| key.ends_with(k.as_str()) && r.start < g.end && r.end > g.start))
        .cloned()
        .collect()
}

#[tokio::test]
async fn variants_read_no_parquet_payload_bytes() {
    let mut rng = Rng::new(155);
    let (winners, losers) = corpus(&mut rng, 30);
    let store = Arc::new(RecordingStore::default());
    let cfg = || Config { cache_max_bytes: 0, disk_cache_dir: None, ..wal_only() };
    let open = || Kura::open_with_store_and_clock(cfg(), store.clone(), Arc::new(SystemClock));
    let writer = open().await.unwrap();
    ingest_chunks(&writer, &winners, 10).await;
    ingest_chunks(&writer, &losers, 10).await;
    let regions = payload_regions(&writer).await;
    drop(writer);
    let tid = TraceId(50_003).to_ulid_string();
    let reqs = [
        TraceVariantsRequest::default(),
        TraceVariantsRequest { sequence_by: SequenceBy::Name, collapse_repeats: true, reference_trace_id: Some(tid.clone()), ..Default::default() },
        TraceVariantsRequest { q: Some("status:error OR agent:support-triage".into()), window_start_ms: Some(BASE_MS), window_end_ms: Some(BASE_MS + 4_000_000), ..Default::default() },
    ];
    for req in &reqs {
        // A fresh engine per request, so every sidecar is read from the store, not a cache.
        let k = open().await.unwrap();
        store.reads.lock().unwrap().clear();
        let r = k.trace_variants(req).await.unwrap();
        assert!(r.total_traces > 0, "{req:?}");
        assert!(!store.reads.lock().unwrap().is_empty(), "the test must see the sidecar reads");
        assert_eq!(parquet_reads(&regions, &store), Vec::new(), "variants must not read Parquet payload columns: {req:?}");
    }
    // Control: loading full spans reads the payload columns, so the detector works.
    let k = open().await.unwrap();
    store.reads.lock().unwrap().clear();
    k.diff_traces(&TraceDiffRequest { trace_a: tid.clone(), trace_b: tid, align: false }).await.unwrap();
    assert!(!parquet_reads(&regions, &store).is_empty(), "a trace diff should read payload column chunks");
}

// ---------- validation and small units ----------

#[tokio::test]
async fn invalid_requests_are_rejected() {
    let mut rng = Rng::new(156);
    let (winners, _) = corpus(&mut rng, 5);
    let k = Kura::open_in_memory(wal_only()).await.unwrap();
    ingest_chunks(&k, &winners, 100).await;
    let bad = [
        TraceVariantsRequest { window_start_ms: Some(10), window_end_ms: Some(5), ..Default::default() },
        TraceVariantsRequest { reference_sequence: Some(vec![]), reference_trace_id: Some(TraceId(50_000).to_ulid_string()), ..Default::default() },
        TraceVariantsRequest { reference_trace_id: Some(TraceId(9).to_ulid_string()), ..Default::default() },
        TraceVariantsRequest { reference_trace_id: Some("not-a-trace".into()), ..Default::default() },
        TraceVariantsRequest { rename_rules: vec![rule(RenameMatch::Exact, "", "x")], ..Default::default() },
        TraceVariantsRequest { rename_rules: vec![rule(RenameMatch::Glob, "*", "x"); 65], ..Default::default() },
        TraceVariantsRequest { q: Some("((".into()), ..Default::default() },
    ];
    for req in &bad {
        assert!(k.trace_variants(req).await.is_err(), "{req:?}");
    }
    let unknown = serde_json::from_value::<TraceVariantsRequest>(json!({"sequence": "tool_name"}));
    assert!(unknown.is_err(), "unknown fields are rejected");
    let alias: TraceVariantsRequest = serde_json::from_value(json!({"by": "span_type", "rename_rules": [{"pattern": "a", "replace": "b"}]})).unwrap();
    assert_eq!((alias.sequence_by, alias.rename_rules[0].kind), (SequenceBy::SpanType, RenameMatch::Exact));
    let empty = Kura::open_in_memory(wal_only()).await.unwrap();
    let r = empty.trace_variants(&TraceVariantsRequest { reference_sequence: Some(vec!["a".into()]), ..Default::default() }).await.unwrap();
    assert_eq!((r.total_traces, r.variants.len()), (0, 0));
}

#[test]
fn glob_rename_collapse_and_divergence_units() {
    for (p, t, want) in [
        ("*", "", true), ("a*c", "abbbc", true), ("a*c", "abbbd", false), ("?b", "ab", true), ("?b", "b", false),
        ("*_kb", "search_kb", true), ("a*b*c", "aXbYbZc", true), ("**", "x", true), ("café?", "cafés", true),
    ] {
        assert_eq!(glob_match(p, t), want, "{p} vs {t}");
        assert_eq!(ref_glob(&p.chars().collect::<Vec<_>>(), &t.chars().collect::<Vec<_>>()), want, "ref {p} vs {t}");
    }
    let rules = vec![rule(RenameMatch::Prefix, "lookup_", "lookup"), rule(RenameMatch::Exact, "noise", ""), rule(RenameMatch::Exact, "lookup_x", "never")];
    assert_eq!(apply_rename(&rules, "lookup_x"), Some("lookup"), "first matching rule wins");
    assert_eq!(apply_rename(&rules, "noise"), None);
    assert_eq!(apply_rename(&rules, "other"), Some("other"));
    let raw = ["a", "a", "a", "", "b", "noise", "a", "lookup_1", "lookup_2"];
    assert_eq!(build_sequence(raw, &rules, false), ["a", "a", "a", "b", "a", "lookup", "lookup"]);
    assert_eq!(build_sequence(raw, &rules, true), ["a+", "b", "a", "lookup+"]);
    let s = |xs: &[&str]| xs.iter().map(|x| x.to_string()).collect::<Vec<_>>();
    assert_eq!(first_divergence(&s(&["a", "b"]), &s(&["a", "b"])), None);
    assert_eq!(first_divergence(&s(&["a", "c"]), &s(&["a", "b"])), Some((1, "different_step")));
    assert_eq!(first_divergence(&s(&["a"]), &s(&["a", "b"])), Some((1, "missing_step")));
    assert_eq!(first_divergence(&s(&["a", "b", "c"]), &s(&["a", "b"])), Some((2, "extra_step")));
}

#[tokio::test]
async fn issue_example_finds_the_risky_shortcut() {
    let k = Kura::open_in_memory(wal_only()).await.unwrap();
    let mut rng = Rng::new(157);
    let mut donors = random_spans(&mut rng, 400).into_iter();
    let mut spans = Vec::new();
    let mut id = 1u128;
    for t in 0..60u128 {
        let path: &[&str] = if t % 10 == 0 { &["lookup_order", "issue_refund"] } else { PATH };
        for (i, tool) in path.iter().enumerate() {
            let mut s = donors.next().unwrap();
            id += 1;
            (s.trace_id, s.span_id, s.parent_span_id) = (TraceId(900 + t), SpanId(id), None);
            (s.span_type, s.tool_name, s.name) = ("tool".into(), Some((*tool).into()), (*tool).into());
            s.start_time_ms = BASE_MS + (t as i64) * 1_000 + i as i64;
            s.end_time_ms = s.start_time_ms + 5;
            s.status = if t % 10 == 0 && i == 1 { "error".into() } else { "ok".into() };
            spans.push(s);
        }
    }
    ingest_chunks(&k, &spans, 50).await;
    let r = k.trace_variants(&TraceVariantsRequest { reference_sequence: Some(PATH.iter().map(|s| s.to_string()).collect()), ..Default::default() }).await.unwrap();
    assert_eq!(r.variants.len(), 2);
    assert_eq!((r.variants[0].trace_count, r.variants[0].error_rate), (54, 0.0));
    assert_eq!((r.variants[1].sequence.clone(), r.variants[1].error_rate), (vec!["lookup_order".to_string(), "issue_refund".into()], 1.0));
    let rf = r.reference.unwrap();
    assert_eq!((rf.matching_traces, rf.deviating_traces), (54, 6));
    let d = &rf.deviations[0];
    assert_eq!((d.divergence_index, d.kind.as_str(), d.expected.as_deref(), d.actual.as_deref()), (0, "different_step", Some("verify_identity"), Some("lookup_order")));
    let ids: HashSet<String> = rf.deviations.iter().map(|d| d.trace_id.clone()).collect();
    assert_eq!(ids.len(), 6);
}

#[tokio::test]
async fn mcp_kura_trace_variants_end_to_end() {
    let k = Kura::open_in_memory(wal_only()).await.unwrap();
    let mut rng = Rng::new(158);
    ingest_chunks(&k, &corpus(&mut rng, 12).0, 100).await;
    let list = crate::mcp::handle_rpc_value(&k, json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})).await.unwrap();
    let tools = list["result"]["tools"].as_array().unwrap();
    assert!(tools.iter().any(|t| t["name"] == "kura_trace_variants"), "{list}");
    let call = json!({"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "kura_trace_variants", "arguments": {
        "by": "tool_name", "collapse_repeats": true, "rename_rules": [{"match": "glob", "pattern": "lookup_order*", "replace": "lookup"}],
        "reference_sequence": ["verify_identity", "lookup", "issue_refund"]}}});
    let resp = crate::mcp::handle_rpc_value(&k, call).await.unwrap();
    assert_eq!(resp["result"]["isError"], false, "{resp}");
    let body: Value = serde_json::from_str(resp["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(body["total_traces"], 12, "{body}");
    assert!(body["reference"]["deviations"].is_array(), "{body}");
    let bad = json!({"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {"name": "kura_trace_variants", "arguments": {"nope": 1}}});
    assert_eq!(crate::mcp::handle_rpc_value(&k, bad).await.unwrap()["result"]["isError"], true);
    let schema = &tools.iter().find(|t| t["name"] == "kura_trace_variants").unwrap()["inputSchema"]["properties"];
    assert!(schema.get("by").is_some(), "MCP inputSchema must list the documented `by` alias");
}

#[tokio::test]
async fn parent_cycle_step_order_matches_diff_and_survives_compaction() {
    let k = Kura::open_in_memory(wal_only()).await.unwrap();
    let mut rng = Rng::new(159);
    let mut donors = random_spans(&mut rng, 4).into_iter();
    let tid = TraceId(7001);
    let (sa_id, sb_id) = (SpanId(101), SpanId(102));
    let mut sa = donors.next().unwrap();
    (sa.trace_id, sa.span_id, sa.parent_span_id) = (tid, sa_id, Some(sb_id));
    (sa.span_type, sa.tool_name, sa.name) = ("tool".into(), Some("alpha".into()), "alpha".into());
    (sa.start_time_ms, sa.end_time_ms) = (BASE_MS, BASE_MS + 10);
    let mut sb = donors.next().unwrap();
    (sb.trace_id, sb.span_id, sb.parent_span_id) = (tid, sb_id, Some(sa_id));
    (sb.span_type, sb.tool_name, sb.name) = ("tool".into(), Some("beta".into()), "beta".into());
    (sb.start_time_ms, sb.end_time_ms) = (BASE_MS, BASE_MS + 10);
    // Ingest into two separate WAL runs so run order differs from compacted order.
    ingest_chunks(&k, &[sa], 1).await;
    ingest_chunks(&k, &[sb], 1).await;

    let req = TraceVariantsRequest::default();
    let before = k.trace_variants(&req).await.unwrap();
    let diff = k.diff_traces(&crate::model::TraceDiffRequest {
        trace_a: tid.to_ulid_string(),
        trace_b: tid.to_ulid_string(),
        align: false,
    }).await.unwrap();
    let diff_tools: Vec<String> = diff.steps_a.iter().filter_map(|s| s.tool_name.clone()).collect();
    assert_eq!(before.variants[0].sequence, diff_tools, "variants must match diff on cyclic parents");
    k.compact_all().await.unwrap();
    let after = k.trace_variants(&req).await.unwrap();
    assert_eq!(before.variants[0].sequence, after.variants[0].sequence, "compaction must not flip cycle order");
}

#[tokio::test]
async fn collapse_repeats_never_merges_literal_plus_with_repeated_steps() {
    let k = Kura::open_in_memory(wal_only()).await.unwrap();
    let mut rng = Rng::new(160);
    let mut donors = random_spans(&mut rng, 6).into_iter();
    let mut mk = |tid: u128, sid: u128, tool: &str, ts: i64| {
        let mut s = donors.next().unwrap();
        (s.trace_id, s.span_id, s.parent_span_id) = (TraceId(tid), SpanId(sid), None);
        (s.span_type, s.tool_name, s.name) = ("tool".into(), Some(tool.into()), tool.into());
        (s.start_time_ms, s.end_time_ms) = (ts, ts + 5);
        s
    };
    ingest_chunks(&k, &[
        mk(8001, 1, "A", BASE_MS),
        mk(8001, 2, "A", BASE_MS + 1),
        mk(8002, 3, "A+", BASE_MS + 2),
    ], 10).await;
    let r = k.trace_variants(&TraceVariantsRequest {
        collapse_repeats: true,
        reference_sequence: Some(vec!["A+".into()]),
        ..Default::default()
    }).await.unwrap();
    assert_eq!(r.variants.len(), 2, "collapsed [A, A] and literal [A+] must stay distinct");
    let rf = r.reference.unwrap();
    assert_eq!((rf.matching_traces, rf.deviating_traces), (1, 1));
    assert_eq!(rf.deviations[0].actual.as_deref(), Some("A\\+"));
}

#[tokio::test]
async fn split_run_window_pruned_trace_keeps_all_earlier_spans() {
    let k = Kura::open_in_memory(wal_only()).await.unwrap();
    let mut rng = Rng::new(161);
    let mut donors = random_spans(&mut rng, 4).into_iter();
    let tid = TraceId(8100);
    let mut s1 = donors.next().unwrap();
    (s1.trace_id, s1.span_id, s1.parent_span_id) = (tid, SpanId(1), None);
    (s1.span_type, s1.tool_name, s1.name) = ("tool".into(), Some("early_step".into()), "early_step".into());
    (s1.start_time_ms, s1.end_time_ms) = (BASE_MS + 50, BASE_MS + 55);
    let mut s2 = donors.next().unwrap();
    (s2.trace_id, s2.span_id, s2.parent_span_id) = (tid, SpanId(2), Some(SpanId(1)));
    (s2.span_type, s2.tool_name, s2.name) = ("tool".into(), Some("late_step".into()), "late_step".into());
    (s2.start_time_ms, s2.end_time_ms) = (BASE_MS + 200, BASE_MS + 205);
    // Run 1 sits entirely before window_start_ms; Run 2 holds the matching in-window span.
    ingest_chunks(&k, &[s1], 1).await;
    ingest_chunks(&k, &[s2], 1).await;
    let r = k.trace_variants(&TraceVariantsRequest {
        q: Some("tool_name:late_step".into()),
        window_start_ms: Some(BASE_MS + 150),
        window_end_ms: Some(BASE_MS + 250),
        ..Default::default()
    }).await.unwrap();
    assert_eq!(r.total_traces, 1);
    assert_eq!(r.variants[0].sequence, vec!["early_step", "late_step"]);
}

#[tokio::test]
async fn http_variants_rejects_invalid_inputs_with_400() {
    let k = std::sync::Arc::new(Kura::open_in_memory(wal_only()).await.unwrap());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = crate::server::router(k.clone());
    let srv = tokio::spawn(async move { let _ = axum::serve(listener, app).await; });
    for body in [
        r#"{"limit": 0}"#,
        r#"{"max_steps": 201}"#,
        r#"{"limit": -1}"#,
        r#"{"unknown_field": true}"#,
        r#"{"rename_rules": [{"match": "regex", "pattern": "a", "replace": "b"}]}"#,
    ] {
        let raw = format!(
            "POST /v1/traces/variants HTTP/1.1\r\nHost: 127.0.0.1\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        );
        let (status, _) = crate::auth_tests::send_raw(addr, &raw, true).await;
        assert_eq!(status, 400, "expected 400 for {body}");
    }
    crate::auth_tests::stop(k, srv).await;
}
