//! Tests for the trajectory aligner (`"align": true` on `POST /v1/traces/diff`).

use serde_json::{json, Value};

use crate::engine::{Config, Kura};
use crate::mcp::handle_rpc_value;
use crate::model::{Span, SpanBatch, SpanId, ThreadId, TraceDiffRequest, TraceId, TraceStepSummary};
use crate::trace_align::{align_steps, TraceAlignment, MAX_ALIGN_CELLS, MAX_EDIT_SCRIPT_OPS};

/// `"search"` is a tool step, `"llm"` an LLM step; `!` marks status error, `#n` sets the input hash.
fn step(spec: &str) -> TraceStepSummary {
    let (body, io) = spec.split_once('#').map_or((spec, 0), |(b, h)| (b, h.parse().unwrap()));
    let (name, status) = body.strip_suffix('!').map_or((body, "ok"), |n| (n, "error"));
    let is_llm = name == "llm";
    TraceStepSummary {
        step_index: 0,
        step: 1,
        span_id: String::new(),
        agent: "agent".into(),
        name: if is_llm { "llm.chat".into() } else { format!("tool.{name}") },
        span_type: if is_llm { "llm" } else { "tool" }.into(),
        tool_name: (!is_llm).then(|| name.to_string()),
        status: status.into(),
        model: None,
        duration_ms: 1,
        input_tokens: 0,
        output_tokens: 0,
        cost_usd: 0.0,
        tool_io_hash: io,
    }
}

fn steps(specs: &[&str]) -> Vec<TraceStepSummary> {
    specs.iter().map(|s| step(s)).collect()
}

fn align(a: &[&str], b: &[&str]) -> TraceAlignment {
    let (a, b) = (steps(a), steps(b));
    let al = align_steps(&a, &vec![0; a.len()], &b, &vec![0; b.len()], MAX_ALIGN_CELLS);
    check_script(&a, &b, &al);
    al
}

/// The edit script must replay A and B exactly, and aligned pairs must share a signature.
fn check_script(a: &[TraceStepSummary], b: &[TraceStepSummary], al: &TraceAlignment) {
    let sig = |s: &TraceStepSummary| (s.span_type.clone(), s.tool_name.clone(), s.name.clone());
    let (mut i, mut j) = (0usize, 0usize);
    let (mut aligned, mut changed, mut deleted, mut inserted) = (0, 0, 0, 0);
    for op in &al.edit_script {
        match op.op.as_str() {
            "equal" | "changed" => {
                assert_eq!((op.a_start, op.b_start), (Some(i), Some(j)));
                for k in 0..op.len {
                    assert_eq!(sig(&a[i + k]), sig(&b[j + k]), "aligned steps must share a signature");
                    let same = a[i + k].status == b[j + k].status && a[i + k].tool_io_hash == b[j + k].tool_io_hash;
                    assert_eq!(same, op.op == "equal");
                }
                aligned += op.len;
                changed += if op.op == "changed" { op.len } else { 0 };
                i += op.len;
                j += op.len;
            }
            "delete" => {
                assert_eq!((op.a_start, op.b_start), (Some(i), None));
                deleted += op.len;
                i += op.len;
            }
            "insert" => {
                assert_eq!((op.a_start, op.b_start), (None, Some(j)));
                inserted += op.len;
                j += op.len;
            }
            other => panic!("unknown op {other}"),
        }
    }
    if !al.edit_script_truncated {
        assert_eq!((i, j), (a.len(), b.len()), "script must cover both traces");
        assert_eq!((aligned, changed, deleted, inserted), (al.aligned_steps, al.changed_steps, al.deleted_steps, al.inserted_steps));
    }
    assert_eq!((al.steps_a, al.steps_b), (a.len(), b.len()));
    assert_eq!(al.aligned_steps + al.deleted_steps, a.len());
    assert_eq!(al.aligned_steps + al.inserted_steps, b.len());
}

fn ops(al: &TraceAlignment) -> Vec<(String, usize)> {
    al.edit_script.iter().map(|o| (o.op.clone(), o.len)).collect()
}

fn divergence(al: &TraceAlignment) -> (usize, usize, String) {
    let d = al.first_divergence.as_ref().expect("divergence");
    (d.index_a, d.index_b, d.kind.clone())
}

#[test]
fn identical_disjoint_and_empty_traces() {
    let same = align(&["llm", "search#1", "submit#2"], &["llm", "search#1", "submit#2"]);
    assert_eq!(same.first_divergence, None);
    assert_eq!(same.aligned_prefix_len, 3);
    assert_eq!(ops(&same), vec![("equal".to_string(), 3)]);
    assert!(same.exact);
    assert_eq!(same.algorithm, "lcs");

    let disjoint = align(&["search", "fetch"], &["verify", "submit", "plan"]);
    assert_eq!(disjoint.aligned_steps, 0);
    assert_eq!(ops(&disjoint), vec![("delete".to_string(), 2), ("insert".to_string(), 3)]);
    assert_eq!(divergence(&disjoint), (0, 0, "different_tool".to_string()));

    let a_empty = align(&[], &["llm", "search"]);
    assert_eq!(divergence(&a_empty), (0, 0, "extra_step".to_string()));
    assert_eq!(ops(&a_empty), vec![("insert".to_string(), 2)]);
    let b_empty = align(&["llm", "search"], &[]);
    assert_eq!(divergence(&b_empty), (0, 0, "missing_step".to_string()));
    let both_empty = align(&[], &[]);
    assert_eq!(both_empty.first_divergence, None);
    assert!(both_empty.edit_script.is_empty());
}

#[test]
fn first_divergence_is_classified() {
    // B skipped `verify`: everything after it still aligns.
    let missing = align(&["llm", "search#1", "verify#2", "submit#3"], &["llm", "search#1", "submit#3"]);
    assert_eq!(divergence(&missing), (2, 2, "missing_step".to_string()));
    assert_eq!(missing.aligned_prefix_len, 2);
    assert_eq!(ops(&missing), vec![("equal".to_string(), 2), ("delete".to_string(), 1), ("equal".to_string(), 1)]);

    // B inserted a retry.
    let extra = align(&["llm", "search#1", "submit#3"], &["llm", "search#1", "search#1", "submit#3"]);
    assert_eq!(divergence(&extra).2, "extra_step");
    assert_eq!((extra.inserted_steps, extra.deleted_steps, extra.aligned_steps), (1, 0, 3));

    // Same position, different tool.
    let tool = align(&["llm", "search#1", "submit#3"], &["llm", "fetch#1", "submit#3"]);
    assert_eq!(divergence(&tool), (1, 1, "different_tool".to_string()));
    assert!(tool.first_divergence.as_ref().unwrap().detail.contains("search"));
    // A tool step replaced by an LLM step is a different step, not a different tool.
    let kind = align(&["llm", "search#1", "submit#3"], &["llm", "llm", "llm", "submit#3"]);
    assert_eq!(divergence(&kind).2, "different_step");

    // Same step, different status / input; status wins when both differ.
    let status = align(&["llm", "search#1", "submit#3"], &["llm", "search!#1", "submit#3"]);
    assert_eq!(divergence(&status), (1, 1, "status_changed".to_string()));
    assert_eq!(status.edit_script[1].changes, vec!["status".to_string()]);
    let input = align(&["llm", "search#1", "submit#3"], &["llm", "search#9", "submit#3"]);
    assert_eq!(divergence(&input), (1, 1, "input_changed".to_string()));
    let both = align(&["search#1"], &["search!#9"]);
    assert_eq!(divergence(&both).2, "status_changed");
    assert_eq!(both.edit_script[0].changes, vec!["status".to_string(), "tool_input".to_string()]);
    assert_eq!((both.changed_steps, both.aligned_prefix_len), (1, 0));

    // Prompt-only difference (hashes passed separately).
    let (a, b) = (steps(&["llm", "search#1"]), steps(&["llm", "search#1"]));
    let al = align_steps(&a, &[5, 0], &b, &[6, 0], MAX_ALIGN_CELLS);
    assert_eq!(divergence(&al), (0, 0, "prompt_changed".to_string()));

    // One trace is a strict prefix of the other: indexes point one past the shorter trace.
    let cut = align(&["llm", "search#1", "submit#3"], &["llm", "search#1"]);
    assert_eq!(divergence(&cut), (2, 2, "missing_step".to_string()));
}

/// Exponential reference: length of the longest common subsequence.
fn brute_lcs(a: &[u8], b: &[u8]) -> usize {
    match (a.split_first(), b.split_first()) {
        (Some((x, ra)), Some((y, rb))) => {
            let skip = brute_lcs(ra, b).max(brute_lcs(a, rb));
            if x == y { skip.max(1 + brute_lcs(ra, rb)) } else { skip }
        }
        _ => 0,
    }
}

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        (x.wrapping_mul(0x2545_F491_4F6C_DD1D) % n.max(1) as u64) as usize
    }
}

fn seeded(salt: u64) -> Rng {
    let seed = std::env::var("KURA_FUZZ_SEED").ok().and_then(|v| v.parse::<u64>().ok()).unwrap_or(0x4b55_5241_2026_1203);
    Rng((seed ^ salt.wrapping_mul(0x9E37_79B9_7F4A_7C15)) | 1)
}

const NAMES: [&str; 4] = ["llm", "search", "fetch", "submit"];

fn random_steps(rng: &mut Rng, max_len: usize) -> (Vec<u8>, Vec<TraceStepSummary>) {
    let ids: Vec<u8> = (0..rng.below(max_len + 1)).map(|_| rng.below(4) as u8).collect();
    let steps = ids
        .iter()
        .map(|&k| {
            let mut s = step(NAMES[k as usize]);
            s.status = if rng.below(5) == 0 { "error" } else { "ok" }.into();
            s.tool_io_hash = rng.below(3) as u64;
            s
        })
        .collect();
    (ids, steps)
}

#[test]
fn exact_alignment_is_a_longest_common_subsequence() {
    let mut rng = seeded(0xa119);
    for case in 0..4_000 {
        let (ia, a) = random_steps(&mut rng, 9);
        let (ib, b) = random_steps(&mut rng, 9);
        let al = align_steps(&a, &vec![0; a.len()], &b, &vec![0; b.len()], MAX_ALIGN_CELLS);
        check_script(&a, &b, &al);
        assert!(al.exact);
        assert_eq!(al.aligned_steps, brute_lcs(&ia, &ib), "case {case}: a={ia:?} b={ib:?}");
        // The reported prefix really is a fully-equal aligned prefix that ends at the divergence.
        let p = al.aligned_prefix_len;
        let equal = |k: usize| ia[k] == ib[k] && a[k].status == b[k].status && a[k].tool_io_hash == b[k].tool_io_hash;
        assert!((0..p).all(equal), "case {case}");
        match &al.first_divergence {
            None => assert_eq!((p, p), (a.len(), b.len())),
            Some(d) => assert_eq!((d.index_a.min(p), d.index_b.min(p)), (p, p), "case {case}: {d:?}"),
        }
    }
}

#[test]
fn long_traces_stay_within_the_cell_budget() {
    // A tiny budget forces the banded path on small inputs; the script must stay valid.
    let mut rng = seeded(0xba4d);
    let (mut banded, mut fallback) = (0, 0);
    for _ in 0..600 {
        let (ia, a) = random_steps(&mut rng, 40);
        let (ib, b) = random_steps(&mut rng, 40);
        let al = align_steps(&a, &vec![0; a.len()], &b, &vec![0; b.len()], 64 + rng.below(200));
        check_script(&a, &b, &al);
        let exact = align_steps(&a, &vec![0; a.len()], &b, &vec![0; b.len()], MAX_ALIGN_CELLS);
        assert!(al.aligned_steps <= exact.aligned_steps, "a bounded alignment cannot beat the LCS");
        assert_eq!(al.exact, al.algorithm == "lcs");
        if al.exact {
            assert_eq!(al.aligned_steps, exact.aligned_steps, "a={ia:?} b={ib:?}");
        }
        banded += usize::from(al.algorithm == "banded_lcs");
        fallback += usize::from(al.algorithm == "prefix_suffix_only");
        assert_eq!(al.band.is_some(), al.algorithm == "banded_lcs");
    }
    assert!(banded > 50 && fallback > 0, "banded={banded} fallback={fallback}");

    // 30k vs 30k steps with a shifted middle: 900M cells exact, so the default budget bands it.
    let pattern = ["llm", "search", "fetch", "llm", "verify", "submit", "plan"];
    let a: Vec<TraceStepSummary> = (0..30_000).map(|i| step(pattern[i % 7])).collect();
    let mut b = a.clone();
    b.insert(15_000, step("extra"));
    b.remove(20_000);
    b[100].status = "error".into();
    let started = std::time::Instant::now();
    let al = align_steps(&a, &vec![0; a.len()], &b, &vec![0; b.len()], MAX_ALIGN_CELLS);
    check_script(&a, &b, &al);
    assert_eq!(al.algorithm, "banded_lcs");
    assert!(!al.exact);
    assert_eq!((al.inserted_steps, al.deleted_steps), (1, 1), "the band is wide enough to find the true edits");
    assert_eq!(divergence(&al), (100, 100, "status_changed".to_string()));
    assert_eq!(al.aligned_prefix_len, 100);
    assert!(started.elapsed().as_secs() < 20);

    // Common prefix/suffix stripping keeps a single mid-trace edit exact at any length.
    let mut c = a.clone();
    c.remove(12_345);
    let al = align_steps(&a, &vec![0; a.len()], &c, &vec![0; c.len()], MAX_ALIGN_CELLS);
    assert!(al.exact);
    assert_eq!(divergence(&al).2, "missing_step");
    assert_eq!((al.deleted_steps, al.inserted_steps), (1, 0));

    // The edit script is capped; the counts are not.
    let x: Vec<TraceStepSummary> = (0..1_500).map(|i| step(if i % 2 == 0 { "search" } else { "fetch#1" })).collect();
    let y: Vec<TraceStepSummary> = (0..1_500).map(|i| step(if i % 2 == 0 { "search" } else { "fetch#2" })).collect();
    let al = align_steps(&x, &vec![0; 1_500], &y, &vec![0; 1_500], MAX_ALIGN_CELLS);
    assert!(al.edit_script_truncated);
    assert_eq!(al.edit_script.len(), MAX_EDIT_SCRIPT_OPS);
    assert_eq!((al.aligned_steps, al.changed_steps), (1_500, 750));
}

fn span(tid: u128, sid: u128, parent: Option<u128>, start_ms: i64, tool: Option<&str>, status: &str, io: &str) -> Span {
    Span {
        trace_id: TraceId(tid),
        span_id: SpanId(sid),
        parent_span_id: parent.map(SpanId),
        thread_id: ThreadId(format!("th-{tid}")),
        turn_index: 0,
        agent: "planner".into(),
        name: tool.map_or("llm.chat".to_string(), |t| format!("tool.{t}")),
        span_type: if tool.is_some() { "tool" } else if parent.is_none() { "agent" } else { "llm" }.into(),
        status: status.into(),
        model: None,
        provider: None,
        tool_name: tool.map(str::to_string),
        start_time_ms: start_ms,
        end_time_ms: start_ms + 50,
        arrival_time_ms: start_ms + 60,
        input_tokens: 10,
        output_tokens: 5,
        cost_usd: 0.001,
        prompt: tool.is_none().then(|| "same prompt".to_string()),
        completion: None,
        tool_io_text: (!io.is_empty()).then(|| io.to_string()),
        attributes_json: "{}".into(),
        feed_ms: None,
    }
}

fn run(tid: u128, steps: &[(Option<&str>, &str, &str)]) -> Vec<Span> {
    let root = tid * 1000;
    let mut out = vec![span(tid, root, None, 1_000, None, "ok", "")];
    for (i, &(tool, status, io)) in steps.iter().enumerate() {
        out.push(span(tid, root + 1 + i as u128, Some(root), 1_100 + 100 * i as i64, tool, status, io));
    }
    out
}

#[tokio::test]
async fn diff_endpoint_aligns_a_passing_and_a_failing_run() {
    let mut cfg = Config::default();
    cfg.auto_compact_wal_runs = 0;
    let e = Kura::open_in_memory(cfg).await.unwrap();
    // Passing run: llm -> search -> verify -> submit. Failing run skips verify and submit fails.
    let pass = run(71, &[(None, "ok", ""), (Some("search"), "ok", "q"), (Some("verify"), "ok", "v"), (Some("submit"), "ok", "s")]);
    let fail = run(72, &[(None, "ok", ""), (Some("search"), "ok", "q"), (Some("submit"), "error", "s")]);
    e.ingest(SpanBatch { batch_id: None, spans: pass }).await.unwrap();
    e.ingest(SpanBatch { batch_id: None, spans: fail }).await.unwrap();
    let (a, b) = (TraceId(71).to_ulid_string(), TraceId(72).to_ulid_string());

    // Default request: unchanged response, no `alignment` key.
    let plain: TraceDiffRequest = serde_json::from_value(json!({"trace_a": a, "trace_b": b})).unwrap();
    let r = e.diff_traces(&plain).await.unwrap();
    assert!(r.alignment.is_none());
    assert_eq!(r.first_divergence_step, Some(3)); // positional diff: verify vs submit
    assert!(serde_json::to_value(&r).unwrap().get("alignment").is_none());

    let aligned: TraceDiffRequest = serde_json::from_value(json!({"trace_a": a, "trace_b": b, "align": true})).unwrap();
    for layout in ["wal", "compacted"] {
        let r = e.diff_traces(&aligned).await.unwrap();
        let al = r.alignment.expect("alignment");
        assert_eq!(divergence(&al), (3, 3, "missing_step".to_string()), "{layout}");
        assert_eq!(al.aligned_prefix_len, 3, "{layout}");
        assert_eq!((al.steps_a, al.steps_b, al.aligned_steps, al.changed_steps, al.deleted_steps, al.inserted_steps), (5, 4, 4, 1, 1, 0));
        assert_eq!(
            ops(&al),
            vec![("equal".to_string(), 3), ("delete".to_string(), 1), ("changed".to_string(), 1)],
            "{layout}"
        );
        assert_eq!(al.edit_script[2].changes, vec!["status".to_string()]);
        assert!(al.first_divergence.unwrap().detail.contains("verify"));
        // The legacy positional fields are still populated alongside.
        assert_eq!(r.first_divergence_step, Some(3));
        assert_eq!(r.tools_removed, vec!["verify".to_string()]);
        e.compact_all().await.unwrap();
    }

    // MCP: kura_diff_traces takes the same flag.
    let call = handle_rpc_value(
        &e,
        json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "kura_diff_traces", "arguments": {"trace_a": a, "trace_b": b, "align": true}}}),
    )
    .await
    .unwrap();
    let body: Value = serde_json::from_str(call["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(body["alignment"]["first_divergence"]["kind"], "missing_step");
    assert_eq!(body["alignment"]["algorithm"], "lcs");
    assert_eq!(body["alignment"]["edit_script"][1], json!({"op": "delete", "a_start": 3, "len": 1}));

    // End-to-end prompt-only divergence through `diff_traces`.
    let mut prompt_diff = run(73, &[(None, "ok", ""), (Some("search"), "ok", "q"), (Some("verify"), "ok", "v"), (Some("submit"), "ok", "s")]);
    prompt_diff[1].prompt = Some("updated system prompt".to_string());
    e.ingest(SpanBatch { batch_id: None, spans: prompt_diff }).await.unwrap();
    let c = TraceId(73).to_ulid_string();
    let prompt_req: TraceDiffRequest = serde_json::from_value(json!({"trace_a": a, "trace_b": c, "align": true})).unwrap();
    let prompt_al = e.diff_traces(&prompt_req).await.unwrap().alignment.expect("alignment");
    assert_eq!(divergence(&prompt_al), (1, 1, "prompt_changed".to_string()));
    assert_eq!(prompt_al.changed_steps, 1);
    assert_eq!(prompt_al.edit_script[1].changes, vec!["prompt".to_string()]);
    e.shutdown().await;
}
