//! End-to-end `step_pattern` tests: ingest -> query -> compact -> query through the engine, the
//! JSON request/response shape, and the MCP tool.

use serde_json::{json, Value};

use crate::engine::{Config, Kura};
use crate::mcp::handle_rpc_value;
use crate::model::{Span, SpanBatch, SpanId, ThreadId, TraceId, TracePatternQuery, TracePatternResponse};
use crate::run::hash_span_id64;

fn span(tid: u128, sid: u128, parent: Option<u128>, start_ms: i64) -> Span {
    Span {
        trace_id: TraceId(tid),
        span_id: SpanId(sid),
        parent_span_id: parent.map(SpanId),
        thread_id: ThreadId(format!("th-{tid}")),
        turn_index: 0,
        agent: "planner".into(),
        name: "llm.chat".into(),
        span_type: "llm".into(),
        status: "ok".into(),
        model: Some("model-x".into()),
        provider: Some("provider-x".into()),
        tool_name: None,
        start_time_ms: start_ms,
        end_time_ms: start_ms + 50,
        arrival_time_ms: start_ms + 60,
        input_tokens: 10,
        output_tokens: 5,
        cost_usd: 0.001,
        prompt: Some("think".into()),
        completion: Some("done".into()),
        tool_io_text: None,
        attributes_json: "{}".into(),
        feed_ms: None,
    }
}

/// Build one trace: a root agent span followed by `(kind, status, input)` steps 100 ms apart.
/// `kind` is `"llm"` or a tool name. Span ids are `tid * 1000 + position`.
fn trace(tid: u128, base_ms: i64, steps: &[(&str, &str, &str)]) -> Vec<Span> {
    let root_id = tid * 1000;
    let mut root = span(tid, root_id, None, base_ms);
    root.span_type = "agent".into();
    root.name = "run".into();
    root.end_time_ms = base_ms + 100 * (steps.len() as i64 + 1);
    let mut out = vec![root];
    for (i, &(kind, status, input)) in steps.iter().enumerate() {
        let mut s = span(tid, root_id + 1 + i as u128, Some(root_id), base_ms + 100 * (i as i64 + 1));
        s.status = status.into();
        if kind != "llm" {
            s.span_type = "tool".into();
            s.name = format!("tool.{kind}");
            s.tool_name = Some(kind.into());
            s.tool_io_text = (!input.is_empty()).then(|| input.to_string());
        }
        out.push(s);
    }
    out
}

fn corpus() -> Vec<Vec<Span>> {
    vec![
        // 1: search fails, is retried with the same input, then verify -> submit succeed.
        trace(1, 10_000, &[("llm", "ok", ""), ("search", "error", "q=1"), ("llm", "ok", ""), ("search", "ok", "q=1"), ("verify", "ok", "v"), ("submit", "ok", "s")]),
        // 2: the same search three times in a row with identical input, then submit WITHOUT verify.
        trace(2, 20_000, &[("llm", "ok", ""), ("search", "ok", "q=2"), ("search", "ok", "q=2"), ("search", "ok", "q=2"), ("submit", "ok", "s")]),
        // 3: an LLM step, then a tool error, then nothing.
        trace(3, 30_000, &[("llm", "ok", ""), ("fetch", "ok", "u"), ("fetch", "error", "u2")]),
        // 4: a failure followed by a different tool (no retry), and recovery.
        trace(4, 40_000, &[("search", "error", "q=4"), ("fetch", "ok", "u"), ("llm", "ok", ""), ("verify", "ok", "v"), ("submit", "ok", "s")]),
        // 5: LLM only.
        trace(5, 50_000, &[("llm", "ok", ""), ("llm", "ok", "")]),
    ]
}

fn patterns() -> Vec<(&'static str, Value, Vec<u128>)> {
    vec![
        (
            "tool failed -> retried the same tool -> ... -> submit ok",
            json!({"among": {"span_type": "tool"}, "sequence": [
                {"step": {"status": "error"}},
                {"step": {"status": "ok"}, "same_tool_as_prev": true},
                {"gap": {}},
                {"step": {"tool_name": "submit", "status": "ok"}}
            ]}),
            vec![1],
        ),
        (
            "same tool >= 3 times in a row with identical input",
            json!({"among": {"span_type": "tool"}, "sequence": [
                {"step": {}, "min": 3, "or_more": true, "repeat_same_tool": true, "repeat_same_input": true}
            ]}),
            vec![2],
        ),
        (
            "submit without a preceding verify",
            json!({"sequence": [{"step": {"tool_name": "submit"}}], "absent": [{"step": {"tool_name": "verify"}, "before": 0}]}),
            vec![2],
        ),
        (
            "llm step, then a tool error, then no further steps",
            json!({"sequence": [{"step": {"span_type": "llm"}}, {"gap": {}}, {"step": {"span_type": "tool", "status": "error"}}], "anchor_end": true}),
            vec![3],
        ),
        (
            "failure, then within 3 steps the same tool with the same input",
            json!({"sequence": [
                {"step": {"status": "error"}},
                {"gap": {"max_steps": 3}},
                {"step": {}, "same_tool_as_prev": true, "same_input_as_prev": true}
            ]}),
            vec![1],
        ),
        (
            "a tool error that is never followed by a successful submit",
            json!({"sequence": [{"step": {"span_type": "tool", "status": "error"}}], "absent": [{"step": {"tool_name": "submit", "status": "ok"}, "after": 0}]}),
            vec![3],
        ),
        ("trace starts with the root agent span then an llm step", json!({"anchor_start": true, "sequence": [{"step": {"span_type": "agent"}}, {"step": {"span_type": "llm"}}]}), vec![1, 2, 3, 5]),
    ]
}

async fn run_query(engine: &Kura, body: Value) -> TracePatternResponse {
    let req: TracePatternQuery = serde_json::from_value(body).expect("request JSON");
    engine.query_traces(&req).await.expect("query_traces")
}

fn matched_ids(resp: &TracePatternResponse) -> Vec<u128> {
    let mut ids: Vec<u128> = resp.hits.iter().map(|h| TraceId::parse(&h.trace_id).unwrap().0).collect();
    ids.sort_unstable();
    ids
}

async fn engine() -> Kura {
    let mut cfg = Config::default();
    cfg.auto_compact_wal_runs = 0;
    Kura::open_in_memory(cfg).await.unwrap()
}

#[tokio::test]
async fn step_patterns_answer_identically_on_wal_runs_and_one_compacted_run() {
    // Layout A: every span in its own WAL run (each trace is split across many runs, children
    // may land before their root). Layout B: the same spans after one compaction.
    let many = engine().await;
    let mut n = 0;
    for t in corpus() {
        for s in t.into_iter().rev() {
            n += 1;
            many.ingest(SpanBatch { batch_id: Some(format!("b{n}")), spans: vec![s] }).await.unwrap();
        }
    }
    assert!(many.stats().await.live_runs >= 20, "expected many WAL runs");

    let one = engine().await;
    let all: Vec<Span> = corpus().into_iter().flatten().collect();
    one.ingest(SpanBatch { batch_id: Some("all".into()), spans: all }).await.unwrap();
    one.compact_all().await.unwrap();

    let mut before = Vec::new();
    for (what, pat, expected) in patterns() {
        let a = run_query(&many, json!({"step_pattern": pat})).await;
        let b = run_query(&one, json!({"step_pattern": pat})).await;
        assert_eq!(matched_ids(&a), expected, "WAL layout: {what}");
        assert_eq!(matched_ids(&b), expected, "compacted layout: {what}");
        assert_eq!(a.total_matched_traces, expected.len());
        assert_eq!(a.traces_scanned, 5);
        for (ha, hb) in a.hits.iter().zip(&b.hits) {
            assert_eq!(ha.trace_id, hb.trace_id);
            assert_eq!(ha.step_match, hb.step_match, "{what}: witness differs between layouts");
            assert!(ha.matched_reasons.iter().any(|r| r.starts_with("step_pattern(")));
        }
        before.push(a);
    }
    // Compacting the many-run layout changes nothing either.
    many.compact_all().await.unwrap();
    for ((what, pat, _), a) in patterns().into_iter().zip(before) {
        let c = run_query(&many, json!({"step_pattern": pat})).await;
        assert_eq!(matched_ids(&c), matched_ids(&a), "{what}");
        for (ha, hc) in a.hits.iter().zip(&c.hits) {
            assert_eq!(ha.step_match, hc.step_match, "{what}: witness changed after compaction");
        }
    }
    many.shutdown().await;
    one.shutdown().await;
}

#[tokio::test]
async fn step_match_reports_step_order_positions_and_span_hashes() {
    let e = engine().await;
    for t in corpus() {
        e.ingest(SpanBatch { batch_id: None, spans: t }).await.unwrap();
    }
    e.compact_all().await.unwrap();
    let (_, retry, _) = patterns().remove(4);
    let resp = run_query(&e, json!({"step_pattern": retry})).await;
    let hit = &resp.hits[0];
    let m = hit.step_match.as_ref().expect("witness");
    // Step order: root agent span (0), then the six child steps (1..=6) by start time.
    // search/error is step 2, the retry is step 4; span ids are tid * 1000 + position.
    let got: Vec<(usize, usize)> = m.steps.iter().map(|s| (s.element, s.step_index)).collect();
    assert_eq!(got, vec![(0, 2), (2, 4)]);
    assert_eq!(m.steps[0].span_hash, format!("{:016x}", hash_span_id64(SpanId(1002))));
    assert_eq!(m.steps[1].span_hash, format!("{:016x}", hash_span_id64(SpanId(1004))));
    assert_eq!(m.steps[0].start_time_ms, 10_200);
    assert_eq!(m.steps[1].start_time_ms, 10_400);

    // JSON shape of a hit, and tie-breaking: same start time orders parent before child.
    let v = serde_json::to_value(&resp).unwrap();
    assert_eq!(v["hits"][0]["step_match"]["steps"][0]["element"], 0);
    assert_eq!(v["hits"][0]["step_match"]["steps"][1]["step_index"], 4);
    let mut tied = trace(9, 90_000, &[("search", "ok", "x")]);
    tied[1].start_time_ms = 90_000; // child starts in the same millisecond as its root
    e.ingest(SpanBatch { batch_id: None, spans: tied }).await.unwrap();
    let first = run_query(&e, json!({"window_start_ms": 90_000, "step_pattern": {"anchor_start": true, "sequence": [{"step": {"span_type": "agent"}}, {"step": {"tool_name": "search"}}], "anchor_end": true}})).await;
    assert_eq!(matched_ids(&first), vec![9]);
    e.shutdown().await;
}

#[tokio::test]
async fn step_pattern_composes_with_existing_filters_and_stays_backward_compatible() {
    let e = engine().await;
    for t in corpus() {
        e.ingest(SpanBatch { batch_id: None, spans: t }).await.unwrap();
    }
    let any_tool = json!({"sequence": [{"step": {"span_type": "tool"}}]});

    // Without the field nothing changes: no `step_match` key, no extra reason.
    let plain = run_query(&e, json!({})).await;
    assert_eq!(plain.total_matched_traces, 5);
    let v = serde_json::to_value(&plain).unwrap();
    assert!(v["hits"].as_array().unwrap().iter().all(|h| h.get("step_match").is_none()));
    assert!(plain.hits.iter().all(|h| h.matched_reasons.is_empty()));

    // Same window, limit, ordering (newest first), and total as every other trace query.
    let all = run_query(&e, json!({"step_pattern": any_tool})).await;
    assert_eq!(matched_ids(&all), vec![1, 2, 3, 4]);
    let limited = run_query(&e, json!({"step_pattern": any_tool, "limit": 2})).await;
    assert_eq!(limited.total_matched_traces, 4);
    assert_eq!(limited.hits.len(), 2);
    assert_eq!(matched_ids(&limited), vec![3, 4]);
    let windowed = run_query(&e, json!({"step_pattern": any_tool, "window_start_ms": 15_000, "window_end_ms": 35_000})).await;
    assert_eq!(matched_ids(&windowed), vec![2, 3]);
    // AND with other predicates.
    let both = run_query(&e, json!({"step_pattern": any_tool, "any_node": {"tool_name": "verify"}})).await;
    assert_eq!(matched_ids(&both), vec![1, 4]);

    // Invalid patterns are a 400-class error, never a silent empty result.
    let bad: TracePatternQuery = serde_json::from_value(json!({"step_pattern": {"sequence": []}})).unwrap();
    let err = e.query_traces(&bad).await.unwrap_err().to_string();
    assert!(err.contains("step_pattern"), "{err}");
    assert!(serde_json::from_value::<TracePatternQuery>(json!({"step_pattern": {"sequence": [{"step": {}}], "bogus": 1}})).is_err());

    // MCP: kura_query_traces accepts the same field and advertises it in its schema.
    let list = handle_rpc_value(&e, json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})).await.unwrap();
    let tools = list["result"]["tools"].as_array().unwrap();
    let qt = tools.iter().find(|t| t["name"] == "kura_query_traces").unwrap();
    assert!(qt["inputSchema"]["properties"]["step_pattern"]["properties"]["sequence"].is_object());
    let (_, looped, _) = patterns().remove(1);
    let call = handle_rpc_value(
        &e,
        json!({"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "kura_query_traces", "arguments": {"step_pattern": looped}}}),
    )
    .await
    .unwrap();
    let text = call["result"]["content"][0]["text"].as_str().expect("tool text result");
    let body: Value = serde_json::from_str(text).unwrap();
    assert_eq!(body["total_matched_traces"], 1);
    assert_eq!(body["hits"][0]["step_match"]["steps"].as_array().unwrap().len(), 3);
    e.shutdown().await;
}
