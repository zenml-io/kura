//! Regression tests for the second review of byte-budgeted MCP answers (issue #11): budget errors
//! respect the caller's `max_bytes`, `kura_diff_traces` keeps its marker and core fields at small
//! budgets, argument errors blame the right field, aggregate cursors survive compaction, and cut
//! list items keep their ids (JSON) and every column (compact), and the saved-rule tools take
//! `max_bytes` with the read/write defaults of the other tools.

use serde_json::{json, Value};

use crate::cursor::{self, CursorKind, CursorPos};
use crate::engine::{Config, Kura};
use crate::mcp::handle_rpc_value;
use crate::mcp_budget::head_escaped;
use crate::model::{AnnotationInput, KuraError, Span, SpanBatch, SpanId, ThreadId, TraceDiffRequest, TraceId};

const BASE_MS: i64 = 1_800_000_000_000;

fn config() -> Config {
    let mut cfg = Config::default();
    cfg.auto_compact_wal_runs = 0;
    cfg.replica_poll_ms = 60_000;
    cfg
}

fn span(trace: u128, id: u128, parent: Option<u128>, start: i64) -> Span {
    Span {
        trace_id: TraceId(trace),
        span_id: SpanId(id),
        parent_span_id: parent.map(SpanId),
        thread_id: ThreadId(format!("th-{trace}")),
        turn_index: 0,
        agent: "agent".into(),
        name: "step".into(),
        span_type: "tool".into(),
        status: "ok".into(),
        model: Some("m".into()),
        provider: None,
        tool_name: Some("lookup".into()),
        start_time_ms: start,
        end_time_ms: start + 5,
        arrival_time_ms: start,
        input_tokens: 3,
        output_tokens: 4,
        cost_usd: 0.01,
        prompt: Some("hello".into()),
        completion: None,
        tool_io_text: None,
        attributes_json: "{}".into(),
        feed_ms: None,
    }
}

async fn ingest(engine: &Kura, spans: Vec<Span>) {
    engine.ingest(SpanBatch { batch_id: None, spans }).await.unwrap();
}

async fn call(engine: &Kura, tool: &str, args: Value) -> (bool, String) {
    let req = json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": tool, "arguments": args}});
    let resp = handle_rpc_value(engine, req).await.unwrap();
    let r = &resp["result"];
    (r["isError"] == true, r["content"][0]["text"].as_str().unwrap_or_default().to_string())
}

async fn ok_json(engine: &Kura, tool: &str, args: Value) -> Value {
    let (is_err, text) = call(engine, tool, args.clone()).await;
    assert!(!is_err, "{tool} {args}: {text}");
    serde_json::from_str(&text).unwrap_or_else(|e| panic!("{tool}: {e}: {text}"))
}

#[tokio::test]
async fn budget_errors_fit_the_callers_max_bytes() {
    let engine = Kura::open_in_memory(config()).await.unwrap();
    let huge = "\u{1}z".repeat(2_500); // 5,000 bytes, escape-heavy when echoed
    for (tool, args) in [
        ("kura_search", json!({"q": "x", "max_bytes": 1024, "format": huge})),
        ("kura_get_trace", json!({"trace_id": "x", "max_bytes": 1024, "max_field_bytes": huge})),
        ("kura_stats", json!({"max_bytes": 1024, "format": huge})),
    ] {
        let (e, t) = call(&engine, tool, args).await;
        assert!(e, "{tool}: {t}");
        assert!(t.len() <= 1024, "{tool}: error of {} bytes for max_bytes 1024", t.len());
        assert!(t.contains("must be") && t.contains("bytes)"), "{tool}: echoed value is cut and sized: {t}");
    }
    engine.shutdown().await;
}

#[test]
fn escaped_heads_never_split_an_escape() {
    let s = r#"ab\u001fcd\\e\"f"#;
    for max in 0..=s.len() {
        let h = head_escaped(s, max);
        assert!(h.len() <= max && s.starts_with(h));
        assert!(serde_json::from_str::<String>(&format!("\"{h}\"")).is_ok(), "{max}: split escape in {h}");
    }
    assert_eq!(head_escaped(s, 5), "ab");
    assert_eq!(head_escaped(s, 8), "ab\\u001f");
}

/// Two traces with 40 steps each and long tool names; they diverge at step 3.
async fn diff_corpus(engine: &Kura) -> (String, String) {
    let mut spans = Vec::new();
    for (t, salt) in [(501u128, "a"), (502, "b")] {
        for i in 0..40u128 {
            let mut s = span(t, t * 1000 + i, (i > 0).then_some(t * 1000), BASE_MS + i as i64);
            s.tool_name = Some(format!("tool_{}_{}", if i == 2 { salt } else { "same" }, "n".repeat(60)));
            spans.push(s);
        }
    }
    ingest(engine, spans).await;
    (TraceId(501).to_ulid_string(), TraceId(502).to_ulid_string())
}

#[tokio::test]
async fn diff_keeps_marker_and_core_fields_at_small_budgets() {
    let engine = Kura::open_in_memory(config()).await.unwrap();
    let (ta, tb) = diff_corpus(&engine).await;
    for align in [false, true] {
        let mut args = json!({"trace_a": ta, "trace_b": tb, "align": align, "max_bytes": 1024});
        let (mut seen_a, mut pages) = (0u64, 0);
        loop {
            let (e, text) = call(&engine, "kura_diff_traces", args.clone()).await;
            assert!(!e && text.len() <= 1024, "align={align}: {} bytes: {text}", text.len());
            let v: Value = serde_json::from_str(&text).unwrap();
            let nonce = v["marker_nonce"].as_str().unwrap_or_else(|| panic!("marker_nonce missing: {text}"));
            assert!(nonce.len() >= 8 && nonce.bytes().all(|c| c.is_ascii_lowercase()), "marker shrunk: {nonce:?}");
            assert!(!text.contains("omitted") || text.contains(&format!("[#{nonce} omitted")), "notices name the marker");
            assert_eq!((v["trace_a"].as_str(), v["trace_b"].as_str()), (Some(ta.as_str()), Some(tb.as_str())));
            assert_eq!(v["first_divergence_step"], 2, "{text}");
            let first = v["steps_a"][0]["step"].as_u64().unwrap();
            assert_eq!(first, seen_a + 1, "windows are contiguous");
            seen_a += v["steps_shown"].as_u64().unwrap();
            pages += 1;
            match v["next_cursor"].as_str() {
                Some(c) => args = json!({"trace_a": ta, "trace_b": tb, "align": align, "max_bytes": 1024, "cursor": c}),
                None => break,
            }
            assert!(pages < 100, "diff pages make progress");
        }
        assert_eq!(seen_a, 40, "align={align}: every step shown once");
    }
    // An offset at usize::MAX (forged or stale cursor) and a step past the end are errors, not panics.
    let req = TraceDiffRequest { trace_a: ta.clone(), trace_b: tb.clone(), align: false };
    let query = cursor::query_hash(CursorKind::DiffSteps, &req).unwrap();
    let c = cursor::encode(CursorKind::DiffSteps, query, 0, CursorPos::Offset(u64::MAX)).unwrap();
    let (e, t) = call(&engine, "kura_diff_traces", json!({"trace_a": ta, "trace_b": tb, "cursor": c})).await;
    assert!(e && t.contains("past the last step"), "{t}");
    let (e, t) = call(&engine, "kura_diff_traces", json!({"trace_a": ta, "trace_b": tb, "from_step": u32::MAX})).await;
    assert!(e && t.contains("past the last step"), "{t}");
    engine.shutdown().await;
}

#[tokio::test]
async fn argument_errors_blame_the_invalid_field() {
    let engine = Kura::open_in_memory(config()).await.unwrap();
    ingest(&engine, vec![span(601, 601_000, None, BASE_MS)]).await;
    let tid = TraceId(601).to_ulid_string();
    let (e, t) = call(&engine, "kura_get_span_field", json!({"trace_id": tid, "field": "prompt", "offset": "ten"})).await;
    assert!(e && t.contains("field `offset`"), "{t}");
    let (e, t) = call(&engine, "kura_search", json!({"q": "x", "return": 123})).await;
    assert!(e && t.contains("field `return`"), "{t}");
    // Only the token the parser names is rewritten; quoted user text stays literal.
    let hint = |m: &str| match crate::mcp_hints::search_hint("q", KuraError::InvalidInput(m.into())) {
        KuraError::InvalidInput(m) => m,
        other => panic!("{other:?}"),
    };
    assert!(hint(r#"invalid duration 'Word("5")'"#).starts_with(r#"invalid duration 'Word("5")'"#));
    assert!(hint(r#"unexpected token Some(Word("a)b")) in search query"#).starts_with("unexpected token 'a)b' in search query"));
    assert!(hint("unexpected trailing token RParen in search query").starts_with("unexpected trailing token ')' in search query"));
    engine.shutdown().await;
}

#[tokio::test]
async fn aggregate_cursor_returns_each_group_once_across_compaction() {
    let engine = Kura::open_in_memory(config()).await.unwrap();
    // Group "a": 0.3 + 0.2 + 0.1 (float sum depends on order: 0.6 or 0.6000000000000001).
    // Group "z": 0.2 + 0.2 + 0.2 (always 0.6000000000000001 in floats). Same count, so the order
    // of the two hangs on the last bits of the sum; a long agent name makes one row per page.
    let pad = "p".repeat(300);
    let mut id = 700_100u128;
    for (agent, cost) in [("a", 0.3), ("z", 0.2), ("a", 0.2), ("z", 0.2), ("a", 0.1), ("z", 0.2)] {
        id -= 1; // ingested newest-id first, so compaction (sorted by id and time) re-orders the sum
        let mut s = span(id, id, None, BASE_MS + (id % 100) as i64);
        (s.agent, s.cost_usd) = (format!("{agent}{pad}"), cost);
        ingest(&engine, vec![s]).await; // one WAL run each, in this order
    }
    let base = json!({"grain": "spans", "group_by": ["agent"], "sort_by": "sum_cost_usd", "limit": 10});
    let mut max_bytes = 1024;
    let page1 = loop {
        let mut args = base.clone();
        args["max_bytes"] = json!(max_bytes);
        let (e, t) = call(&engine, "kura_aggregate", args).await;
        if !e {
            let v: Value = serde_json::from_str(&t).unwrap();
            if v["row_count"] == 1 && v["next_cursor"].is_string() {
                break v;
            }
        }
        max_bytes += 64;
        assert!(max_bytes < 8192, "no budget shows exactly one row");
    };
    engine.compact_all().await.unwrap();
    let mut args = base.clone();
    (args["max_bytes"], args["cursor"]) = (json!(max_bytes), page1["next_cursor"].clone());
    let page2 = ok_json(&engine, "kura_aggregate", args).await;
    let group = |v: &Value| v["rows"][0]["group"]["agent"].as_str().unwrap()[..1].to_string();
    let mut got = vec![group(&page1), group(&page2)];
    got.sort();
    assert_eq!(got, ["a", "z"], "page 1 {page1}\npage 2 {page2}");
    assert_eq!(page2["next_cursor"], Value::Null);
    let (e, t) = call(&engine, "kura_aggregate", json!({"cursor": 123})).await;
    assert!(e && t.contains("`cursor`"), "{t}");
    engine.shutdown().await;
}

#[tokio::test]
async fn small_pages_progress_and_keep_ids_and_columns() {
    let engine = Kura::open_in_memory(config()).await.unwrap();
    let thread = "\u{1}".repeat(256); // 1,536 bytes once JSON-escaped
    let mut spans = Vec::new();
    for i in 0..3u128 {
        let mut s = span(801, 801_000 + i, (i > 0).then_some(801_000), BASE_MS + i as i64);
        s.thread_id = ThreadId(thread.clone());
        s.name = "w".repeat(3000);
        s.prompt = Some("needle here".into());
        spans.push(s);
    }
    ingest(&engine, spans.clone()).await;
    let tid = TraceId(801).to_ulid_string();
    let v = ok_json(&engine, "kura_get_thread", json!({"thread_id": thread, "max_bytes": 1024})).await;
    assert!(v["span_count"].as_u64().unwrap() >= 1 && v["thread_id_truncated"] == true, "{v}");
    // JSON search hits keep their full ids; compact rows keep every column.
    let v = ok_json(&engine, "kura_search", json!({"q": "needle", "limit": 3, "max_bytes": 1024})).await;
    let hit = &v["hits"][0];
    assert_eq!(hit["trace_id"], tid.as_str());
    assert!(spans.iter().any(|s| hit["span_id"] == s.span_id.to_ulid_string().as_str()), "{hit}");
    let (e, t) = call(&engine, "kura_search", json!({"q": "needle", "limit": 3, "max_bytes": 1024, "format": "compact"})).await;
    assert!(!e && t.len() <= 1024, "{t}");
    let nonce = t.split("marker=#").nth(1).unwrap()[..8].to_string();
    let lines: Vec<&str> = t.lines().collect();
    let at = lines.iter().rposition(|l| l.starts_with(&format!("#{nonce} cols "))).unwrap();
    let cols = lines[at].split('\t').count();
    let rows: Vec<&&str> = lines[at + 1..].iter().filter(|l| !l.starts_with(&format!("#{nonce}"))).collect();
    assert!(!rows.is_empty() && rows.iter().all(|r| r.split('\t').count() == cols), "{t}");
    assert!(rows[0].starts_with(&format!("{tid}\t")), "{t}");
    // `length: 0` would page forever; `null` step/span_id mean absent; an empty trace is "not found".
    let (e, t) = call(&engine, "kura_get_span_field", json!({"trace_id": tid, "step": 1, "field": "prompt", "length": 0})).await;
    assert!(e && t.contains("length must be at least 1"), "{t}");
    let ann = json!({"trace_id": tid, "span_id": null, "step": null, "key": "k", "label": "x"});
    assert!(!call(&engine, "kura_annotate", ann).await.0);
    let ann = json!({"trace_id": tid, "span_id": null, "step": 2, "key": "k2", "label": "x"});
    assert!(!call(&engine, "kura_annotate", ann).await.0);
    let anns = engine.list_annotations(Some(&tid), None, None).await.unwrap();
    assert!(anns.iter().any(|a| a.key == "k2" && a.span_id.is_some()), "{anns:?}");
    let missing = TraceId(999).to_ulid_string();
    let (e, t) = call(&engine, "kura_annotate", json!({"trace_id": missing, "step": 1, "key": "k"})).await;
    assert!(e && t.contains("not found"), "{t}");
    // View SQL is never cut into broken SQL.
    let (e, t) = call(&engine, "kura_duckdb_view_sql", json!({"source": "http", "base_url": format!("http://{}", "h".repeat(2000)), "max_bytes": 1024})).await;
    assert!(e && t.contains("raise max_bytes"), "{t}");
    engine.shutdown().await;
}

#[tokio::test]
async fn wide_compact_aggregate_header_still_shows_a_row() {
    let engine = Kura::open_in_memory(config()).await.unwrap();
    ingest(&engine, (0..4u128).map(|i| span(900 + i, 900_000 + i, None, BASE_MS + i as i64)).collect()).await;
    let keys: Vec<String> = (0..8).map(|i| format!("quality_metric_{i}")).collect();
    let mut anns = Vec::new();
    for i in 0..4u128 {
        for (j, k) in keys.iter().enumerate() {
            anns.push(AnnotationInput {
                trace_id: Some(TraceId(900 + i).to_ulid_string()),
                span_id: None,
                thread_id: None,
                key: k.clone(),
                score: Some(1.0 / (3.0 + (i as f64) + j as f64)),
                label: None,
                comment: None,
                source: "eval".into(),
                idempotency_key: None,
            });
        }
    }
    engine.add_annotations(anns).await.unwrap();
    let args = json!({"grain": "traces", "group_by": ["agent"], "score_keys": keys, "max_bytes": 1024, "format": "compact"});
    let (e, t) = call(&engine, "kura_aggregate", args).await;
    assert!(!e && t.len() <= 1024, "{t}");
    assert!(t.contains("end rows=1"), "{t}");
    engine.shutdown().await;
}


#[tokio::test]
async fn rule_tools_take_max_bytes_and_stay_within_it() {
    let engine = Kura::open_in_memory(config()).await.unwrap();
    ingest(&engine, (1..=200u128).map(|t| span(t, t * 1000, None, BASE_MS + t as i64)).collect()).await;
    let tools = handle_rpc_value(&engine, json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})).await.unwrap();
    for (name, default) in [("kura_list_rules", 32_768), ("kura_dry_run_rule", 32_768), ("kura_save_rule", 4_194_304), ("kura_delete_rule", 4_194_304), ("kura_backfill_rule", 4_194_304)] {
        let tool = tools["result"]["tools"].as_array().unwrap().iter().find(|t| t["name"] == name).unwrap_or_else(|| panic!("{name} listed"));
        assert_eq!(tool["inputSchema"]["properties"]["max_bytes"]["default"], default, "{name}");
    }
    let rule = json!({"name": "verify-first", "traces": {"no_node": {"tool_name": "verify"}}, "match_means": "violation"});
    let saved = ok_json(&engine, "kura_save_rule", json!({"rule": rule, "max_bytes": 2048})).await;
    assert_eq!(saved["rule"]["name"], "verify-first", "{saved}");
    let window = json!({"name": "verify-first", "window_start_ms": BASE_MS, "window_end_ms": BASE_MS + 1_000, "limit": 1000});
    let full = ok_json(&engine, "kura_dry_run_rule", window.clone()).await;
    assert_eq!(full["judged"], 200, "{full}");
    // 200 violations do not fit 1 KiB: the answer is shortened, not refused, and names its marker.
    let mut small = window.clone();
    small["max_bytes"] = json!(1024);
    let (e, t) = call(&engine, "kura_dry_run_rule", small).await;
    assert!(!e && t.len() <= 1024, "{} bytes: {t}", t.len());
    assert!(serde_json::from_str::<Value>(&t).unwrap()["marker_nonce"].is_string(), "{t}");
    let listed = ok_json(&engine, "kura_list_rules", json!({"max_bytes": 1024})).await;
    assert_eq!(listed["rules"][0]["name"], "verify-first", "{listed}");
    let deleted = ok_json(&engine, "kura_delete_rule", json!({"name": "verify-first", "max_bytes": 1024})).await;
    assert!(deleted.is_object(), "{deleted}");
    engine.shutdown().await;
}
