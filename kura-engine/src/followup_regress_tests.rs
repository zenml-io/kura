//! Regressions for four small correctness fixes:
//! 1. JSON escapes (`\n`, `\r`, `\t` stored as two bytes) split words in the search index
//!    (`text_escape.rs`), while `*infix*` and the legacy substring count stay raw substring matches.
//! 2. Rule verdicts name the culprit with the 1-based step number of `step_order.rs`.
//! 3. `POST /v1/export` with neither `q` nor `trace_ids` exports every live trace.
//! 4. `POST /v1/aggregate` (`traces` / `threads` grain) picks spans by start time, so run pruning
//!    and compaction cannot change counts, and duration percentiles use an order-invariant
//!    bottom-k sample above 4,096 values.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{json, Value};

use crate::engine::{Config, Kura};
use crate::mcp::handle_rpc_value;
use crate::model::{
    AggregateRequest, AggregateResponse, ExportRequest, SearchCountMode, SearchReturnMode, Span, SpanBatch, SpanId,
    TraceId,
};
use crate::rules_eval::RuleDryRunRequest;
use crate::rules_tests::{span, spec, trace, T0};

fn config() -> Config {
    let mut cfg = Config::default();
    cfg.auto_compact_wal_runs = 0;
    cfg
}

async fn engine() -> Kura {
    Kura::open_in_memory(config()).await.unwrap()
}

async fn ingest(k: &Kura, spans: Vec<Span>) {
    k.ingest(SpanBatch { batch_id: None, spans }).await.unwrap();
}

/// A one-span trace `tid` (span id `tid * 10`) in thread `th-<tid>`.
fn single(tid: u128, start_ms: i64, duration_ms: i64) -> Span {
    let mut s = span(tid, tid * 10, None, start_ms, "");
    s.end_time_ms = start_ms + duration_ms;
    s
}

// ---------------------------------------------------------------------------------------------
// 1. JSON escapes in indexed text
// ---------------------------------------------------------------------------------------------

async fn count(k: &Kura, q: &str) -> u64 {
    let req = crate::fuzz_tests::search_req(q, 50, SearchCountMode::Exact, SearchReturnMode::Spans);
    k.search(&req).await.unwrap_or_else(|e| panic!("{q}: {e}")).total_matches
}

/// Each case: (field, stored text, queries that must match, queries that must not).
fn escape_cases() -> Vec<(&'static str, &'static str, Vec<&'static str>, Vec<&'static str>)> {
    vec![
        ("prompt", r#"{"content": "line1\nhello world"}"#, vec!["prompt:hello", "prompt:line1", "prompt:hel*", "prompt:*nhello*", "*hello*", r#"prompt:"1\\nhello""#], vec!["prompt:nhello", "prompt:nhel*", "completion:hello"]),
        ("completion", r#"{"text": "done\rretry_budget_exceeded now"}"#, vec!["completion:retry_budget_exceeded", "completion:now", "completion:*rretry*"], vec!["completion:rretry_budget_exceeded", "completion:rretry"]),
        ("tool", r#"{"out": "col\ttimeout\tstatus"}"#, vec!["tool:timeout", "tool:status", "tool:col", r#"tool:"\\ttimeout\\t""#], vec!["tool:ttimeout", "tool:tstatus"]),
        // An escaped backslash (`\\`) before `n` leaves `n` a letter: `C:\\new` holds the word `new`.
        ("prompt", r#"{"path": "C:\\new\\nested"}"#, vec!["prompt:new", "prompt:nested", "prompt:*new*"], vec!["prompt:ew", "prompt:ested"]),
        // `\\` then `\n`: the letter after the escaped backslash starts an escape again.
        ("prompt", r#"{"x": "a\\\nalpha"}"#, vec!["prompt:alpha", "prompt:*nalpha*"], vec!["prompt:nalpha"]),
        // Two escapes in a row and an escape at the very end.
        ("prompt", r#"{"x": "a\n\nbeta\r\n"}"#, vec!["prompt:beta", "prompt:a"], vec!["prompt:nbeta", "prompt:n"]),
    ]
}

#[tokio::test]
async fn json_escaped_line_breaks_split_words_in_every_text_field() {
    for (i, (field, text, must, must_not)) in escape_cases().into_iter().enumerate() {
        let k = engine().await;
        let mut s = single(1_000 + i as u128, T0, 10);
        let text = Some(text.to_string());
        match field {
            "prompt" => s.prompt = text,
            "completion" => s.completion = text,
            _ => s.tool_io_text = text,
        }
        if field != "prompt" {
            s.prompt = Some("unrelated".into());
        }
        ingest(&k, vec![s.clone(), single(2_000 + i as u128, T0 + 1, 10)]).await;
        for compacted in [false, true] {
            if compacted {
                k.compact_all().await.unwrap();
            }
            for q in &must {
                assert_eq!(count(&k, q).await, 1, "case {i} {q} must match (compacted={compacted})");
            }
            for q in &must_not {
                assert_eq!(count(&k, q).await, 0, "case {i} {q} must not match (compacted={compacted})");
            }
        }
    }
}

#[tokio::test]
async fn legacy_substring_count_still_sees_letters_glued_to_escapes() {
    // `query_fts_count_by_agent` answers "does the raw text contain this", like DuckDB `contains`.
    let k = engine().await;
    let mut s = single(1, T0, 10);
    s.prompt = Some(r#"{"content": "line1\nhello world"}"#.into());
    ingest(&k, vec![s]).await;
    for (needle, want) in [("nhello", 1), ("hello", 1), ("line1", 1), ("1nhello", 0)] {
        let got: u64 = k.query_fts_count_by_agent(needle).await.unwrap().iter().map(|c| c.match_count).sum();
        assert_eq!(got, want, "{needle}");
    }
}

#[tokio::test]
async fn attribute_equality_reads_decoded_json_values() {
    // `attr.<path>:<value>` compares whole decoded JSON values; the text tokenizer is not involved.
    let k = engine().await;
    let mut s = single(1, T0, 10);
    s.attributes_json = r#"{"note": "line1\nhello", "dir": "a\\nb"}"#.into();
    ingest(&k, vec![s]).await;
    assert_eq!(count(&k, r"attr.dir:a\nb").await, 1, "a JSON-escaped backslash decodes to one backslash");
    assert_eq!(count(&k, "attr.note:hello").await, 0, "a line break inside a value never splits it");
}

// ---------------------------------------------------------------------------------------------
// 2. Rule verdict step numbers
// ---------------------------------------------------------------------------------------------

async fn mcp(k: &Kura, tool: &str, args: Value) -> Value {
    let resp = handle_rpc_value(k, json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": tool, "arguments": args}}))
        .await
        .unwrap();
    let r = &resp["result"];
    let text = r["content"][0]["text"].as_str().unwrap_or_default();
    assert_ne!(r["isError"], true, "{tool}: {text}");
    serde_json::from_str(text).unwrap_or_else(|e| panic!("{tool}: {e}: {text}"))
}

#[tokio::test]
async fn rule_verdict_step_is_the_step_kura_get_trace_shows() {
    let k = engine().await;
    let mut t = trace(7, T0, &["search", "lookup", "submit"]);
    t[3].status = "error".into(); // root 700, then 701, 702, 703 (`submit`, step 4) failed
    ingest(&k, t).await;
    let rule = spec("hidden", json!({"traces": {"any_child": {"status": "error"}}, "match_means": "violation"}));
    let dry = k.dry_run_rule(&RuleDryRunRequest { rule: Some(rule), ..Default::default() }).await.unwrap();
    let v = &dry.verdicts[0];
    let culprit = SpanId(703).to_ulid_string();
    assert_eq!((v.step, v.span_id.as_deref()), (Some(4), Some(culprit.as_str())), "{v:?}");
    assert!(v.comment.contains(&format!("(step 4, span {culprit})")), "{}", v.comment);

    let tid = TraceId(7).to_ulid_string();
    let shown = mcp(&k, "kura_get_trace", json!({"trace_id": tid, "max_bytes": 1_000_000})).await;
    let step_of = shown["spans"].as_array().unwrap().iter().find(|s| s["span_id"] == culprit.as_str()).unwrap()["step"].clone();
    assert_eq!(step_of, json!(4), "kura_get_trace numbers the culprit as the verdict does");
    let field = mcp(&k, "kura_get_span_field", json!({"trace_id": tid, "step": 4, "field": "prompt"})).await;
    assert_eq!(field["span_id"], culprit.as_str(), "kura_get_span_field step 4 is the verdict's span");
}

// ---------------------------------------------------------------------------------------------
// 3. `POST /v1/export` with neither `q` nor `trace_ids`
// ---------------------------------------------------------------------------------------------

fn export_req(body: Value) -> ExportRequest {
    serde_json::from_value(body).unwrap()
}

/// `(trace_id, span_id)` of every exported JSONL row.
fn rows(bytes: &[u8]) -> Vec<(String, String)> {
    std::str::from_utf8(bytes)
        .unwrap()
        .lines()
        .map(|l| {
            let v: Value = serde_json::from_str(l).unwrap();
            (v["trace_id"].as_str().unwrap().to_string(), v["span_id"].as_str().unwrap().to_string())
        })
        .collect()
}

fn trace_set(rows: &[(String, String)]) -> BTreeSet<String> {
    rows.iter().map(|(t, _)| t.clone()).collect()
}

/// Five two-span traces 1 s apart over three runs, plus a re-sent copy of trace 1's root.
async fn export_fixture() -> (Kura, BTreeSet<String>) {
    let k = engine().await;
    let mut all = Vec::new();
    for t in 1..=5u128 {
        all.extend(trace(t, T0 + 1_000 * t as i64, &["search"]));
    }
    ingest(&k, all[..4].to_vec()).await;
    ingest(&k, all[4..].to_vec()).await;
    let mut again = all[0].clone();
    again.arrival_time_ms += 1;
    ingest(&k, vec![again]).await;
    let ids = (1..=5u128).map(|t| TraceId(t).to_ulid_string()).collect();
    (k, ids)
}

#[tokio::test]
async fn export_without_q_or_trace_ids_exports_every_live_trace() {
    let (k, ids) = export_fixture().await;
    for compacted in [false, true] {
        if compacted {
            k.compact_all().await.unwrap();
        }
        for body in [json!({}), json!({"q": ""}), json!({"q": "   "})] {
            let page = k.export_page(&export_req(body.clone())).await.unwrap();
            let got = rows(&page.bytes);
            assert_eq!(trace_set(&got), ids, "{body}");
            assert_eq!(got.len(), 10, "{body}: each span once, the re-sent copy hidden (compacted={compacted})");
            assert!(page.next_cursor.is_none());
        }
        // An explicit empty `trace_ids` list still exports zero traces, never all live traces.
        for body in [
            json!({"trace_ids": []}),
            json!({"trace_ids": [], "cursor": ""}),
            json!({"trace_ids": [], "sample": {"n": 3, "seed": 9}}),
        ] {
            let page = k.export_page(&export_req(body.clone())).await.unwrap();
            assert!(rows(&page.bytes).is_empty(), "{body} must export 0 traces (compacted={compacted})");
            assert!(page.next_cursor.is_none(), "{body} must not emit a cursor");
        }
        let parquet = k.export_page(&export_req(json!({"format": "parquet"}))).await.unwrap();
        assert!(parquet.bytes.starts_with(b"PAR1") && parquet.bytes.len() > 100);
        let limited = k.export_page(&export_req(json!({"limit": 2}))).await.unwrap();
        let newest: BTreeSet<String> = [4u128, 5].iter().map(|&t| TraceId(t).to_ulid_string()).collect();
        assert_eq!(trace_set(&rows(&limited.bytes)), newest, "unpaged `limit` keeps the newest traces");
    }
}

#[tokio::test]
async fn export_without_q_pages_samples_and_windows() {
    let (k, ids) = export_fixture().await;
    // Paging: every trace exactly once, across a compaction between pages.
    let mut seen = Vec::new();
    let mut cursor = String::new();
    for page_no in 0.. {
        if page_no == 1 {
            k.compact_all().await.unwrap();
        }
        let page = k.export_page(&export_req(json!({"cursor": cursor, "limit": 2}))).await.unwrap();
        seen.extend(trace_set(&rows(&page.bytes)));
        match page.next_cursor {
            Some(c) => cursor = c,
            None => break,
        }
    }
    assert_eq!(seen.len(), 5, "{seen:?}");
    assert_eq!(seen.into_iter().collect::<BTreeSet<_>>(), ids);
    // Sample: the same traces as sampling the explicit id list with the same seed.
    let all_ids: Vec<String> = ids.iter().cloned().collect();
    let sampled = trace_set(&rows(&k.export_page(&export_req(json!({"sample": {"n": 3, "seed": 9}}))).await.unwrap().bytes));
    let by_ids = trace_set(&rows(&k.export_page(&export_req(json!({"trace_ids": all_ids, "sample": {"n": 3, "seed": 9}}))).await.unwrap().bytes));
    assert_eq!((sampled.len(), &sampled), (3, &by_ids));
    // A start-time window (how the Kitaru importer asks) keeps exactly the traces that start in it.
    let q = format!("start:>={} AND start:<{}", T0 + 2_500, T0 + 3_500);
    let windowed = trace_set(&rows(&k.export_page(&export_req(json!({"q": q}))).await.unwrap().bytes));
    let want: BTreeSet<String> = [2u128, 3].iter().map(|&t| TraceId(t).to_ulid_string()).collect();
    assert_eq!(windowed, want);
}

// ---------------------------------------------------------------------------------------------
// 4. Aggregates: window selection and duration percentiles survive compaction
// ---------------------------------------------------------------------------------------------

async fn aggregate(k: &Kura, body: Value) -> AggregateResponse {
    let req: AggregateRequest = serde_json::from_value(body).unwrap();
    k.aggregate(&req).await.unwrap()
}

/// `(count, sum_cost, p50, p95, p99)` of every row, keyed by its group.
type Summary = BTreeMap<String, (u64, i64, i64, i64, i64)>;

fn summary(r: &AggregateResponse) -> Summary {
    r.rows
        .iter()
        .map(|row| {
            let key = format!("{:?}{:?}", row.bucket_start_ms, row.group);
            (key, (row.count, (row.sum_cost_usd * 1e6).round() as i64, row.p50_duration_ms, row.p95_duration_ms, row.p99_duration_ms))
        })
        .collect()
}

#[tokio::test]
async fn trace_and_thread_windows_select_by_span_start_across_compaction() {
    let ws = T0 + 100_000;
    let we = ws + 50_000;
    let k = engine().await;
    // Run 1 starts entirely before the window, so it is pruned. Trace 1 starts there but runs
    // into the window; trace 2 ends before it.
    let mut long = single(1, ws - 1_000, 5_000);
    long.cost_usd = 1.0;
    ingest(&k, vec![long, single(2, ws - 9_000, 10)]).await;
    // Run 2: trace 3 starts inside the window; trace 4 has one span before and one inside it.
    ingest(&k, vec![single(3, ws + 1_000, 10)]).await;
    ingest(&k, vec![single(4, ws - 2_000, 10), span(4, 41, Some(40), ws + 2_000, "search")]).await;
    for grain in ["traces", "threads"] {
        let body = json!({"grain": grain, "window_start_ms": ws, "window_end_ms": we});
        assert_eq!(aggregate(&k, body).await.total_items, 2, "{grain}: traces 3 and 4 start a span in the window, 1 and 2 do not");
        let with_q = aggregate(&k, json!({"grain": grain, "window_start_ms": ws, "q": "agent:planner"})).await;
        assert_eq!(with_q.total_items, 2, "{grain} with q");
        let start_only = aggregate(&k, json!({"grain": grain, "window_start_ms": ws})).await;
        assert_eq!(start_only.total_items, 2, "{grain} start bound only");
        let end_only = aggregate(&k, json!({"grain": grain, "window_end_ms": ws - 500})).await;
        assert_eq!(end_only.total_items, 3, "{grain} end bound only: traces 1, 2 and 4");
    }
    let mut snaps = Vec::new();
    for compacted in [false, true] {
        if compacted {
            k.compact_all().await.unwrap();
        }
        let mut s = Vec::new();
        for grain in ["traces", "threads"] {
            for body in [
                json!({"grain": grain, "window_start_ms": ws, "window_end_ms": we, "group_by": ["agent"]}),
                json!({"grain": grain, "window_start_ms": ws}),
                json!({"grain": grain, "window_end_ms": ws - 500}),
            ] {
                s.push(summary(&aggregate(&k, body).await));
            }
        }
        snaps.push(s);
    }
    assert_eq!(snaps[0], snaps[1], "compaction changed a windowed trace/thread aggregate");
}

/// 6,000 one-span traces (one per thread) with distinct durations, spread over many runs.
fn many_spans() -> Vec<Span> {
    (0..6_000u128)
        .map(|i| {
            // A fixed odd multiplier scrambles durations so row order and duration order differ.
            let d = ((i * 7_919) % 6_000) as i64 + 1;
            single(10_000 + i, T0 + (i as i64 % 97) * 1_000, d)
        })
        .collect()
}

async fn percentile_summaries(k: &Kura) -> Vec<Summary> {
    let mut out = Vec::new();
    for grain in ["spans", "traces", "threads"] {
        out.push(summary(&aggregate(k, json!({"grain": grain})).await));
        out.push(summary(&aggregate(k, json!({"grain": grain, "group_by": ["agent"], "bucket": "1h"})).await));
    }
    out
}

#[tokio::test]
async fn duration_percentiles_above_4096_values_are_layout_invariant() {
    let spans = many_spans();
    // Engine A: chunks in id order. Engine B: the same spans in reverse, in other chunk sizes.
    let a = engine().await;
    for chunk in spans.chunks(700) {
        ingest(&a, chunk.to_vec()).await;
    }
    let b = engine().await;
    let rev: Vec<Span> = spans.iter().rev().cloned().collect();
    for chunk in rev.chunks(1_300) {
        ingest(&b, chunk.to_vec()).await;
    }
    let base = percentile_summaries(&a).await;
    let row = base[0].values().next().copied().unwrap();
    assert_eq!(row.0, 6_000, "one group holds all 6,000 spans, above the 4,096 sample cap");
    assert_eq!(percentile_summaries(&b).await, base, "ingest order changed a percentile");
    a.compact_all().await.unwrap();
    b.compact_all().await.unwrap();
    assert_eq!(percentile_summaries(&a).await, base, "compaction changed a percentile");
    assert_eq!(percentile_summaries(&b).await, base, "compaction changed a percentile (reversed)");
    // The sample is spread over the whole range, so p50 stays near the true median (3,000).
    assert!((2_700..=3_300).contains(&row.2), "p50 {} is far from the true median", row.2);
}

#[tokio::test]
async fn duration_percentiles_are_exact_up_to_4096_values() {
    let k = engine().await;
    let spans: Vec<Span> = many_spans().into_iter().take(4_000).collect();
    let mut sorted: Vec<i64> = spans.iter().map(|s| s.end_time_ms - s.start_time_ms).collect();
    sorted.sort_unstable();
    let pct = |q: f64| sorted[(((sorted.len() - 1) as f64) * q).round() as usize];
    for chunk in spans.chunks(900) {
        ingest(&k, chunk.to_vec()).await;
    }
    for grain in ["spans", "traces", "threads"] {
        let r = aggregate(&k, json!({"grain": grain})).await;
        let row = &r.rows[0];
        assert_eq!((row.p50_duration_ms, row.p95_duration_ms, row.p99_duration_ms), (pct(0.5), pct(0.95), pct(0.99)), "{grain}");
    }
}

#[tokio::test]
async fn span_duration_sample_does_not_collide_on_shared_span_id_across_traces() {
    // 4,096 short spans (1 ms) and 4,097 long spans (1,000 ms) that all reuse the same `span_id`
    // in distinct traces. If `DurationSample` keyed only on `span_hash`, every entry would share a
    // key and the tie-break would keep only the 4,096 shortest (1 ms) values, pinning p50 at 1 ms.
    let k = engine().await;
    let mut spans = Vec::with_capacity(8_193);
    for i in 0..8_193u128 {
        let mut s = span(50_000 + i, 42, None, T0 + (i as i64 % 50) * 100, "");
        s.end_time_ms = s.start_time_ms + if i < 4_096 { 1 } else { 1_000 };
        spans.push(s);
    }
    for chunk in spans.chunks(2_000) {
        ingest(&k, chunk.to_vec()).await;
    }
    let r = aggregate(&k, json!({"grain": "spans"})).await;
    assert_eq!(r.rows[0].count, 8_193);
    assert_eq!(r.rows[0].p50_duration_ms, 1_000, "p50 should reflect the >50% long spans, not bias to 1 ms");
}
