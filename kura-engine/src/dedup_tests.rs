//! Repeated-span tests (issue #9): a span stored more than once under the same
//! `(trace_id, span_id)` must answer every query exactly like a single stored copy of its winner
//! (later `arrival_time_ms`, then later `end_time_ms`, then later commit; see `dedup.rs`).

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{json, Value};

use crate::engine::{Config, Kura};
use crate::fuzz_tests::{budget, random_query, random_spans, ref_eval, ref_random_query, search_req, Rng};
use crate::model::{
    ExportRequest, MetadataFilter, SearchCountMode, SearchReturnMode, Span, SpanBatch,
    SpanId, ThreadId, ThreadPatternQuery, TraceId, TracePatternQuery,
};

const AGENTS: &[&str] = &["support-triage", "code-reviewer", "sql-analyst"];
const STATUSES: &[&str] = &["ok", "error", "timeout"];
const NEEDLES: &[&str] = &["limit", "watchdog", "rate_limit_exceeded", "café"];

fn wal_only() -> Config {
    Config {
        auto_compact_wal_runs: 0,
        auto_compact_wal_rows: 0,
        ..Config::default()
    }
}

/// Small compaction batches so repeats end up in separate compacted runs that are never merged.
fn small_runs() -> Config {
    Config {
        compact_batch_max_rows: 64,
        max_spans_per_compacted_run: 64,
        ..wal_only()
    }
}

async fn open(cfg: Config) -> Kura {
    Kura::open_in_memory(cfg).await.unwrap()
}

/// Ingest without a `batch_id`, like OTLP: the batch fingerprint is the only batch-level guard.
async fn ingest(k: &Kura, spans: &[Span]) -> usize {
    let batch = SpanBatch {
        batch_id: None,
        spans: spans.to_vec(),
    };
    k.ingest(batch).await.unwrap().spans_accepted
}

/// `random_spans` makes every span a root; give each trace one root (its first span) so
/// "root agent" picks do not depend on the order rows are visited in (a multi-root trace's root
/// agent is order-dependent, independent of repeats).
fn corpus(rng: &mut Rng, n: usize) -> Vec<Span> {
    let mut spans = random_spans(rng, n);
    let mut roots: BTreeMap<TraceId, SpanId> = BTreeMap::new();
    for s in &mut spans {
        let root = *roots.entry(s.trace_id).or_insert(s.span_id);
        s.parent_span_id = (root != s.span_id).then_some(root);
    }
    spans
}

fn shuffle<T>(rng: &mut Rng, xs: &mut [T]) {
    for i in (1..xs.len()).rev() {
        xs.swap(i, rng.below(i + 1));
    }
}

/// Round floats so sums accumulated in a different run order compare equal.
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

fn req<T: serde::de::DeserializeOwned>(v: Value) -> T {
    serde_json::from_value(v).unwrap()
}

/// Every answer the engine gives about `spans` (the distinct spans that should be visible).
async fn answers(k: &Kura, spans: &[Span], queries: &[String]) -> Vec<(String, Value)> {
    let mut out: Vec<(String, Value)> = vec![("stats.total_rows".into(), json!(k.stats().await.total_rows))];
    let traces: BTreeSet<TraceId> = spans.iter().map(|s| s.trace_id).collect();
    let threads: BTreeSet<String> = spans.iter().map(|s| s.thread_id.0.clone()).collect();
    for &t in &traces {
        out.push((format!("trace {t:?}"), js(&k.query_trace(t).await.unwrap())));
        out.push((format!("trace detail {t:?}"), js(&k.query_trace_detail(t).await.unwrap())));
    }
    for th in &threads {
        let th = ThreadId(th.clone());
        out.push((format!("thread {th:?}"), js(&k.query_thread(&th).await.unwrap())));
        out.push((format!("thread detail {th:?}"), js(&k.query_thread_detail(&th).await.unwrap())));
    }
    for q in queries.iter().map(String::as_str).chain(["", "status:error"]) {
        for mode in [SearchReturnMode::Spans, SearchReturnMode::Traces] {
            let r = k.search(&search_req(q, 500, SearchCountMode::Exact, mode)).await.unwrap();
            let v = json!({"total": r.total_matches, "exact": r.count_is_exact, "groups": js(&r.groups), "hits": js(&r.hits)});
            out.push((format!("search {q:?} {mode:?}"), v));
        }
    }
    for grain in ["spans", "traces", "threads"] {
        for (q, group_by) in [(None, vec!["agent"]), (Some("status:error"), vec!["status"]), (None, vec!["model", "status"])] {
            let r = k.aggregate(&req(json!({"grain": grain, "q": q, "group_by": group_by, "limit": 1000}))).await.unwrap();
            let v = json!({"items": r.total_items, "groups": r.total_groups, "rows": js(&r.rows)});
            out.push((format!("aggregate {grain} {q:?} {group_by:?}"), v));
        }
    }
    let trace_queries = [
        json!({"limit": 500}),
        json!({"min_repeat_tool_loop": 2, "limit": 500}),
        json!({"min_total_cost_usd": 0.05, "limit": 500}),
        json!({"tool_count": {"tool_name": "search", "min_count": 2}, "limit": 500}),
        json!({"step_pattern": {"sequence": [{"step": {"status": "error"}}, {"gap": {}}, {"step": {"span_type": "tool"}}]}, "limit": 500}),
    ];
    for tq in trace_queries {
        let r = k.query_traces(&req::<TracePatternQuery>(tq.clone())).await.unwrap();
        out.push((format!("traces/query {tq}"), json!({"matched": r.total_matched_traces, "hits": js(&r.hits)})));
    }
    let ids: Vec<String> = traces.iter().take(5).map(|t| t.to_ulid_string()).collect();
    for pair in ids.windows(2) {
        let d = k.diff_traces(&req(json!({"trace_a": pair[0], "trace_b": pair[1], "align": true}))).await.unwrap();
        out.push((format!("diff align {pair:?}"), js(&d)));
    }
    for thq in [json!({"limit": 500}), json!({"min_traces": 2, "limit": 500})] {
        let r = k.query_threads(&req::<ThreadPatternQuery>(thq.clone())).await.unwrap();
        out.push((format!("threads/query {thq}"), json!({"matched": r.total_matched_threads, "hits": js(&r.hits)})));
    }
    let export = ExportRequest {
        trace_ids: traces.iter().map(|t| t.to_ulid_string()).collect(),
        limit: 2_000,
        ..req::<ExportRequest>(json!({}))
    };
    let (bytes, _) = k.export_dataset(&export).await.unwrap();
    out.push(("export jsonl".into(), json!(String::from_utf8(bytes).unwrap())));
    for agent in AGENTS {
        for status in STATUSES {
            let f = MetadataFilter {
                agent: (*agent).into(),
                status: (*status).into(),
                window_start_ms: i64::MIN,
                window_end_ms: i64::MAX,
                top_k: 25,
            };
            out.push((format!("filter {agent}/{status}"), js(&k.query_filter(&f).await.unwrap())));
        }
    }
    out.push(("threads list".into(), js(&k.list_threads(500, None, None).await.unwrap())));
    for needle in NEEDLES {
        out.push((format!("fts count {needle}"), js(&k.query_fts_count_by_agent(needle).await.unwrap())));
        let r = k.search_spans(needle, 200).await.unwrap();
        out.push((format!("search_spans {needle}"), json!({"total": r.total_matches, "agents": js(&r.by_agent), "hits": js(&r.hits)})));
    }
    out
}

fn assert_same(label: &str, want: &[(String, Value)], got: &[(String, Value)]) {
    assert_eq!(want.len(), got.len(), "{label}: answer count");
    for ((wk, wv), (gk, gv)) in want.iter().zip(got) {
        assert_eq!(wk, gk, "{label}: answer order");
        assert_eq!(wv, gv, "{label}: `{wk}` differs from a single ingest");
    }
}

/// Rows physically stored across live runs, counting every copy.
fn stored_rows(k: &Kura) -> u64 {
    k.live_runs_info().runs.iter().map(|r| u64::from(r.row_count)).sum()
}

/// Issue #9, step 1: a collector re-sends the same spans regrouped into two batches, so the
/// batch fingerprint differs and the batch-level receipt cannot catch it.
#[tokio::test]
async fn regrouped_resend_answers_like_single_ingest() {
    let mut rng = Rng::new(91);
    let spans = corpus(&mut rng, 40);
    let queries: Vec<String> = (0..6).map(|_| random_query(&mut rng, 2)).collect();
    let once = open(wal_only()).await;
    ingest(&once, &spans).await;
    let want = answers(&once, &spans, &queries).await;

    let resent = open(wal_only()).await;
    ingest(&resent, &spans).await;
    ingest(&resent, &spans[..17]).await;
    ingest(&resent, &spans[17..]).await;
    assert_eq!(stored_rows(&resent), 80, "both copies are stored; reads must hide one");
    assert_same("three WAL runs", &want, &answers(&resent, &spans, &queries).await);

    resent.compact_all().await.unwrap();
    assert_eq!(stored_rows(&resent), 40, "compaction drops the superseded copies");
    assert_same("after compaction", &want, &answers(&resent, &spans, &queries).await);
}

/// Any order, any grouping and up to 4 copies of every span (across many WAL runs and several
/// compacted runs that are never merged together) answer like each distinct span ingested once.
#[tokio::test]
async fn any_order_grouping_and_repeats_answer_like_distinct_ingest() {
    for round in 0..budget(2) as u64 {
        let mut rng = Rng::new(300 + round);
        let spans = corpus(&mut rng, 120);
        let queries: Vec<String> = (0..8).map(|_| random_query(&mut rng, 2)).collect();
        let once = open(wal_only()).await;
        ingest(&once, &spans).await;
        let want = answers(&once, &spans, &queries).await;

        let mut stream: Vec<Span> = Vec::new();
        for s in &spans {
            for _ in 0..1 + rng.below(4) {
                stream.push(s.clone());
            }
        }
        shuffle(&mut rng, &mut stream);
        let k = open(small_runs()).await;
        let mut i = 0;
        while i < stream.len() {
            let end = (i + 1 + rng.below(30)).min(stream.len());
            ingest(&k, &stream[i..end]).await;
            if rng.chance(12) {
                k.compact_all().await.unwrap();
            }
            i = end;
        }
        assert_same(&format!("round {round}: mixed WAL + compacted"), &want, &answers(&k, &spans, &queries).await);

        // One more full copy, compacted on its own: every span now also sits in a second
        // compacted run that compaction will never merge with the first.
        k.compact_all().await.unwrap();
        ingest(&k, &spans).await;
        k.compact_all().await.unwrap();
        let st = k.stats().await;
        assert!(st.compacted_runs >= 2, "round {round}: expected several compacted runs");
        assert!(stored_rows(&k) > spans.len() as u64, "round {round}: expected repeats across compacted runs");
        assert_same(&format!("round {round}: compacted"), &want, &answers(&k, &spans, &queries).await);
    }
}

/// Scenario 2 of the issue: a byte-identical retry after more than 1,000 other batches, when its
/// receipt has left `CURRENT.recent_receipts`.
#[tokio::test]
async fn identical_retry_after_receipt_ring_overflow_is_counted_once() {
    let mut rng = Rng::new(17);
    let spans = random_spans(&mut rng, 12);
    let k = open(wal_only()).await;
    ingest(&k, &spans).await;
    let mut filler = random_spans(&mut rng, 1);
    for i in 0..1_005u128 {
        filler[0].trace_id = TraceId(1_000_000 + i);
        filler[0].span_id = SpanId(1_000_000 + i);
        ingest(&k, &filler).await;
    }
    assert_eq!(ingest(&k, &spans).await, spans.len(), "the receipt is gone, so the batch is stored again");
    let total = spans.len() as u64 + 1_005;
    assert_eq!(stored_rows(&k), total + spans.len() as u64);
    assert_eq!(k.stats().await.total_rows, total);
    let all = k.search(&search_req("", 0, SearchCountMode::Exact, SearchReturnMode::Spans)).await.unwrap();
    assert_eq!(all.total_matches, total);
    for t in spans.iter().map(|s| s.trace_id).collect::<BTreeSet<_>>() {
        let want = spans.iter().filter(|s| s.trace_id == t).count();
        assert_eq!(k.query_trace(t).await.unwrap().len(), want, "trace {t:?}");
    }
}

fn versioned(arrival: i64, end: i64, status: &str, prompt: &str, cost: f64) -> Span {
    let mut rng = Rng::new(5);
    let mut s = random_spans(&mut rng, 1).remove(0);
    s.trace_id = TraceId(77);
    s.span_id = SpanId(7_700);
    s.thread_id = ThreadId("thread-update".into());
    s.agent = "support-triage".into();
    s.status = status.into();
    s.prompt = Some(prompt.into());
    s.completion = None;
    s.tool_io_text = None;
    s.start_time_ms = 1_000;
    s.end_time_ms = end;
    s.arrival_time_ms = arrival;
    s.cost_usd = cost;
    s
}

async fn visible_copy(k: &Kura) -> Span {
    let rows = k.query_trace_detail(TraceId(77)).await.unwrap();
    assert_eq!(rows.len(), 1, "exactly one copy of the span is visible");
    rows.into_iter().next().unwrap()
}

async fn count(k: &Kura, q: &str) -> u64 {
    k.search(&search_req(q, 10, SearchCountMode::Exact, SearchReturnMode::Spans)).await.unwrap().total_matches
}

/// The later arrival wins even when the stale copy is delivered last; ties on arrival go to the
/// later `end_time_ms`; repeats inside one batch are dropped before the WAL run is written.
#[tokio::test]
async fn later_arrival_wins_and_stale_copies_vanish_from_every_view() {
    let started = versioned(100, 1_000, "error", "first draft", 0.5);
    let ended = versioned(200, 1_900, "ok", "final answer", 0.25);
    let k = open(wal_only()).await;
    ingest(&k, std::slice::from_ref(&ended)).await;
    ingest(&k, std::slice::from_ref(&started)).await;
    for pass in ["WAL", "compacted"] {
        let v = visible_copy(&k).await;
        assert_eq!((v.arrival_time_ms, v.status.as_str()), (200, "ok"), "{pass}: newest arrival wins");
        assert_eq!(k.stats().await.total_rows, 1, "{pass}");
        assert_eq!(count(&k, "first").await, 0, "{pass}: stale text is not searchable");
        assert_eq!(count(&k, "final").await, 1, "{pass}");
        assert_eq!(count(&k, "status:error").await, 0, "{pass}");
        let agg = k.aggregate(&req(json!({"grain": "traces", "group_by": ["agent"]}))).await.unwrap();
        assert_eq!(agg.rows.len(), 1);
        assert_eq!((agg.rows[0].count, agg.rows[0].sum_cost_usd), (1, 0.25), "{pass}: cost counted once, new value");
        let stale = MetadataFilter {
            agent: "support-triage".into(),
            status: "error".into(),
            window_start_ms: i64::MIN,
            window_end_ms: i64::MAX,
            top_k: 10,
        };
        assert!(k.query_filter(&stale).await.unwrap().is_empty(), "{pass}: stale metadata row hidden");
        let threads = k.list_threads(10, None, None).await.unwrap();
        assert_eq!((threads[0].span_count, threads[0].error_count), (1, 0), "{pass}: thread summary");
        let sql = k.duckdb_view_sql("http", "http://127.0.0.1:1", "kura_spans").await.unwrap();
        assert_eq!(sql.contains("QUALIFY row_number()"), pass == "WAL", "{pass}: view dedups only when needed");
        k.compact_all().await.unwrap();
    }

    // Same arrival: the copy with the later `end_time_ms` wins.
    let longer = versioned(200, 2_500, "timeout", "final answer, revised", 0.75);
    ingest(&k, std::slice::from_ref(&longer)).await;
    assert_eq!(visible_copy(&k).await.status, "timeout");
    assert_eq!(k.stats().await.total_rows, 1);

    // Repeats inside one batch: one row is written, and it is the winner.
    let k2 = open(wal_only()).await;
    assert_eq!(ingest(&k2, &[ended.clone(), started.clone(), ended.clone()]).await, 1);
    assert_eq!(stored_rows(&k2), 1);
    assert_eq!(visible_copy(&k2).await.status, "ok");
}

/// Distinct spans of one trace split across many batches (the normal OTLP pattern) are never
/// mistaken for repeats, and the DuckDB view stays a plain `read_parquet` for them.
#[tokio::test]
async fn multi_batch_traces_without_repeats_are_untouched() {
    let mut rng = Rng::new(23);
    let spans = corpus(&mut rng, 90);
    let k = open(wal_only()).await;
    for chunk in spans.chunks(7) {
        ingest(&k, chunk).await;
    }
    assert_eq!(k.stats().await.total_rows, 90);
    let http_sql = k.duckdb_view_sql("http", "http://127.0.0.1:1", "kura_spans").await.unwrap();
    assert!(!http_sql.contains("QUALIFY"), "no repeats, so no window function in the view");
}

/// Stateful model check (extends `stateful_ingest_compact_delete_matches_model` in
/// `fuzz_tests.rs`): fresh spans, regrouped re-sends, updated copies and compactions in random
/// order always match a model holding one winner per `(trace_id, span_id)`.
#[tokio::test]
async fn stateful_resend_update_compact_matches_model() {
    let mut rng = Rng::new(61);
    let k = open(small_runs()).await;
    let mut model: BTreeMap<(u128, u128), Span> = BTreeMap::new();
    let mut next_span: u128 = 0;
    let mut clock: i64 = 1_800_000_000_000;
    for step in 0..budget(45) {
        clock += 1;
        match rng.below(6) {
            0 | 1 => {
                let n = 1 + rng.below(25);
                let mut fresh = random_spans(&mut rng, n);
                for s in &mut fresh {
                    s.span_id = SpanId(800_000 + next_span);
                    s.trace_id = TraceId(3_000 + (next_span / 4) % 40);
                    s.thread_id = ThreadId(format!("t-{:02}", (next_span / 9) % 20));
                    s.arrival_time_ms = clock;
                    next_span += 1;
                }
                ingest(&k, &fresh).await;
                model.extend(fresh.into_iter().map(|s| ((s.trace_id.0, s.span_id.0), s)));
            }
            2 if !model.is_empty() => {
                // Re-send stored winners, shuffled and regrouped.
                let mut again: Vec<Span> = model.values().filter(|_| rng.chance(40)).cloned().collect();
                shuffle(&mut rng, &mut again);
                for chunk in again.chunks(1 + rng.below(20)) {
                    ingest(&k, chunk).await;
                }
            }
            3 if !model.is_empty() => {
                // Updated copies arrive later and win; stale copies arrive after them and lose.
                let picked: Vec<Span> = model.values().filter(|_| rng.chance(15)).cloned().collect();
                let mut updated = Vec::new();
                let mut stale = Vec::new();
                for old in picked {
                    let mut s = old.clone();
                    s.arrival_time_ms = clock;
                    s.status = (*rng.pick(STATUSES)).into();
                    s.prompt = Some(format!("updated watchdog {step}"));
                    s.cost_usd += 0.5;
                    let mut late = old.clone();
                    late.arrival_time_ms = clock - 1;
                    late.prompt = Some("stale cursor".into());
                    stale.push(late);
                    model.insert((s.trace_id.0, s.span_id.0), s.clone());
                    updated.push(s);
                }
                ingest(&k, &updated).await;
                if !stale.is_empty() {
                    ingest(&k, &stale).await;
                }
            }
            4 => k.compact_all().await.map(|_| ()).unwrap(),
            _ => {}
        }

        let live: Vec<&Span> = model.values().collect();
        assert_eq!(k.stats().await.total_rows, live.len() as u64, "step {step}: total_rows");
        let all = k.search(&search_req("", 0, SearchCountMode::Exact, SearchReturnMode::Spans)).await.unwrap();
        assert_eq!(all.total_matches, live.len() as u64, "step {step}: live span count");
        assert_eq!(count(&k, "\"stale cursor\"").await, 0, "step {step}: stale copy searchable");
        let (q, node) = ref_random_query(&mut rng, 2);
        let want = live.iter().filter(|s| ref_eval(&node, s)).count() as u64;
        assert_eq!(count(&k, &q).await, want, "step {step}: query {q:?}");
        if let Some(s) = live.get(rng.below(live.len().max(1))) {
            let mut want: Vec<(SpanId, String, Option<String>)> = live
                .iter()
                .filter(|x| x.trace_id == s.trace_id)
                .map(|x| (x.span_id, x.status.clone(), x.prompt.clone()))
                .collect();
            want.sort();
            let mut got: Vec<(SpanId, String, Option<String>)> = k
                .query_trace_detail(s.trace_id)
                .await
                .unwrap()
                .into_iter()
                .map(|x| (x.span_id, x.status, x.prompt))
                .collect();
            got.sort();
            assert_eq!(got, want, "step {step}: trace {:?} contents", s.trace_id);
        }
    }
}
