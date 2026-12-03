//! Tests for the embedded SQL endpoint's safety limits (`--features sql`, issue #14 review):
//! query size and depth (no stack overflow), the value-builder caps under a small memory limit,
//! erasure checks right before answering, timeout slot accounting and metrics, the paging cap,
//! the whole-response byte cap, and MCP row shape under a tight `max_bytes`.

use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use object_store::memory::InMemory;
use object_store::ObjectStore;
use serde_json::{json, Value};

use crate::engine::Config;
use crate::model::{AnnotationInput, DeleteRequest, KuraError};
use crate::sql::{sql_cursor, still_visible, test_hook, SqlResponse, MAX_SQL_RESPONSE_BYTES, PAGING_CAP_NOTICE};
use crate::sql_http::SqlRequest;
use crate::sql_tests::{cfg, fresh, ingest, mcp_sql, open_cfg, query, query_err, scalar, seed, span, tid, T0};

fn req(sql: &str, limit: usize, cursor: Option<String>) -> SqlRequest {
    SqlRequest { sql: sql.into(), limit: Some(limit), cursor }
}

fn assert_400(e: &KuraError, why: &str, sql: &str) {
    let KuraError::InvalidInput(msg) = e else { panic!("{}: expected 400, got {e}", &sql[..sql.len().min(80)]) };
    assert!(msg.contains(why), "{}: {msg}", &sql[..sql.len().min(80)]);
}

#[tokio::test]
async fn deep_expressions_and_long_union_chains_are_400_not_a_crash() {
    let (_store, k) = fresh().await;
    let chain = |n: usize| format!("SELECT 1{}", "+1".repeat(n - 1));
    let union = |n: usize| format!("SELECT 1{}", " UNION ALL SELECT 1".repeat(n - 1));
    let cases = [
        (chain(1_000), "operators deep"),
        (chain(32_000), "tokens"),
        (union(1_000), "UNION"),
        (format!("SELECT {}1{}", "(".repeat(200), ")".repeat(200)), "SQL parse error"),
        (format!("SELECT 1 WHERE {}", vec!["1 = 1"; 400].join(" OR ")), "operators deep"),
        (format!("SELECT CAST(1 AS INT){}", "::INT".repeat(300)), "operators deep"),
    ];
    for (sql, why) in &cases {
        assert_400(&query_err(&k, sql).await, why, sql);
    }
    // Queries just inside the caps plan and run.
    let sum = format!("SELECT {} AS s FROM generate_series(1, 3) AS t(v)", vec!["v"; 200].join(" + "));
    assert_eq!(scalar(&query(&k, &format!("SELECT sum(s) FROM ({sum})")).await), json!(1200));
    assert_eq!(scalar(&query(&k, &format!("SELECT count(*) FROM ({})", union(100))).await), json!(100));
    assert_eq!(scalar(&query(&k, "SELECT 1 + 1").await), json!(2), "the engine still answers");
}

#[tokio::test]
async fn value_builders_are_capped_under_a_small_memory_limit() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let k = open_cfg(&store, Config { sql_memory_limit_mb: 16, ..cfg("") }).await;
    let concat17 = format!("SELECT length(concat({}))", vec!["repeat('x', 1000)"; 17].join(", "));
    let rejected = [
        "SELECT length(repeat('x', 100000000))",
        "SELECT length(lpad('a', 30000000, 'b'))",
        "SELECT length(rpad('a', 30000000))",
        "SELECT cardinality(range(1, 4000000))",
        "SELECT cardinality(generate_series(1, 4000000))",
        "SELECT cardinality(array_repeat(1, 4000000))",
        "SELECT cardinality(list_repeat(1, 4000000))",
        "SELECT cardinality(array_resize([1], 4000000))",
        "SELECT cardinality(array_repeat(array_repeat(1, 10000), 10000))",
        "SELECT cardinality(range(TIMESTAMP '1970-01-01', TIMESTAMP '2100-01-01', INTERVAL '1 second'))",
        "SELECT cardinality(range(DATE '2000-01-01', DATE '2030-01-01', INTERVAL '1 month -27 days'))",
        // Per-row calls: each value is small enough to pass a naive check on constants.
        "SELECT sum(array_length(range(1, v + 300000))) FROM generate_series(1, 30) AS t(v)",
        "SELECT sum(length(repeat('x', v * 100000))) FROM generate_series(1, 30) AS t(v)",
        "SELECT sum(length(repeat('x', 1000 + v))) FROM generate_series(1, 2000) AS t(v)",
        &concat17,
    ];
    for sql in rejected {
        let e = query_err(&k, sql).await;
        let KuraError::InvalidInput(msg) = &e else { panic!("{sql}: expected 400, got {e}") };
        assert!(msg.contains("kura SQL limit") || msg.contains("at most 16 calls"), "{sql}: {msg}");
    }
    // Ordinary uses still work.
    let ok = [
        ("SELECT repeat('ab', 3)", json!("ababab")),
        ("SELECT lpad('7', 3, '0')", json!("007")),
        ("SELECT rpad('7', 3)", json!("7  ")),
        ("SELECT cardinality(range(1, 101))", json!(100)),
        ("SELECT cardinality(generate_series(1, 3))", json!(3)),
        ("SELECT cardinality(range(DATE '2024-01-01', DATE '2024-02-01', INTERVAL '1 day'))", json!(31)),
        ("SELECT cardinality(array_repeat('a', 3))", json!(3)),
        ("SELECT cardinality(array_resize([1, 2], 4))", json!(4)),
        ("SELECT sum(length(lpad(CAST(v AS VARCHAR), 8, '0'))) FROM generate_series(1, 5000) AS t(v)", json!(40000)),
    ];
    for (sql, want) in ok {
        assert_eq!(scalar(&query(&k, sql).await), want, "{sql}");
    }
}

#[tokio::test]
async fn span_erased_while_a_query_runs_is_a_503_not_an_answer() {
    let (_store, k) = fresh().await;
    seed(&k).await;
    let sql = "SELECT trace_id, prompt FROM kura_spans /* erase-mid-query */";
    let (reached, resume) = test_hook::pause_before_check(sql);
    let k = Arc::new(k);
    let k2 = k.clone();
    let running = tokio::spawn(async move { k2.sql(&req(sql, 100, None)).await });
    reached.await.unwrap();
    k.delete_data(&DeleteRequest { trace_id: Some(tid(1)), ..DeleteRequest::default() }).await.unwrap();
    resume.send(()).unwrap();
    let res = running.await.unwrap();
    assert!(matches!(&res, Err(KuraError::StorageUnavailable(m)) if m.contains("retry")), "{res:?}");
    // A retry reads the new snapshot and never shows the erased trace.
    let r = query(&k, sql).await;
    assert!(r.rows.iter().all(|row| row[0] != json!(tid(1))), "{:?}", r.rows);
}

fn ann(trace: u128, label: &str) -> AnnotationInput {
    AnnotationInput {
        trace_id: Some(tid(trace)),
        span_id: None,
        thread_id: None,
        key: "quality".into(),
        score: None,
        label: Some(label.into()),
        comment: None,
        source: "test".into(),
        idempotency_key: None,
    }
}

#[tokio::test]
async fn annotation_only_erasure_while_reading_annotations_is_a_503() {
    let (_store, k) = fresh().await;
    seed(&k).await;
    // Trace 99 has annotations but no spans, so erasing it rewrites annotation objects only.
    k.add_annotations(vec![ann(99, "secret"), ann(2, "keep")]).await.unwrap();
    let k = Arc::new(k);
    let ann_sql = "SELECT trace_id, label FROM kura_annotations /* ann-erase */";
    let span_sql = "SELECT count(*) FROM kura_spans /* ann-erase, spans only */";
    let (ann_reached, ann_resume) = test_hook::pause_before_check(ann_sql);
    let (span_reached, span_resume) = test_hook::pause_before_check(span_sql);
    let (k2, k3) = (k.clone(), k.clone());
    let ann_q = tokio::spawn(async move { k2.sql(&req(ann_sql, 100, None)).await });
    let span_q = tokio::spawn(async move { k3.sql(&req(span_sql, 100, None)).await });
    ann_reached.await.unwrap();
    span_reached.await.unwrap();
    let before = k.catalog.pin();
    k.delete_data(&DeleteRequest { trace_id: Some(tid(99)), ..DeleteRequest::default() }).await.unwrap();
    let after = k.catalog.pin();
    assert_eq!(before.revoked_run_ids, after.revoked_run_ids, "no span run was rewritten");
    ann_resume.send(()).unwrap();
    span_resume.send(()).unwrap();
    let res = ann_q.await.unwrap();
    assert!(matches!(&res, Err(KuraError::StorageUnavailable(m)) if m.contains("annotations")), "{res:?}");
    // The span-only query never read annotations, so the rewrite does not disturb it.
    assert_eq!(scalar(&span_q.await.unwrap().unwrap()), json!(5));
    assert!(still_visible(&before, &after, false).is_ok());
    assert!(still_visible(&before, &after, true).is_err());
    let r = query(&k, ann_sql).await;
    assert_eq!(r.rows, vec![vec![json!(tid(2)), json!("keep")]]);
}

#[tokio::test]
async fn kura_annotations_schema_matches_the_parquet_export() {
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    let (_store, k) = fresh().await;
    let bytes = bytes::Bytes::from(crate::catalog::encode_annotations_parquet(&[], 1).unwrap());
    let parquet = ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap().schema().clone();
    let want: Vec<(String, String)> = parquet.fields().iter().map(|f| (f.name().clone(), f.data_type().to_string())).collect();
    let r = query(&k, "SELECT * FROM kura_annotations").await;
    let got: Vec<(String, String)> = r.columns.iter().map(|c| (c.name.clone(), c.data_type.clone())).collect();
    assert_eq!(got, want);
}

// A worker that does not yield (blocked thread, like a CPU-bound operator) keeps its concurrency
// slot after its caller got the 504, until the worker itself ends.
#[tokio::test]
async fn a_timed_out_worker_keeps_its_slot_until_it_ends_and_timeouts_are_counted() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let k = Arc::new(open_cfg(&store, Config { query_timeout_secs: 1, max_concurrent_queries: 1, ..cfg("") }).await);
    let before = k.metrics.query_timeouts.load(Ordering::Relaxed);
    let sql = "SELECT 41 /* blocked worker */";
    test_hook::block_before_check(sql, Duration::from_millis(3_000));
    let started = Instant::now();
    let res = k.sql(&req(sql, 10, None)).await;
    assert!(matches!(res, Err(KuraError::QueryTimeout(_))), "{res:?}");
    assert!(started.elapsed() < Duration::from_millis(2_500), "{:?}", started.elapsed());
    let busy = k.sql(&req("SELECT 1", 10, None)).await;
    assert!(matches!(busy, Err(KuraError::RateLimited(_))), "the blocked worker still holds the slot: {busy:?}");
    tokio::time::sleep(Duration::from_millis(3_000).saturating_sub(started.elapsed()) + Duration::from_millis(300)).await;
    assert_eq!(scalar(&query(&k, "SELECT 2").await), json!(2), "slot freed once the worker ended");
    // A plan that stops at its own deadline is counted too.
    let slow = "SELECT sum(x * y) FROM generate_series(1, 200000) AS a(x) CROSS JOIN generate_series(1, 200000) AS b(y)";
    assert!(matches!(k.sql(&req(slow, 10, None)).await, Err(KuraError::QueryTimeout(_))));
    assert_eq!(k.metrics.query_timeouts.load(Ordering::Relaxed) - before, 2);
}

#[tokio::test]
async fn deadline_text_in_an_ordinary_error_is_a_400_not_a_504() {
    let (_store, k) = fresh().await;
    let sql = "SELECT CAST('kura SQL query passed its deadline' AS INT)";
    let e = query_err(&k, sql).await;
    assert_400(&e, "passed its deadline", sql);
}

#[tokio::test]
async fn paging_stops_at_the_offset_cap_without_a_broken_cursor() {
    let (_store, k) = fresh().await;
    let sql = "SELECT v FROM generate_series(1, 101500) AS t(v) ORDER BY v";
    // A page ending exactly at the cap gets a cursor; the page there has none, but says why.
    let r = k.sql(&req(sql, 1000, Some(sql_cursor(sql, 99_000).unwrap()))).await.unwrap();
    assert_eq!((r.row_count, r.has_more, r.notice.is_none()), (1000, true, true));
    let r = k.sql(&req(sql, 1000, r.next_cursor.clone())).await.unwrap();
    assert_eq!((r.row_offset, r.row_count, r.has_more), (100_000, 1000, true));
    assert_eq!(r.rows[0][0], json!(100_001));
    assert_eq!((r.next_cursor.clone(), r.notice.as_deref()), (None, Some(PAGING_CAP_NOTICE)));
    // A page crossing the cap: no cursor that would only be refused.
    let r = k.sql(&req(sql, 1000, Some(sql_cursor(sql, 99_500).unwrap()))).await.unwrap();
    assert_eq!((r.row_count, r.has_more, r.next_cursor.is_none(), r.notice.is_some()), (1000, true, true, true));
    // MCP never hands out a cursor past the cap either.
    let args = json!({"sql": sql, "limit": 1000, "max_bytes": 1200, "cursor": sql_cursor(sql, 99_990).unwrap()});
    let (is_err, text) = mcp_sql(&k, args).await;
    assert!(!is_err, "{text}");
    let v: Value = serde_json::from_str(&text).unwrap();
    match v["next_cursor"].as_str() {
        Some(c) => assert!(k.sql(&req(sql, 1, Some(c.into()))).await.is_ok(), "MCP cursor refused: {text}"),
        None => assert!(v["has_more"] == json!(true) && v["notice"].is_string(), "{text}"),
    }
}

#[tokio::test]
async fn the_whole_http_answer_stays_within_the_response_cap() {
    let (_store, k) = fresh().await;
    // 9 rows of this size fit the cap on their own (rows JSON = cap - 202 bytes), but not
    // together with the columns, cursor and other fields.
    let n = (MAX_SQL_RESPONSE_BYTES - 210) / 9 - 6;
    let sql = format!("SELECT v, repeat('x', {n}) AS s FROM generate_series(1, 10) AS t(v) ORDER BY v");
    let r: SqlResponse = k.sql(&req(&sql, 100, None)).await.unwrap();
    let len = serde_json::to_vec(&r).unwrap().len();
    assert!(len <= MAX_SQL_RESPONSE_BYTES, "{len} bytes");
    assert!(r.truncated && r.has_more && r.next_cursor.is_some(), "{} rows", r.row_count);
    assert_eq!(r.row_count, 8);
    // MCP cannot ask for a larger single row than the HTTP answer could hold.
    let huge = "SELECT repeat('x', 1000000) || repeat('y', 1000000) || repeat('z', 1000000) || repeat('w', 1000000) || \
                repeat('v', 1000000) || repeat('u', 1000000) || repeat('t', 1000000) || repeat('s', 1000000) || repeat('r', 1000000) AS big";
    let e = k.sql_with_cap(&req(huge, 1, None), 1024, true).await.unwrap_err();
    assert_400(&e, "response cap", huge);
}

#[tokio::test]
async fn mcp_json_rows_keep_every_column_under_a_tight_budget() {
    let (_store, k) = fresh().await;
    let mut s = span(5, 50, "th-wide", "planner", "ok", T0, r#"{"note": "long attributes"}"#);
    s.prompt = Some("p".repeat(5000));
    s.completion = Some("c".repeat(5000));
    ingest(&k, vec![s]).await;
    let sql = "SELECT trace_id, span_id, parent_span_id, thread_id, turn_index, agent, name, span_type, status, model, prompt, \
               completion, attributes_json, cost_usd FROM kura_spans";
    for max_bytes in [1024, 1500, 2500, 4000] {
        let (is_err, text) = mcp_sql(&k, json!({"sql": sql, "max_bytes": max_bytes})).await;
        assert!(text.len() <= max_bytes, "{max_bytes}: {} bytes", text.len());
        if is_err {
            assert!(text.contains("compact") && text.contains("fewer columns"), "{max_bytes}: {text}");
            continue;
        }
        let v: Value = serde_json::from_str(&text).unwrap();
        let rows = v["rows"].as_array().unwrap();
        assert_eq!(rows.len(), v["row_count"].as_u64().unwrap() as usize, "{text}");
        for row in rows {
            assert_eq!(row.as_array().unwrap().len(), 14, "{max_bytes}: row lost cells: {text}");
        }
        assert!(text.contains("omitted"), "{max_bytes}: long cells are cut, not dropped: {text}");
    }
    let (is_err, text) = mcp_sql(&k, json!({"sql": sql, "max_bytes": 2500})).await;
    assert!(!is_err, "2500 bytes is enough for one cut row: {text}");
    let (is_err, text) = mcp_sql(&k, json!({"sql": sql, "max_bytes": 1024, "format": "compact"})).await;
    assert!(!is_err && text.len() <= 1024, "{text}");
}
