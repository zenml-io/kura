//! Tests for the embedded SQL endpoint (`--features sql`, issue #14): the four tables, span dedup
//! and latest-wins annotation parity, promoted columns over mixed runs, the empty store, GDPR
//! deletes, the single-`SELECT` guard, paging and byte caps, the memory, timeout and concurrency
//! guards, the pinned store, MCP `kura_sql` budgets, and the HTTP route.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use object_store::memory::InMemory;
use object_store::path::Path as ObjPath;
use object_store::ObjectStore;
use serde_json::{json, Value};

use crate::auth::{AuthConfig, Authenticator};
use crate::catalog::SystemClock;
use crate::engine::{Config, Kura};
use crate::mcp::handle_rpc_value;
use crate::model::{AnnotationInput, DeleteRequest, KuraError, Span, SpanBatch, SpanId, ThreadId, TraceId};
use crate::promoted_attrs::PromotedAttrs;
use crate::span_parquet::span_arrow_schema;
use crate::sql::SqlResponse;
use crate::sql_http::SqlRequest;
use crate::sql_store::{run_key, PinnedRunStore};

pub(crate) const T0: i64 = 1_700_000_000_000;

pub(crate) fn span(trace: u128, id: u128, thread: &str, agent: &str, status: &str, start: i64, attrs: &str) -> Span {
    Span {
        trace_id: TraceId(trace),
        span_id: SpanId(id),
        parent_span_id: None,
        thread_id: ThreadId(thread.into()),
        turn_index: 0,
        agent: agent.into(),
        name: "step".into(),
        span_type: "llm".into(),
        status: status.into(),
        model: Some("m1".into()),
        provider: None,
        tool_name: None,
        start_time_ms: start,
        end_time_ms: start + 40,
        arrival_time_ms: start + 50,
        input_tokens: 10,
        output_tokens: 5,
        cost_usd: 0.25,
        prompt: Some(format!("prompt {id}")),
        completion: Some(format!("completion {id}")),
        tool_io_text: None,
        attributes_json: attrs.into(),
        feed_ms: None,
    }
}

pub(crate) fn cfg(promote: &str) -> Config {
    Config {
        auto_compact_wal_runs: 0,
        auto_compact_wal_rows: 0,
        promoted_attrs: PromotedAttrs::parse(promote).unwrap(),
        ..Config::default()
    }
}

pub(crate) async fn open_cfg(store: &Arc<dyn ObjectStore>, c: Config) -> Kura {
    Kura::open_with_store_and_clock(c, store.clone(), Arc::new(SystemClock)).await.unwrap()
}

pub(crate) async fn fresh() -> (Arc<dyn ObjectStore>, Kura) {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let k = open_cfg(&store, cfg("")).await;
    (store, k)
}

pub(crate) async fn ingest(k: &Kura, spans: Vec<Span>) {
    k.ingest(SpanBatch { batch_id: None, spans }).await.unwrap();
}

pub(crate) async fn query(k: &Kura, sql: &str) -> SqlResponse {
    k.sql(&SqlRequest { sql: sql.into(), limit: Some(1000), cursor: None }).await.unwrap_or_else(|e| panic!("{sql}: {e}"))
}

pub(crate) async fn query_err(k: &Kura, sql: &str) -> KuraError {
    match k.sql(&SqlRequest { sql: sql.into(), limit: None, cursor: None }).await {
        Ok(r) => panic!("{sql} must fail, got {} rows", r.row_count),
        Err(e) => e,
    }
}

pub(crate) fn scalar(r: &SqlResponse) -> Value {
    assert_eq!(r.rows.len(), 1, "{:?}", r.rows);
    r.rows[0][0].clone()
}

pub(crate) fn tid(n: u128) -> String {
    TraceId(n).to_ulid_string()
}

pub(crate) fn sid(n: u128) -> String {
    SpanId(n).to_ulid_string()
}

/// Three traces over two threads, ingested as two WAL runs.
pub(crate) async fn seed(k: &Kura) {
    ingest(k, vec![
        span(1, 11, "th-a", "planner", "ok", T0, "{}"),
        span(1, 12, "th-a", "retriever", "error", T0 + 100, "{}"),
        span(2, 21, "th-a", "writer", "ok", T0 + 200, "{}"),
    ])
    .await;
    ingest(k, vec![span(3, 31, "th-b", "planner", "timeout", T0 + 300, "{}"), span(3, 32, "th-b", "writer", "ok", T0 + 400, "{}")]).await;
}

#[tokio::test]
async fn sql_reads_every_table_and_joins_spans_with_annotations() {
    let (_store, k) = fresh().await;
    seed(&k).await;
    let ann = |trace: u128, label: Option<&str>, score: Option<f64>| AnnotationInput {
        trace_id: Some(tid(trace)),
        span_id: None,
        thread_id: None,
        key: "quality".into(),
        score,
        label: label.map(str::to_string),
        comment: None,
        source: "test".into(),
        idempotency_key: None,
    };
    k.add_annotations(vec![ann(1, Some("bad"), None), ann(3, None, Some(0.9))]).await.unwrap();

    assert_eq!(scalar(&query(&k, "SELECT count(*) AS n FROM kura_spans").await), json!(5));
    let traces = query(&k, "SELECT trace_id, root_agent, span_count, error_span_count, has_error, total_input_tokens FROM kura_traces ORDER BY trace_id").await;
    assert_eq!(traces.rows, vec![
        vec![json!(tid(1)), json!("planner"), json!(2), json!(1), json!(true), json!(20)],
        vec![json!(tid(2)), json!("writer"), json!(1), json!(0), json!(false), json!(10)],
        vec![json!(tid(3)), json!("planner"), json!(2), json!(1), json!(true), json!(20)],
    ]);
    let threads = query(&k, "SELECT thread_id, agent, trace_count, span_count, duration_ms FROM kura_threads ORDER BY thread_id").await;
    assert_eq!(threads.rows, vec![
        vec![json!("th-a"), json!("planner"), json!(2), json!(3), json!(240)],
        vec![json!("th-b"), json!("planner"), json!(1), json!(2), json!(140)],
    ]);
    let anns = query(&k, "SELECT * FROM kura_annotations ORDER BY trace_id").await;
    let names: Vec<&str> = anns.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["id", "trace_id", "span_id", "thread_id", "key", "score", "label", "comment", "source", "created_at_ms"]);
    assert_eq!(anns.row_count, 2);
    let joined = query(
        &k,
        "SELECT s.agent, count(*) AS n FROM kura_spans s JOIN kura_annotations a ON a.trace_id = s.trace_id \
         WHERE a.label = 'bad' GROUP BY s.agent ORDER BY s.agent",
    )
    .await;
    assert_eq!(joined.rows, vec![vec![json!("planner"), json!(1)], vec![json!("retriever"), json!(1)]]);
    // Window functions and HAVING, the gaps the typed endpoints cannot fill.
    let first_err = query(
        &k,
        "SELECT trace_id, span_id FROM (SELECT trace_id, span_id, row_number() OVER (PARTITION BY trace_id ORDER BY start_time_ms) AS rn \
         FROM kura_spans WHERE status IN ('error', 'timeout')) WHERE rn = 1 ORDER BY trace_id",
    )
    .await;
    assert_eq!(first_err.rows, vec![vec![json!(tid(1)), json!(sid(12))], vec![json!(tid(3)), json!(sid(31))]]);
    let having = query(&k, "SELECT agent FROM kura_spans GROUP BY agent HAVING count(*) > 1 ORDER BY agent").await;
    assert_eq!(having.rows, vec![vec![json!("planner")], vec![json!("writer")]]);
    let cols = query(&k, "SELECT start_time_ms, cost_usd, prompt FROM kura_spans LIMIT 1").await;
    let types: Vec<&str> = cols.columns.iter().map(|c| c.data_type.as_str()).collect();
    assert_eq!(types, ["Int64", "Float64", "LargeUtf8"]);
}

#[tokio::test]
async fn sql_works_in_local_data_dir_mode() {
    let dir = tempfile::tempdir().unwrap();
    let k = Kura::open(Config { data_dir: Some(dir.path().to_path_buf()), ..cfg("") }).await.unwrap();
    seed(&k).await;
    assert_eq!(scalar(&query(&k, "SELECT count(DISTINCT trace_id) FROM kura_spans").await), json!(3));
    k.compact_all().await.unwrap();
    assert_eq!(scalar(&query(&k, "SELECT sum(span_count) FROM kura_traces").await), json!(5));
    k.shutdown().await;
}

#[tokio::test]
async fn repeated_span_appears_once_as_the_winning_copy() {
    let (_store, k) = fresh().await;
    let mut first = span(7, 70, "th-d", "planner", "ok", T0, "{}");
    first.completion = Some("first copy".into());
    ingest(&k, vec![first.clone(), span(7, 71, "th-d", "writer", "ok", T0 + 10, "{}")]).await;
    tokio::time::sleep(Duration::from_millis(5)).await;
    let mut second = first.clone();
    second.completion = Some("second copy".into());
    second.status = "error".into();
    ingest(&k, vec![second]).await;

    let check = |r: SqlResponse| assert_eq!(r.rows, vec![vec![json!("second copy"), json!("error")]]);
    let sql = format!("SELECT completion, status FROM kura_spans WHERE span_id = '{}'", sid(70));
    check(query(&k, &sql).await);
    assert_eq!(scalar(&query(&k, "SELECT count(*) FROM kura_spans").await), json!(2));
    assert_eq!(scalar(&query(&k, "SELECT error_span_count FROM kura_traces").await), json!(1));
    // The native trace load returns the same winner.
    let native = crate::trace_load::execute_trace_detail_query(&k.io, &k.catalog.pin(), TraceId(7)).await.unwrap();
    let winner = native.iter().find(|s| s.span_id == SpanId(70)).unwrap();
    assert_eq!(winner.completion.as_deref(), Some("second copy"));
    // Compaction keeps only the winner; the answer does not change.
    k.compact_all().await.unwrap();
    check(query(&k, &sql).await);
    assert_eq!(scalar(&query(&k, "SELECT count(*) FROM kura_spans").await), json!(2));
}

#[tokio::test]
async fn latest_annotation_wins_in_kura_annotations() {
    let (_store, k) = fresh().await;
    seed(&k).await;
    for label in ["first", "second", "third"] {
        let inp = AnnotationInput {
            trace_id: Some(tid(2)),
            span_id: None,
            thread_id: None,
            key: "Triage".into(),
            score: None,
            label: Some(label.into()),
            comment: None,
            source: "judge".into(),
            idempotency_key: None,
        };
        k.add_annotations(vec![inp]).await.unwrap();
    }
    let r = query(&k, "SELECT trace_id, label FROM kura_annotations").await;
    assert_eq!(r.rows, vec![vec![json!(tid(2)), json!("third")]]);
    let listed = k.list_annotations(Some(&tid(2)), None, None).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].label.as_deref(), Some("third"));
}

#[tokio::test]
async fn promoted_columns_read_the_same_across_mixed_runs() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    // Run A: no promoted columns. Run B: `lat` promoted as f64. Run C: `lat` promoted as i64.
    let k = open_cfg(&store, cfg("")).await;
    ingest(&k, vec![span(1, 1, "t", "a", "ok", T0, r#"{"lat": 5}"#)]).await;
    drop(k);
    let k = open_cfg(&store, cfg("lat:f64")).await;
    ingest(&k, vec![span(2, 2, "t", "a", "ok", T0 + 1, r#"{"Lat": 7.5}"#)]).await;
    let r = query(&k, r#"SELECT "attr.lat" FROM kura_spans ORDER BY start_time_ms"#).await;
    assert_eq!(r.columns[0].data_type, "Float64");
    assert_eq!(r.rows, vec![vec![json!(5.0)], vec![json!(7.5)]]);
    let r = query(&k, r#"SELECT span_id FROM kura_spans WHERE "attr.lat" > 6"#).await;
    assert_eq!(r.rows, vec![vec![json!(sid(2))]]);
    drop(k);
    let k = open_cfg(&store, cfg("lat:i64")).await;
    ingest(&k, vec![span(3, 3, "t", "a", "ok", T0 + 2, r#"{"lat": {"x": 1}, "LAT": 9}"#)]).await;
    // Stored types now conflict (f64 in B, i64 in C), so every row reads `attributes_json` as i64.
    let r = query(&k, r#"SELECT "attr.lat" FROM kura_spans ORDER BY start_time_ms"#).await;
    assert_eq!(r.columns[0].data_type, "Int64");
    assert_eq!(r.rows, vec![vec![json!(5)], vec![Value::Null], vec![json!(9)]]);
    let r = query(&k, "SELECT kura_attr_f64(attributes_json, 'LAT'), kura_attr_str(attributes_json, 'lat') FROM kura_spans ORDER BY start_time_ms").await;
    assert_eq!(r.rows, vec![vec![json!(5.0), Value::Null], vec![json!(7.5), Value::Null], vec![json!(9.0), Value::Null]]);
    k.compact_all().await.unwrap();
    let r = query(&k, r#"SELECT "attr.lat" FROM kura_spans ORDER BY start_time_ms"#).await;
    assert_eq!(r.rows, vec![vec![json!(5)], vec![Value::Null], vec![json!(9)]]);
}

#[tokio::test]
async fn empty_store_answers_with_the_span_schema() {
    let (_store, k) = fresh().await;
    let all = query(&k, "SELECT * FROM kura_spans").await;
    let names: Vec<&str> = all.columns.iter().map(|c| c.name.as_str()).collect();
    let want: Vec<String> = span_arrow_schema().fields().iter().map(|f| f.name().clone()).collect();
    assert_eq!(names, want);
    assert_eq!((all.row_count, all.has_more), (0, false));
    for sql in ["SELECT count(*) FROM kura_spans", "SELECT count(*) FROM kura_traces", "SELECT count(*) FROM kura_threads", "SELECT count(*) FROM kura_annotations"] {
        assert_eq!(scalar(&query(&k, sql).await), json!(0), "{sql}");
    }
    let promoted = Kura::open_in_memory(cfg("lat:f64")).await.unwrap();
    let r = query(&promoted, "SELECT * FROM kura_spans").await;
    assert_eq!(r.columns.len(), 23);
    assert_eq!(r.columns[22].name, "attr.lat");
}

#[tokio::test]
async fn rows_deleted_by_gdpr_never_appear_even_before_gc() {
    let (_store, k) = fresh().await;
    seed(&k).await;
    let before = k.catalog.pin();
    k.delete_data(&DeleteRequest { trace_id: Some(tid(1)), ..DeleteRequest::default() }).await.unwrap();
    let after = k.catalog.pin();
    assert!(!after.revoked_run_ids.is_empty(), "the delete must revoke the rewritten run");
    let gone = format!("SELECT count(*) FROM kura_spans WHERE trace_id = '{}'", tid(1));
    assert_eq!(scalar(&query(&k, &gone).await), json!(0));
    assert_eq!(scalar(&query(&k, "SELECT count(*) FROM kura_spans").await), json!(3));
    assert_eq!(scalar(&query(&k, &format!("SELECT count(*) FROM kura_traces WHERE trace_id = '{}'", tid(1))).await), json!(0));

    // A store pinned BEFORE the delete refuses the revoked run, and the current one does not list it.
    let revoked = after.revoked_run_ids[0].clone();
    let old = PinnedRunStore::new(k.io.clone(), k.catalog.clone(), before);
    let err = old.get_range(&ObjPath::from(run_key(&revoked)), 0..4).await.unwrap_err();
    assert!(err.to_string().contains("revoked"), "{err}");
    let cur = PinnedRunStore::new(k.io.clone(), k.catalog.clone(), after.clone());
    assert!(cur.head(&ObjPath::from(run_key(&revoked))).await.is_err());
    // No SQL text can name the retired object (or any other storage key) directly.
    let e = query_err(&k, &format!("SELECT * FROM '{}'", run_key(&revoked))).await;
    assert!(matches!(e, KuraError::InvalidInput(_)), "{e}");
}

#[tokio::test]
async fn only_one_read_only_select_is_accepted() {
    let (_store, k) = fresh().await;
    seed(&k).await;
    let rejected = [
        ("DROP TABLE kura_spans", "DROP TABLE"),
        ("INSERT INTO kura_spans (agent) VALUES ('x')", "INSERT"),
        ("UPDATE kura_spans SET agent = 'x'", "UPDATE"),
        ("DELETE FROM kura_spans", "DELETE"),
        ("CREATE TABLE t AS SELECT 1", "CREATE TABLE"),
        ("CREATE VIEW v AS SELECT 1", "CREATE VIEW"),
        ("CREATE EXTERNAL TABLE t STORED AS PARQUET LOCATION '/etc/x'", "CREATE EXTERNAL TABLE"),
        ("ALTER TABLE kura_spans ADD COLUMN x INT", "ALTER TABLE"),
        ("COPY (SELECT 1) TO '/tmp/kura-sql-copy.parquet'", "COPY"),
        ("SET datafusion.execution.target_partitions = 1", "SET"),
        ("SHOW TABLES", "SHOW"),
        ("EXPLAIN SELECT 1", "EXPLAIN"),
        ("PREPARE p AS SELECT 1", "PREPARE"),
        ("EXECUTE p", "EXECUTE"),
        ("SELECT 1; SELECT 2", "exactly one"),
        ("SELECT 1; DROP TABLE kura_spans", "exactly one"),
        ("", "empty"),
        (" ;  ", "empty"),
        ("/* hello */", "empty"),
        ("-- hello", "empty"),
        ("/* a */ ; -- b", "empty"),
        ("VALUES (1), (2)", "VALUES"),
        ("SELECT 1 UNION ALL VALUES (2)", "VALUES"),
        ("(VALUES (1))", "VALUES"),
        ("TABLE kura_spans", "TABLE"),
        ("SELECT * FROM '/etc/passwd'", "file and URL"),
        ("SELECT * FROM 'runs/x.krun'", "file and URL"),
        ("SELECT * FROM read_parquet('/etc/passwd')", "table function"),
        ("SELECT * FROM read_csv('/etc/passwd')", "table function"),
        ("SELECT 1 AS a INTO t", "INTO"),
        ("SELECT * FROM (DELETE FROM kura_spans RETURNING *)", "SQL"),
    ];
    for (sql, why) in rejected {
        let e = query_err(&k, sql).await;
        let KuraError::InvalidInput(msg) = &e else { panic!("{sql}: expected 400, got {e}") };
        assert!(msg.contains(why), "{sql}: {msg}");
    }
    // Unknown tables and URL-style names never resolve to storage.
    for sql in ["SELECT * FROM secret_table", "SELECT * FROM \"file:///etc/passwd\""] {
        assert!(matches!(query_err(&k, sql).await, KuraError::InvalidInput(_)), "{sql}");
    }
    for sql in ["SELECT 1;", "WITH x AS (SELECT 1 AS a) SELECT a FROM x", "SELECT * FROM generate_series(1, 3)", "SELECT x FROM (VALUES (1), (2)) AS t(x)", "SELECT 1 UNION SELECT 2 INTERSECT SELECT 2"] {
        query(&k, sql).await;
    }
    assert_eq!(scalar(&query(&k, "SELECT count(*) FROM kura_spans").await), json!(5), "rejected statements changed nothing");
}

#[tokio::test]
async fn limit_cursor_paging_and_byte_cap() {
    let (_store, k) = fresh().await;
    ingest(&k, (0..250u128).map(|i| span(100 + i / 10, 1000 + i, "th", "a", "ok", T0 + i as i64, "{}")).collect()).await;
    let sql = "SELECT span_id FROM kura_spans ORDER BY span_id";
    let (mut seen, mut cursor, mut pages) = (Vec::new(), None, Vec::new());
    loop {
        let r = k.sql(&SqlRequest { sql: sql.into(), limit: Some(100), cursor: cursor.clone() }).await.unwrap();
        assert_eq!(r.row_offset, seen.len());
        pages.push((r.row_count, r.has_more));
        seen.extend(r.rows.iter().map(|row| row[0].as_str().unwrap().to_string()));
        cursor = r.next_cursor.clone();
        assert_eq!(cursor.is_some(), r.has_more);
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(pages, [(100, true), (100, true), (50, false)]);
    let want: Vec<String> = (0..250u128).map(|i| sid(1000 + i)).collect();
    assert_eq!(seen, want);
    // Default page size, bad limits, and a cursor reused with another query.
    let r = k.sql(&SqlRequest { sql: sql.into(), limit: None, cursor: None }).await.unwrap();
    assert_eq!((r.row_count, r.has_more), (100, true));
    for limit in [0, 1001] {
        assert!(matches!(k.sql(&SqlRequest { sql: sql.into(), limit: Some(limit), cursor: None }).await, Err(KuraError::InvalidInput(_))));
    }
    let other = SqlRequest { sql: "SELECT trace_id FROM kura_spans".into(), limit: None, cursor: r.next_cursor.clone() };
    assert!(matches!(k.sql(&other).await, Err(KuraError::InvalidInput(m)) if m.contains("different query")));
    // The byte cap ends a page early; the cursor resumes right after the last row returned.
    let capped = k.sql_with_cap(&SqlRequest { sql: sql.into(), limit: Some(1000), cursor: None }, 300, false).await.unwrap();
    assert!(capped.truncated && capped.has_more && capped.row_count > 0 && capped.row_count < 20, "{capped:?}");
    let next = k.sql(&SqlRequest { sql: sql.into(), limit: Some(1), cursor: capped.next_cursor.clone() }).await.unwrap();
    assert_eq!(next.rows[0][0], json!(want[capped.row_count]));
    let one_row = k.sql_with_cap(&SqlRequest { sql: "SELECT repeat('x', 5000) AS big".into(), limit: None, cursor: None }, 1000, false).await;
    assert!(matches!(one_row, Err(KuraError::InvalidInput(m)) if m.contains("response cap")));
}

#[tokio::test]
async fn memory_limit_fails_cleanly_instead_of_growing() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let k = open_cfg(&store, Config { sql_memory_limit_mb: 16, ..cfg("") }).await;
    let e = query_err(&k, "SELECT v % 3000000 AS g, count(*) AS n FROM generate_series(1, 6000000) AS t(v) GROUP BY g ORDER BY n DESC").await;
    assert!(matches!(&e, KuraError::InvalidInput(m) if m.contains("memory limit")), "{e}");
    // The engine still answers afterwards.
    assert_eq!(scalar(&query(&k, "SELECT 1 + 1").await), json!(2));
}

// A single-threaded caller runtime: SQL runs on its own threads, so even here the runaway query
// never blocks the caller (the second query is refused at once, not after the first one ends).
#[tokio::test]
async fn timeout_stops_a_runaway_query_and_concurrency_is_capped() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let k = Arc::new(open_cfg(&store, Config { query_timeout_secs: 1, max_concurrent_queries: 1, ..cfg("") }).await);
    let slow = "SELECT sum(x * y) FROM generate_series(1, 200000) AS a(x) CROSS JOIN generate_series(1, 200000) AS b(y)";
    let k2 = k.clone();
    let started = Instant::now();
    let runaway = tokio::spawn(async move { k2.sql(&SqlRequest { sql: slow.into(), limit: None, cursor: None }).await });
    tokio::time::sleep(Duration::from_millis(300)).await;
    let busy = k.sql(&SqlRequest { sql: "SELECT 1".into(), limit: None, cursor: None }).await;
    assert!(matches!(busy, Err(KuraError::RateLimited(_))), "{busy:?}");
    let res = runaway.await.unwrap();
    assert!(matches!(res, Err(KuraError::QueryTimeout(_))), "{res:?}");
    assert!(started.elapsed() < Duration::from_secs(5), "timeout must stop the query promptly: {:?}", started.elapsed());
    // The permit was released and the SQL threads are free again (the runaway work stopped).
    let t = Instant::now();
    assert_eq!(scalar(&query(&k, "SELECT 2").await), json!(2));
    assert!(t.elapsed() < Duration::from_secs(2), "SQL threads still busy: {:?}", t.elapsed());
}

#[tokio::test]
async fn pinned_store_refuses_everything_but_snapshot_reads() {
    let (_store, k) = fresh().await;
    seed(&k).await;
    let snap = k.catalog.pin();
    let s = PinnedRunStore::new(k.io.clone(), k.catalog.clone(), snap.clone());
    let live = ObjPath::from(run_key(&snap.live_runs[0].id));
    let size = s.head(&live).await.unwrap().size;
    assert_eq!(size, snap.live_runs[0].parquet_http_len());
    assert_eq!(&s.get_range(&live, size - 4..size).await.unwrap()[..], b"PAR1");
    assert!(s.get_range(&live, size - 4..size + 1).await.is_err());
    for bad in ["CURRENT", "runs/unknown.krun", "../CURRENT", &snap.live_runs[0].object_key] {
        assert!(s.get(&ObjPath::from(bad)).await.is_err(), "{bad}");
    }
    assert!(s.put(&live, bytes::Bytes::from_static(b"x").into()).await.is_err());
    assert!(s.delete(&live).await.is_err());
    assert!(s.copy(&live, &ObjPath::from("runs/copy.krun")).await.is_err());
    let listed: BTreeSet<String> = futures::StreamExt::collect::<Vec<_>>(s.list(None)).await.into_iter().map(|m| m.unwrap().location.to_string()).collect();
    let want: BTreeSet<String> = snap.live_runs.iter().map(|r| run_key(&r.id)).collect();
    assert_eq!(listed, want);
}

pub(crate) async fn mcp_sql(k: &Kura, args: Value) -> (bool, String) {
    let req = json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "kura_sql", "arguments": args}});
    let resp = handle_rpc_value(k, req).await.unwrap();
    let text = resp["result"]["content"][0]["text"].as_str().unwrap_or_default().to_string();
    (resp["result"]["isError"] == json!(true), text)
}

#[tokio::test]
async fn mcp_kura_sql_respects_max_bytes_and_pages_exactly_once() {
    let (_store, k) = fresh().await;
    ingest(&k, (0..120u128).map(|i| span(200 + i / 6, 5000 + i, "th", "a", "ok", T0 + i as i64, "{}")).collect()).await;
    let list = handle_rpc_value(&k, json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list"})).await.unwrap();
    assert!(list["result"]["tools"].as_array().unwrap().iter().any(|t| t["name"] == "kura_sql"));
    let sql = "SELECT span_id, prompt FROM kura_spans ORDER BY span_id";
    for format in ["json", "compact"] {
        let (mut seen, mut cursor) = (Vec::new(), None::<String>);
        loop {
            let mut args = json!({"sql": sql, "limit": 1000, "max_bytes": 1500, "format": format});
            if let Some(c) = &cursor {
                args["cursor"] = json!(c);
            }
            let (is_err, text) = mcp_sql(&k, args).await;
            assert!(!is_err, "{text}");
            assert!(text.len() <= 1500, "{format}: {} bytes", text.len());
            if format == "json" {
                let v: Value = serde_json::from_str(&text).unwrap();
                seen.extend(v["rows"].as_array().unwrap().iter().map(|r| r[0].as_str().unwrap().to_string()));
                cursor = v["next_cursor"].as_str().map(str::to_string);
            } else {
                let marker = text.lines().next().unwrap().split("marker=").nth(1).unwrap().split(' ').next().unwrap().to_string();
                for line in text.lines().skip(1) {
                    if let Some(rest) = line.strip_prefix(&marker) {
                        cursor = rest.split("next_cursor=").nth(1).map(str::to_string);
                    } else {
                        seen.push(line.split('\t').next().unwrap().to_string());
                    }
                }
            }
            if cursor.is_none() {
                break;
            }
        }
        let want: Vec<String> = (0..120u128).map(|i| sid(5000 + i)).collect();
        assert_eq!(seen, want, "{format}");
    }
    let (is_err, text) = mcp_sql(&k, json!({"sql": "DROP TABLE kura_spans"})).await;
    assert!(is_err && text.contains("only read-only SELECT"), "{text}");
    let (is_err, text) = mcp_sql(&k, json!({"sql": "SELECT NULL AS n, '\\N' AS s", "format": "compact"})).await;
    assert!(!is_err && text.contains("\\N\t\\\\N"), "{text}");
}

#[tokio::test]
async fn http_sql_route_answers_json_and_maps_errors() {
    let (_store, k) = fresh().await;
    seed(&k).await;
    let eng = Arc::new(k);
    let (addr, srv) = crate::auth_tests::spawn(eng.clone(), Authenticator::new(&AuthConfig::default(), true).unwrap()).await;
    let body = json!({"sql": "SELECT agent, count(*) AS n FROM kura_spans GROUP BY agent ORDER BY agent", "limit": 2}).to_string();
    let (status, resp) = crate::auth_tests::send(addr, "POST", "/v1/sql", None, Some(&body), true).await;
    assert_eq!(status, 200, "{resp}");
    let v: Value = serde_json::from_str(resp.split_once("\r\n\r\n").unwrap().1).unwrap();
    assert_eq!(v["columns"][1], json!({"name": "n", "data_type": "Int64"}));
    assert_eq!(v["rows"], json!([["planner", 2], ["retriever", 1]]));
    assert_eq!((v["row_count"].clone(), v["has_more"].clone()), (json!(2), json!(true)));
    assert!(v["next_cursor"].is_string() && v["manifest_generation"].is_u64() && v["elapsed_ms"].is_u64());
    let drop_body = json!({"sql": "DROP TABLE kura_spans"}).to_string();
    let (status, resp) = crate::auth_tests::send(addr, "POST", "/v1/sql", None, Some(&drop_body), true).await;
    assert_eq!(status, 400, "{resp}");
    let unknown = json!({"sql": "SELECT 1", "nope": true}).to_string();
    let (status, _) = crate::auth_tests::send(addr, "POST", "/v1/sql", None, Some(&unknown), false).await;
    assert_eq!(status, 422, "unknown request fields are rejected");
    crate::auth_tests::stop(eng, srv).await;
}
