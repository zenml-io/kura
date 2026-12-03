//! Regression tests for span dedup review findings: zero-output compaction reconciliation,
//! retention over superseded copies, legacy (`deduped: false`) runs with in-run repeats, the
//! commit-order tie-break across rewrites, and trajectory window candidates.

use std::sync::Arc;

use object_store::path::Path as ObjPath;
use object_store::ObjectStore;
use serde_json::json;

use crate::catalog::SystemClock;
use crate::engine::{Config, Kura};
use crate::fuzz_tests::{random_spans, Rng};
use crate::gdpr_delete_tests::{CurrentPut, HoldingStore, PREFIX};
use crate::model::{
    DeleteRequest, MetadataFilter, RetentionRequest, Span, SpanBatch, SpanId, ThreadId, TraceId,
    TracePatternQuery,
};
use crate::run::{build_run, RunKind};

fn span(trace: u128, sid: u128, thread: &str, status: &str, arrival: i64, prompt: &str) -> Span {
    let mut s = random_spans(&mut Rng::new(3), 1).remove(0);
    s.trace_id = TraceId(trace);
    s.span_id = SpanId(sid);
    s.parent_span_id = None;
    s.thread_id = ThreadId(thread.into());
    s.agent = "support-triage".into();
    s.status = status.into();
    s.prompt = Some(prompt.into());
    s.completion = None;
    s.tool_io_text = None;
    s.start_time_ms = 1_000;
    s.end_time_ms = 1_900;
    s.arrival_time_ms = arrival;
    s
}

async fn ingest(k: &Kura, spans: Vec<Span>) {
    k.ingest(SpanBatch { batch_id: None, spans }).await.unwrap();
}

fn stored_rows(k: &Kura) -> u64 {
    k.live_runs_info().runs.iter().map(|r| u64::from(r.row_count)).sum()
}

async fn visible(k: &Kura, trace: u128) -> Vec<Span> {
    k.query_trace_detail(TraceId(trace)).await.unwrap()
}

fn wal_only() -> Config {
    Config { auto_compact_wal_runs: 0, auto_compact_wal_rows: 0, ..Config::default() }
}

// --- Zero-output compaction (every input row superseded) -------------------------------------

fn holding_config() -> Config {
    let mut cfg = wal_only();
    cfg.s3.prefix = PREFIX.into();
    cfg.cache_max_bytes = 8 * 1024 * 1024;
    // Small batches so the 8-row compacted run is never folded into the WAL compaction.
    cfg.compact_batch_max_rows = 8;
    cfg.max_spans_per_compacted_run = 8;
    cfg.retired_deletion_grace_secs = 0;
    cfg
}

/// A compacted run holds 8 spans (arrival 200) and one WAL run holds a stale copy (arrival 100)
/// of one of them, so compacting the WAL run drops its only row and publishes no output run.
async fn superseded_wal_setup(store: &Arc<HoldingStore>) -> (Kura, crate::run::RunRef) {
    let k = Kura::open_with_store_and_clock(holding_config(), store.clone(), Arc::new(SystemClock)).await.unwrap();
    ingest(&k, (1..=8).map(|i| span(1, i, "th", "ok", 200, "fresh")).collect()).await;
    k.compact_all().await.unwrap();
    ingest(&k, vec![span(1, 1, "th", "ok", 100, "stale")]).await;
    let wal = k.pin_manifest().live_runs.iter().find(|r| r.kind == RunKind::Wal).unwrap().clone();
    assert_eq!(k.stats().await.total_rows, 8);
    (k, wal)
}

async fn exists(store: &HoldingStore, key: &str) -> bool {
    store.inner.head(&ObjPath::from(key)).await.is_ok()
}

/// Every run `CURRENT` lists must still exist after the writer reclaims what it retired.
async fn assert_no_dangling_live_run(k: &Kura, store: &HoldingStore, when: &str) {
    k.reclaim_retired_now().await;
    for r in &k.pin_manifest().live_runs {
        assert!(exists(store, &r.object_key).await, "{when}: live run {} was deleted", r.id);
    }
    let raw = store.inner.get(&ObjPath::from(format!("{PREFIX}/CURRENT"))).await.unwrap().bytes().await.unwrap();
    let cur: crate::catalog::Manifest = serde_json::from_slice(&raw).unwrap();
    for r in &cur.live_runs {
        assert!(exists(store, &r.object_key).await, "{when}: run {} in stored CURRENT was deleted", r.id);
    }
}

#[tokio::test]
async fn zero_output_compaction_whose_put_never_lands_keeps_its_input() {
    let store = Arc::new(HoldingStore::default());
    let (k, wal) = superseded_wal_setup(&store).await;
    store.queue(CurrentPut::Hold);
    assert!(k.compact_all().await.is_err(), "the CURRENT PUT never landed, so compaction must fail");
    assert!(k.pin_manifest().live_runs.iter().any(|r| r.id == wal.id), "input is still live");
    assert_no_dangling_live_run(&k, &store, "after failed PUT").await;
    assert!(exists(&store, &wal.object_key).await, "a still-live input must never be reclaimed");
    assert_eq!(visible(&k, 1).await.len(), 8);

    // The retry lands: the input leaves CURRENT and is reclaimed; nothing visible changes.
    k.compact_all().await.unwrap();
    assert!(k.pin_manifest().live_runs.iter().all(|r| r.id != wal.id));
    assert_no_dangling_live_run(&k, &store, "after retry").await;
    assert!(!exists(&store, &wal.object_key).await, "retired input is reclaimed once committed");
    assert_eq!((stored_rows(&k), k.stats().await.total_rows), (8, 8));
    assert!(visible(&k, 1).await.iter().all(|s| s.prompt.as_deref() == Some("fresh")));
}

#[tokio::test]
async fn zero_output_compaction_after_412_retries_and_commits() {
    let store = Arc::new(HoldingStore::default());
    let (k, wal) = superseded_wal_setup(&store).await;
    // An ingest whose CURRENT PUT is held in flight, then delivered just before the compaction
    // CAS: the compaction gets a 412 from its own writer and must retry, not claim success.
    store.queue(CurrentPut::Hold);
    assert!(k.ingest(SpanBatch { batch_id: Some("x".into()), spans: vec![span(2, 1, "th2", "ok", 300, "x")] }).await.is_err());
    store.queue(CurrentPut::ReleaseHeldFirst);
    k.compact_all().await.unwrap();
    assert!(k.pin_manifest().live_runs.iter().all(|r| r.id != wal.id), "retry committed");
    assert_no_dangling_live_run(&k, &store, "after 412 retry").await;
    assert_eq!(visible(&k, 1).await.len(), 8);
    assert_eq!(visible(&k, 2).await.len(), 1, "the delivered ingest stays live");
    assert_eq!(k.stats().await.total_rows, 9);
}

// --- Retention over superseded copies -------------------------------------------------------

fn retention(keep_errors: bool) -> RetentionRequest {
    RetentionRequest { retention_days: 1, keep_errors, keep_annotated: false }
}

/// A stale `error` copy whose winner is `ok` must not protect its trace from expiry.
#[tokio::test]
async fn keep_errors_ignores_superseded_error_copy() {
    let k = Kura::open_in_memory(wal_only()).await.unwrap();
    ingest(&k, vec![span(10, 1, "th", "error", 100, "draft")]).await;
    ingest(&k, vec![span(10, 1, "th", "ok", 200, "final")]).await;
    let rep = k.apply_retention(&retention(true)).await.unwrap();
    assert_eq!((rep.spans_kept, rep.spans_expired), (0, 1), "one visible span expired");
    assert!(visible(&k, 10).await.is_empty());
    assert_eq!((stored_rows(&k), k.stats().await.total_rows), (0, 0));

    // The reverse: the winning copy is the error, so the trace is protected.
    let k = Kura::open_in_memory(wal_only()).await.unwrap();
    ingest(&k, vec![span(11, 1, "th", "ok", 100, "draft")]).await;
    ingest(&k, vec![span(11, 1, "th", "error", 200, "final")]).await;
    k.apply_retention(&retention(true)).await.unwrap();
    assert_eq!(visible(&k, 11).await[0].status, "error");
}

/// Two expired runs both hold a copy of one protected span: the merged rewrite keeps one row.
#[tokio::test]
async fn retention_rewrite_of_two_runs_with_one_protected_span_stays_deduped() {
    let k = Kura::open_in_memory(wal_only()).await.unwrap();
    ingest(&k, vec![span(20, 1, "th", "error", 100, "first"), span(21, 1, "u1", "ok", 100, "u")]).await;
    ingest(&k, vec![span(20, 1, "th", "error", 150, "second"), span(22, 1, "u2", "ok", 150, "u")]).await;
    let rep = k.apply_retention(&retention(true)).await.unwrap();
    assert_eq!((rep.spans_kept, rep.spans_expired), (1, 2));
    assert_eq!((stored_rows(&k), k.stats().await.total_rows), (1, 1), "no repeat stored in the rewrite");
    assert_eq!(visible(&k, 20).await[0].prompt.as_deref(), Some("second"));
    assert!(k.pin_manifest().live_runs.iter().all(|r| r.deduped));
    k.compact_all().await.unwrap();
    assert_eq!((stored_rows(&k), k.stats().await.total_rows), (1, 1));
}

// --- Legacy runs written before span dedup ---------------------------------------------------

/// A pre-dedup run (`deduped: false`, `commit_gen: 0`) that stores two copies of one span is the
/// only live run: every read path shows one copy, and compaction counts one row.
#[tokio::test]
async fn legacy_single_run_repeat_is_hidden_and_compacted_away() {
    let k = Kura::open_in_memory(wal_only()).await.unwrap();
    let rows = vec![
        span(30, 1, "th", "error", 100, "stale draft"),
        span(30, 1, "th", "ok", 200, "final answer"),
        span(30, 2, "th", "ok", 100, "other"),
    ];
    let mut built = build_run(rows, RunKind::Wal, |id| format!("kura/runs/{id}.krun"), 3).unwrap();
    built.run_ref.deduped = false;
    k.publish_built_run_for_test(built).await;
    assert_eq!(k.pin_manifest().live_runs.len(), 1);

    assert_eq!(k.stats().await.total_rows, 2);
    let v = visible(&k, 30).await;
    assert_eq!(v.len(), 2);
    assert!(v.iter().any(|s| s.prompt.as_deref() == Some("final answer")));
    assert!(v.iter().all(|s| s.prompt.as_deref() != Some("stale draft")));
    assert_eq!(k.query_thread(&ThreadId("th".into())).await.unwrap().len(), 2);
    let filter = |status: &str| MetadataFilter {
        agent: "support-triage".into(),
        status: status.into(),
        window_start_ms: i64::MIN,
        window_end_ms: i64::MAX,
        top_k: 10,
    };
    assert!(k.query_filter(&filter("error")).await.unwrap().is_empty(), "stale copy's metadata row hidden");
    assert_eq!(k.query_filter(&filter("ok")).await.unwrap().len(), 2, "winner row re-added from Parquet");
    let threads = k.list_threads(10, None, None).await.unwrap();
    assert_eq!((threads[0].span_count, threads[0].error_count), (2, 0));
    let sql = k.duckdb_view_sql("http", "http://127.0.0.1:1", "kura_spans").await.unwrap();
    assert!(sql.contains("QUALIFY") && sql.contains("file_row_number DESC"), "{sql}");

    let rep = k.compact_all().await.unwrap();
    assert_eq!(rep.rows_compacted, 2, "rows_compacted counts rows after dropping the legacy repeat");
    assert_eq!((stored_rows(&k), k.stats().await.total_rows), (2, 2));
    assert!(k.pin_manifest().live_runs.iter().all(|r| r.deduped));
}

// --- Commit-order tie-break across rewrites --------------------------------------------------

/// Two copies with equal `(arrival_time_ms, end_time_ms)`: the later WAL run wins, and deleting
/// an unrelated thread (which rewrites that later run) must not hand the win to the earlier run.
#[tokio::test]
async fn delete_rewrite_keeps_commit_order_winner() {
    let k = Kura::open_in_memory(wal_only()).await.unwrap();
    ingest(&k, vec![span(40, 1, "th", "ok", 500, "first commit")]).await;
    ingest(&k, vec![span(40, 1, "th", "error", 500, "second commit"), span(41, 1, "other", "ok", 500, "x")]).await;
    assert_eq!(visible(&k, 40).await[0].prompt.as_deref(), Some("second commit"));
    let first_id = k.pin_manifest().live_runs[0].id.clone();

    let del = DeleteRequest { thread_id: Some("other".into()), ..Default::default() };
    assert_eq!(k.delete_data(&del).await.unwrap().runs_rewritten, 1);
    assert_eq!(visible(&k, 40).await[0].prompt.as_deref(), Some("second commit"), "rewrite kept its rank");
    assert_eq!(k.stats().await.total_rows, 1);
    let sql = k.duckdb_view_sql("http", "http://h", "kura_spans").await.unwrap();
    let rewritten = k.pin_manifest().live_runs.iter().find(|r| r.id != first_id).unwrap().id.clone();
    assert!(sql.find(&first_id) < sql.find(&rewritten), "DuckDB lists the earlier commit first");

    k.compact_all().await.unwrap();
    assert_eq!(visible(&k, 40).await[0].prompt.as_deref(), Some("second commit"));
    assert_eq!(stored_rows(&k), 1);
}

// --- Trajectory candidates --------------------------------------------------------------------

/// A stale copy inside the window whose winner starts outside it must not produce a hit.
#[tokio::test]
async fn trajectory_window_ignores_superseded_copy() {
    let k = Kura::open_in_memory(wal_only()).await.unwrap();
    let mut winner = span(50, 1, "th", "ok", 200, "winner");
    (winner.start_time_ms, winner.end_time_ms) = (1, 2_000);
    let mut stale = span(50, 1, "th", "ok", 100, "stale");
    (stale.start_time_ms, stale.end_time_ms) = (1_000, 1_500);
    ingest(&k, vec![winner]).await;
    ingest(&k, vec![stale]).await;
    let q: TracePatternQuery =
        serde_json::from_value(json!({"window_start_ms": 1_000, "window_end_ms": 1_500, "limit": 10})).unwrap();
    let r = k.query_traces(&q).await.unwrap();
    assert_eq!((r.total_matched_traces, r.hits.len()), (0, 0), "{:?}", r.hits);
}

// --- Thread moves and non-positive timestamps --------------------------------------------------

/// A re-sent span that moved to another thread leaves no trace of itself in the old thread.
#[tokio::test]
async fn resent_span_that_moved_thread_is_only_in_the_new_thread() {
    let k = Kura::open_in_memory(wal_only()).await.unwrap();
    ingest(&k, vec![span(60, 1, "t-old", "ok", 100, "v1"), span(61, 1, "t-keep", "ok", 100, "k")]).await;
    ingest(&k, vec![span(60, 1, "t-new", "ok", 200, "v2")]).await;
    for pass in ["WAL", "compacted"] {
        assert!(k.query_thread(&ThreadId("t-old".into())).await.unwrap().is_empty(), "{pass}: get_thread");
        assert_eq!(k.query_thread(&ThreadId("t-new".into())).await.unwrap().len(), 1, "{pass}");
        let listed: Vec<String> = k.list_threads(10, None, None).await.unwrap().into_iter().map(|t| t.thread_id).collect();
        assert!(listed.contains(&"t-new".to_string()) && !listed.contains(&"t-old".to_string()), "{pass}: {listed:?}");
        let q = serde_json::from_value(json!({"limit": 10})).unwrap();
        let hits = k.query_threads(&q).await.unwrap().hits;
        assert!(hits.iter().all(|h| h.thread_id != "t-old"), "{pass}: query_threads");
        let agg = k.aggregate(&serde_json::from_value(json!({"grain": "threads", "group_by": ["agent"]})).unwrap()).await.unwrap();
        assert_eq!(agg.rows[0].count, 2, "{pass}: aggregate counts t-new and t-keep only");
        k.compact_all().await.unwrap();
    }
}

/// Zero and negative timestamps order copies like any others (later arrival wins).
#[tokio::test]
async fn zero_and_negative_timestamps_pick_the_later_arrival() {
    let k = Kura::open_in_memory(wal_only()).await.unwrap();
    let mut older = span(70, 1, "th", "error", -5, "older");
    (older.start_time_ms, older.end_time_ms) = (-2_000, 0);
    let mut newer = span(70, 1, "th", "ok", 0, "newer");
    (newer.start_time_ms, newer.end_time_ms) = (-2_000, -1_000);
    ingest(&k, vec![newer.clone()]).await;
    ingest(&k, vec![older.clone()]).await;
    for pass in ["WAL", "compacted"] {
        let v = visible(&k, 70).await;
        assert_eq!((v.len(), v[0].prompt.as_deref()), (1, Some("newer")), "{pass}");
        assert_eq!(k.stats().await.total_rows, 1, "{pass}");
        k.compact_all().await.unwrap();
    }
    // Equal arrival 0: the later end_time_ms (0 > -1000) wins.
    // (A different prompt, so the batch fingerprint retry guard does not drop the batch.)
    ingest(&k, vec![Span { arrival_time_ms: 0, prompt: Some("ended later".into()), ..older }]).await;
    assert_eq!(visible(&k, 70).await[0].prompt.as_deref(), Some("ended later"));
}
