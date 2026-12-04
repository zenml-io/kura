//! Engine tests added while triaging `cargo mutants` survivors (issue #21): input limits of
//! `Kura::add_annotations`, the ingest path's background-compaction trigger, and the compaction,
//! retention, delete and GC functions in `engine.rs`.

use std::time::{Duration, Instant};

use crate::engine::{Config, Kura};
use crate::gdpr_delete_tests::span;
use crate::model::{AnnotationInput, KuraError, SpanBatch};
use crate::run::RunKind;

pub(crate) fn quiet_config() -> Config {
    let mut cfg = Config::default();
    cfg.s3.prefix = "mut".into();
    cfg.cache_max_bytes = 8 * 1024 * 1024;
    cfg.auto_compact_wal_runs = 0;
    cfg
}

const TRACE_HEX: &str = "0000000000000000000000000000002a";

fn ann(key: &str) -> AnnotationInput {
    AnnotationInput {
        trace_id: Some(TRACE_HEX.into()),
        key: key.into(),
        source: "evaluator".into(),
        ..Default::default()
    }
}

fn is_invalid<T: std::fmt::Debug>(res: &Result<T, KuraError>) -> bool {
    matches!(res, Err(KuraError::InvalidInput(_)))
}

/// Every annotation size limit accepts exactly its maximum and refuses one byte (or item) more.
#[tokio::test]
async fn annotation_limits_accept_the_maximum_and_refuse_one_more() {
    let kura = Kura::open_in_memory(quiet_config()).await.unwrap();
    let s = |n: usize| "x".repeat(n);
    type Edit = fn(&mut AnnotationInput, String);
    let cases: [(&str, usize, Edit); 6] = [
        ("idempotency_key", 128, |a, v| a.idempotency_key = Some(v)),
        ("thread_id", 256, |a, v| a.thread_id = Some(v)),
        ("key", 128, |a, v| a.key = v),
        ("label", 128, |a, v| a.label = Some(v)),
        ("comment", 4_096, |a, v| a.comment = Some(v)),
        ("source", 128, |a, v| a.source = v),
    ];
    for (field, max, edit) in cases {
        let mut ok = ann("k");
        edit(&mut ok, s(max));
        let res = kura.add_annotations(vec![ok]).await;
        assert!(matches!(&res, Ok(r) if r.annotations_added == 1), "{field} of {max} bytes refused: {res:?}");
        let mut over = ann("k");
        edit(&mut over, s(max + 1));
        assert!(is_invalid(&kura.add_annotations(vec![over]).await), "{field} of {} bytes accepted", max + 1);
    }
    assert!(is_invalid(&kura.add_annotations(vec![ann("")]).await), "empty key accepted");
    assert!(is_invalid(&kura.add_annotations(vec![ann("   ")]).await), "blank key accepted");

    let batch = |n: usize| (0..n).map(|i| ann(&format!("k{i}"))).collect::<Vec<_>>();
    assert_eq!(kura.add_annotations(batch(1_000)).await.unwrap().annotations_added, 1_000);
    assert!(is_invalid(&kura.add_annotations(batch(1_001)).await), "1001-item batch accepted");
}

/// Blank `trace_id` / `span_id` strings mean "not given", not "invalid id".
#[tokio::test]
async fn blank_trace_and_span_ids_are_treated_as_absent() {
    let kura = Kura::open_in_memory(quiet_config()).await.unwrap();
    let thread_only = AnnotationInput { trace_id: Some("   ".into()), thread_id: Some("th".into()), ..ann("k") };
    assert_eq!(kura.add_annotations(vec![thread_only]).await.unwrap().annotations_added, 1);
    let trace_level = AnnotationInput { span_id: Some("  ".into()), ..ann("k2") };
    assert_eq!(kura.add_annotations(vec![trace_level]).await.unwrap().annotations_added, 1);
    let listed = kura.list_annotations(None, Some("th"), None).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].trace_id, None);
    let listed = kura.list_annotations(Some(TRACE_HEX), None, Some("k2")).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].span_id, None);
}

async fn ingest_one(kura: &Kura, trace: u128) {
    let batch = SpanBatch { batch_id: Some(format!("b{trace}")), spans: vec![span(trace, trace)] };
    kura.ingest(batch).await.unwrap();
}

/// The background compaction task wakes on a notification or, failing that, on its own 5-second
/// timer, which starts when the engine opens. Polls `done` until `opened + 5 s`: true means the
/// work happened before that timer could have fired, so a notification must have woken the task.
async fn before_the_5s_timer(kura: &Kura, opened: Instant, done: impl Fn(&Kura) -> bool) -> bool {
    while opened.elapsed() < Duration::from_secs(5) {
        if done(kura) {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    false
}

fn no_wal(kura: &Kura) -> bool {
    !kura.pin_manifest().live_runs.iter().any(|r| r.kind == RunKind::Wal)
}

/// Ingest wakes background compaction as soon as either WAL threshold (run count or row count)
/// is reached, instead of leaving it to the 5-second timer.
#[tokio::test]
async fn ingest_wakes_background_compaction_at_either_wal_threshold() {
    for (runs, rows) in [(2, 1_000_000), (1_000, 2)] {
        let mut cfg = quiet_config();
        cfg.auto_compact_wal_runs = runs;
        cfg.auto_compact_wal_rows = rows;
        let opened = Instant::now();
        let kura = Kura::open_in_memory(cfg).await.unwrap();
        ingest_one(&kura, 1).await;
        ingest_one(&kura, 2).await;
        assert!(
            before_the_5s_timer(&kura, opened, no_wal).await,
            "threshold (runs {runs}, rows {rows}) reached but compaction was not woken"
        );
        kura.shutdown().await;
    }
}

/// The 8th live annotation batch wakes annotation compaction at once. The first 7 are added
/// before the background task exists (auto-compaction off, then a restart with it on), so no
/// wake-up left over from them can stand in for the one the 8th must send.
#[tokio::test]
async fn eighth_annotation_batch_wakes_annotation_compaction() {
    let store: std::sync::Arc<dyn object_store::ObjectStore> = std::sync::Arc::new(object_store::memory::InMemory::new());
    let open = |cfg: Config| Kura::open_with_store_and_clock(cfg, store.clone(), std::sync::Arc::new(crate::catalog::SystemClock));
    let kura = open(quiet_config()).await.unwrap();
    for i in 0..7 {
        kura.add_annotations(vec![ann(&format!("k{i}"))]).await.unwrap();
    }
    kura.shutdown().await;
    drop(kura);

    let mut cfg = quiet_config();
    cfg.auto_compact_wal_runs = 1_000;
    let opened = Instant::now();
    let kura = open(cfg).await.unwrap();
    assert_eq!(kura.pin_manifest().annotation_runs.len(), 7);
    kura.add_annotations(vec![ann("k7")]).await.unwrap();
    let merged = |k: &Kura| k.pin_manifest().annotation_runs.len() == 1;
    assert!(before_the_5s_timer(&kura, opened, merged).await, "8 batches but annotation compaction never woke");
    kura.shutdown().await;
}

/// With auto-compaction off there is no background compaction task at all: nothing is compacted
/// even when 8 annotation batches ask for it. (The 1 s wait only gives a wrongly started task time
/// to act; correct code can never fail it.)
#[tokio::test]
async fn auto_compaction_off_runs_no_background_compaction() {
    let kura = Kura::open_in_memory(quiet_config()).await.unwrap();
    ingest_one(&kura, 1).await;
    ingest_one(&kura, 2).await;
    for i in 0..8 {
        kura.add_annotations(vec![ann(&format!("k{i}"))]).await.unwrap();
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    let m = kura.pin_manifest();
    assert_eq!((m.live_runs.len(), m.annotation_runs.len()), (2, 8), "something compacted in the background");
    assert!(m.live_runs.iter().all(|r| r.kind == RunKind::Wal));
    kura.shutdown().await;
}

/// GDPR delete request validation: a blank `trace_id` means "not given"; an `attr_path` with an
/// empty `attr_value` is refused rather than deleting every span whose attribute is empty.
#[tokio::test]
async fn delete_request_blank_trace_id_is_absent_and_empty_attr_value_is_refused() {
    use crate::model::DeleteRequest;
    let kura = Kura::open_in_memory(quiet_config()).await.unwrap();
    ingest_one(&kura, 7).await;
    let by_thread = DeleteRequest { trace_id: Some("  ".into()), thread_id: Some("gdpr-thread-7".into()), ..Default::default() };
    assert_eq!(kura.delete_data(&by_thread).await.unwrap().spans_deleted, 1);

    ingest_one(&kura, 8).await;
    let empty_value = DeleteRequest { attr_path: Some("user".into()), attr_value: Some(String::new()), ..Default::default() };
    assert!(is_invalid(&kura.delete_data(&empty_value).await));
    assert_eq!(kura.pin_manifest().live_runs.iter().map(|r| r.row_count).sum::<u32>(), 1);
}

fn hex_trace(t: u128) -> String {
    format!("{t:032x}")
}

fn trace_ann(t: u128, key: &str) -> AnnotationInput {
    AnnotationInput { trace_id: Some(hex_trace(t)), key: key.into(), source: "evaluator".into(), ..Default::default() }
}

fn thread_ann(th: &str, key: &str) -> AnnotationInput {
    AnnotationInput { thread_id: Some(th.into()), key: key.into(), source: "evaluator".into(), ..Default::default() }
}

fn span_ann(t: u128, s: u128, key: &str) -> AnnotationInput {
    AnnotationInput { span_id: Some(format!("{s:016x}")), ..trace_ann(t, key) }
}

/// One span of `trace` in `thread` with attribute `pii` set to `tag`.
fn tagged_span(trace: u128, span_num: u128, thread: &str, tag: &str) -> crate::model::Span {
    let mut s = span(trace, span_num);
    s.thread_id = crate::model::ThreadId(thread.into());
    s.attributes_json = format!(r#"{{"pii":"{tag}"}}"#);
    s
}

async fn ingest_spans(kura: &Kura, id: &str, spans: Vec<crate::model::Span>) {
    kura.ingest(SpanBatch { batch_id: Some(id.into()), spans }).await.unwrap();
}

fn by_attr(tag: &str) -> crate::model::DeleteRequest {
    crate::model::DeleteRequest { attr_path: Some("pii".into()), attr_value: Some(tag.into()), ..Default::default() }
}

async fn ann_keys(kura: &Kura) -> Vec<String> {
    let mut keys: Vec<String> = kura.list_annotations(None, None, None).await.unwrap().into_iter().map(|a| a.key).collect();
    keys.sort();
    keys
}

/// The delete report counts a run whose every span matched as dropped, and a run that keeps some
/// spans as rewritten.
#[tokio::test]
async fn delete_report_counts_dropped_and_rewritten_runs() {
    let kura = Kura::open_in_memory(quiet_config()).await.unwrap();
    ingest_spans(&kura, "a", vec![tagged_span(1, 1, "t1", "x")]).await;
    ingest_spans(&kura, "b", vec![tagged_span(2, 2, "t2", "x"), tagged_span(3, 3, "t3", "keep")]).await;
    let rep = kura.delete_data(&by_attr("x")).await.unwrap();
    assert_eq!((rep.spans_deleted, rep.runs_dropped, rep.runs_rewritten), (2, 1, 1));
}

/// A trace or thread that keeps spans in another (untouched) run is not "completely deleted", so
/// its trace- and thread-level annotations survive; once its last span goes, they go too.
#[tokio::test]
async fn trace_and_thread_annotations_go_only_with_their_last_span() {
    let kura = Kura::open_in_memory(quiet_config()).await.unwrap();
    ingest_spans(&kura, "a", vec![tagged_span(5, 1, "th", "first")]).await;
    ingest_spans(&kura, "b", vec![tagged_span(5, 2, "th", "second")]).await;
    kura.add_annotations(vec![trace_ann(5, "on-trace")]).await.unwrap();
    kura.add_annotations(vec![thread_ann("th", "on-thread")]).await.unwrap();

    let rep = kura.delete_data(&by_attr("first")).await.unwrap();
    assert_eq!((rep.spans_deleted, rep.annotations_deleted), (1, 0));
    assert_eq!(ann_keys(&kura).await, vec!["on-thread", "on-trace"]);

    let rep = kura.delete_data(&by_attr("second")).await.unwrap();
    assert_eq!((rep.spans_deleted, rep.annotations_deleted), (1, 2));
    assert!(ann_keys(&kura).await.is_empty());
}

/// Deleting one span removes the annotations on that span only, even when its trace and thread
/// both survive.
#[tokio::test]
async fn deleting_one_span_removes_only_its_span_annotations() {
    let kura = Kura::open_in_memory(quiet_config()).await.unwrap();
    ingest_spans(&kura, "a", vec![tagged_span(6, 1, "th6", "gone"), tagged_span(6, 2, "th6", "kept")]).await;
    kura.add_annotations(vec![span_ann(6, 1, "on-gone-span")]).await.unwrap();
    kura.add_annotations(vec![span_ann(6, 2, "on-kept-span")]).await.unwrap();
    kura.add_annotations(vec![trace_ann(6, "on-trace")]).await.unwrap();
    let rep = kura.delete_data(&by_attr("gone")).await.unwrap();
    assert_eq!((rep.spans_deleted, rep.annotations_deleted), (1, 1));
    assert_eq!(ann_keys(&kura).await, vec!["on-kept-span", "on-trace"]);
}

/// Annotations on a trace or thread with no spans at all are erased by a delete that names only
/// that trace or thread, and kept when the request also has another selector (AND semantics:
/// nothing matched it).
#[tokio::test]
async fn orphan_annotations_are_erased_only_by_a_single_selector_delete() {
    use crate::model::DeleteRequest;
    let kura = Kura::open_in_memory(quiet_config()).await.unwrap();
    kura.add_annotations(vec![trace_ann(9, "orphan-trace")]).await.unwrap();
    kura.add_annotations(vec![thread_ann("orph", "orphan-thread")]).await.unwrap();

    let narrowed = [
        DeleteRequest { trace_id: Some(hex_trace(9)), thread_id: Some("other".into()), ..Default::default() },
        DeleteRequest { trace_id: Some(hex_trace(9)), ..by_attr("nope") },
        DeleteRequest { thread_id: Some("orph".into()), ..by_attr("nope") },
    ];
    for req in &narrowed {
        assert_eq!(kura.delete_data(req).await.unwrap().annotations_deleted, 0, "{req:?}");
    }
    assert_eq!(ann_keys(&kura).await, vec!["orphan-thread", "orphan-trace"]);

    let by_thread = DeleteRequest { thread_id: Some("orph".into()), ..Default::default() };
    assert_eq!(kura.delete_data(&by_thread).await.unwrap().annotations_deleted, 1);
    let by_trace = DeleteRequest { trace_id: Some(hex_trace(9)), ..Default::default() };
    assert_eq!(kura.delete_data(&by_trace).await.unwrap().annotations_deleted, 1);
    assert!(ann_keys(&kura).await.is_empty());
}

/// A delete that erases spans but none of their annotations leaves the annotation batches alone
/// (no needless rewrite of every `.kannot` object).
#[tokio::test]
async fn delete_that_erases_no_annotation_does_not_rewrite_annotation_batches() {
    let kura = Kura::open_in_memory(quiet_config()).await.unwrap();
    ingest_spans(&kura, "a", vec![tagged_span(1, 1, "t1", "x"), tagged_span(2, 2, "t2", "keep")]).await;
    kura.add_annotations(vec![trace_ann(2, "on-kept-trace")]).await.unwrap();
    let before: Vec<String> = kura.pin_manifest().annotation_runs.iter().map(|a| a.id.clone()).collect();
    let rep = kura.delete_data(&by_attr("x")).await.unwrap();
    assert_eq!((rep.spans_deleted, rep.annotations_deleted), (1, 0));
    let after: Vec<String> = kura.pin_manifest().annotation_runs.iter().map(|a| a.id.clone()).collect();
    assert_eq!(after, before);
}

async fn open_on(store: &std::sync::Arc<crate::mutants_hook_store::HookStore>) -> Kura {
    Kura::open_with_store_and_clock(quiet_config(), store.clone(), std::sync::Arc::new(crate::catalog::SystemClock))
        .await
        .unwrap()
}

async fn run_object_count(store: &crate::mutants_hook_store::HookStore) -> usize {
    use futures::TryStreamExt;
    use object_store::ObjectStore;
    let prefix = object_store::path::Path::from("mut/runs");
    store.inner.list(Some(&prefix)).try_collect::<Vec<_>>().await.unwrap().len()
}

/// `CURRENT` moves (same owner) between the delete's scan and its CAS: the delete rescans and
/// commits instead of failing.
#[tokio::test]
async fn delete_rescans_when_current_moves_during_its_scan() {
    use crate::mutants_hook_store::HookStore;
    let store = std::sync::Arc::new(HookStore::new("mut"));
    let kura = open_on(&store).await;
    ingest_spans(&kura, "a", vec![tagged_span(1, 1, "t", "x"), tagged_span(2, 2, "t", "keep")]).await;
    store.bump_current_before_put_to("/runs/");
    let rep = kura.delete_data(&by_attr("x")).await.unwrap_or_else(|e| panic!("delete did not rescan: {e}"));
    assert_eq!((rep.spans_deleted, rep.runs_rewritten), (1, 1));
}

/// A writer fenced out by a takeover fails the delete at once and deletes nothing, not even the
/// replacement object it just uploaded (the new owner's orphan GC removes that).
#[tokio::test]
async fn fenced_writer_delete_fails_without_deleting_its_uploads() {
    use crate::mutants_hook_store::HookStore;
    let store = std::sync::Arc::new(HookStore::new("mut"));
    let kura = open_on(&store).await;
    ingest_spans(&kura, "a", vec![tagged_span(1, 1, "t", "x"), tagged_span(2, 2, "t", "keep")]).await;
    assert_eq!(run_object_count(&store).await, 1);
    let shared: std::sync::Arc<dyn object_store::ObjectStore> = store.clone();
    let io = std::sync::Arc::new(
        crate::store::RunIo::with_shared_store(shared, "mut", 1 << 20, None, 0, Default::default()).unwrap(),
    );
    let _takeover = crate::catalog::Catalog::open(io, Duration::from_secs(30)).await.unwrap();
    assert!(kura.delete_data(&by_attr("x")).await.is_err());
    assert_eq!(run_object_count(&store).await, 2, "fenced writer deleted an object");
}

fn ram_hits(metrics: &str) -> u64 {
    let line = metrics.lines().find(|l| l.starts_with("kura_cache_hits_total{tier=\"ram\"} ")).unwrap();
    line.rsplit(' ').next().unwrap().parse().unwrap()
}

/// HTTP Range reads of run objects: a range ending exactly at the object end is fine (even empty),
/// one past it is refused, and a small range is cached so the repeat read is a RAM hit.
#[tokio::test]
async fn run_range_reads_check_bounds_and_cache_small_ranges() {
    let kura = Kura::open_in_memory(quiet_config()).await.unwrap();
    ingest_one(&kura, 1).await;
    let id = kura.pin_manifest().live_runs[0].id.clone();
    let total = kura.run_object_size(&id).unwrap();
    let (empty, size) = kura.read_run_range(&id, total, 0).await.unwrap().unwrap();
    assert_eq!((empty.len(), size), (0, total));
    assert_eq!(kura.read_run_range(&id, total - 4, 4).await.unwrap().unwrap().0.len(), 4);
    assert!(is_invalid(&kura.read_run_range(&id, total - 2, 5).await), "range past the end accepted");
    assert!(is_invalid(&kura.read_run_range(&id, total + 1, 0).await), "start past the end accepted");
    assert!(kura.read_run_range("no-such-run", 0, 1).await.unwrap().is_none());

    let first = kura.read_run_range(&id, 1, 7).await.unwrap().unwrap().0;
    let hits = ram_hits(&kura.render_metrics().await);
    let again = kura.read_run_range(&id, 1, 7).await.unwrap().unwrap().0;
    assert_eq!(first, again);
    assert_eq!(ram_hits(&kura.render_metrics().await), hits + 1, "small range read was not cached");
}

/// A retried batch (same `batch_id`, same spans) is answered from its stored receipt before any
/// work: no second WAL object is uploaded (and so none has to be deleted again).
#[tokio::test]
async fn retried_batch_is_answered_from_its_receipt_without_uploading() {
    use crate::mutants_hook_store::HookStore;
    let store = std::sync::Arc::new(HookStore::new("mut"));
    let kura = open_on(&store).await;
    let batch = SpanBatch { batch_id: Some("retry".into()), spans: vec![span(1, 1)] };
    let first = kura.ingest(batch.clone()).await.unwrap();
    let puts = store.put_count();
    let again = kura.ingest(batch).await.unwrap();
    assert_eq!((again.run_id, again.generation), (first.run_id, first.generation));
    assert_eq!(store.put_count(), puts, "a receipt hit still uploaded a WAL object");
}

/// A delete that matches no span erases nothing, so it never reads the annotation batches: an
/// unreadable `.kannot` object (here every annotation GET fails, after a restart emptied the
/// caches) cannot fail a delete that has nothing to do with annotations.
#[tokio::test]
async fn zero_match_delete_never_reads_annotation_batches() {
    use crate::mutants_hook_store::HookStore;
    let store = std::sync::Arc::new(HookStore::new("mut"));
    let kura = open_on(&store).await;
    ingest_spans(&kura, "a", vec![tagged_span(1, 1, "t1", "keep")]).await;
    kura.add_annotations(vec![trace_ann(1, "on-trace")]).await.unwrap();
    kura.shutdown().await;
    drop(kura);

    let kura = open_on(&store).await;
    store.fail_reads_containing("/annotations/");
    let rep = kura.delete_data(&by_attr("nobody")).await.unwrap_or_else(|e| panic!("zero-match delete read annotations: {e}"));
    assert_eq!((rep.spans_deleted, rep.annotations_deleted), (0, 0));
    assert_eq!(kura.pin_manifest().annotation_runs.len(), 1);
}

/// A delete by trace id prunes runs with their Bloom frames, not just their trace-id bounds: a run
/// whose bounds admit the trace but whose frame rules it out is read for its frame only, never for
/// its spans or routes (caches empty after a restart, so every read reaches the store).
#[tokio::test]
async fn trace_delete_reads_only_the_frame_of_a_run_its_bloom_rules_out() {
    use crate::mutants_hook_store::HookStore;
    let store = std::sync::Arc::new(HookStore::new("mut"));
    let kura = open_on(&store).await;
    ingest_spans(&kura, "around", vec![tagged_span(1, 1, "t1", "a"), tagged_span(3, 3, "t3", "a")]).await;
    let around = kura.pin_manifest().live_runs[0].object_key.clone();
    ingest_spans(&kura, "target", vec![tagged_span(2, 2, "t2", "a")]).await;
    kura.shutdown().await;
    drop(kura);

    let kura = open_on(&store).await;
    let before = store.reads_of(&around);
    let req = crate::model::DeleteRequest { trace_id: Some(hex_trace(2)), ..Default::default() };
    assert_eq!(kura.delete_data(&req).await.unwrap().spans_deleted, 1);
    assert_eq!(store.reads_of(&around) - before, 1, "a run the Bloom frame rules out was read beyond its frame");
}

/// Attribute deletes compare numbers and booleans by their JSON text, and a dotted path walks
/// into arrays by index (`json_attr_matches` / `resolve_nested_json`, the matchers behind
/// `Kura::delete_data`). A value that differs, or an index pointing elsewhere, deletes nothing.
#[tokio::test]
async fn attribute_delete_matches_numbers_booleans_and_array_indexes() {
    let kura = Kura::open_in_memory(quiet_config()).await.unwrap();
    let attrs = [
        r#"{"n": 42}"#,
        r#"{"flag": true}"#,
        r#"{"flag": false}"#,
        r#"{"list": [{"id": "x"}, {"id": "y"}]}"#,
    ];
    let spans = attrs
        .iter()
        .zip(1u128..)
        .map(|(a, n)| crate::model::Span { attributes_json: (*a).into(), ..span(n, n) })
        .collect();
    ingest_spans(&kura, "attrs", spans).await;
    let by = |path: &str, value: &str| crate::model::DeleteRequest {
        attr_path: Some(path.into()),
        attr_value: Some(value.into()),
        ..Default::default()
    };
    let cases = [
        ("n", "43", 0),
        ("n", "42", 1),
        ("flag", "yes", 0),
        ("flag", "false", 1),
        ("flag", "true", 1),
        ("list.0.id", "y", 0),
        ("list.2.id", "y", 0),
        ("list.1.id", "y", 1),
    ];
    for (path, value, want) in cases {
        let got = kura.delete_data(&by(path, value)).await.unwrap().spans_deleted;
        assert_eq!(got, want, "delete {path} = {value}");
    }
    assert!(kura.pin_manifest().live_runs.is_empty());
}
