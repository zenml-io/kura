//! GDPR hardening (follow-up to #17 and the Kitaru write-back):
//! 1. `RunIo` refuses a revoked run in every RAM and NVMe cache path (`get_range_cached`,
//!    `get_range_if_cached`, `get_decoded_cached`, `get_decoded_shared`, `admit_range`): a read
//!    that is in flight when a GDPR delete revokes its run is neither served nor cached, and
//!    bytes cached before the revocation are evicted and never served again.
//! 2. `POST /v1/annotations?skip_missing=true` (`Kura::add_annotations_skip_missing`) drops items
//!    whose target has no live span, writes nothing for an all-missing batch, and is serialised
//!    with `delete_data` by `compact_lock`, so no annotation of an erased subject survives.

use std::fmt;
use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use futures::TryStreamExt as _;
use object_store::memory::InMemory;
use object_store::path::Path as ObjPath;
use object_store::{
    GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions,
    PutPayload, PutResult, Result as OsResult,
};
use serde_json::{json, Value};
use tokio::sync::Notify;

use crate::catalog::SystemClock;
use crate::engine::{Config, Kura};
use crate::gdpr_delete_tests::span;
use crate::metrics::Metrics;
use crate::model::{AnnotationInput, DeleteRequest, KuraError, Span, SpanBatch, SpanId, TraceId};
use crate::store::{run_id_from_key, RunIo};

/// `InMemory` that, once armed, stops the next range GET of a path containing a given text until
/// the test releases it, and counts every range GET.
#[derive(Default)]
struct GateStore {
    inner: InMemory,
    armed: Mutex<Option<String>>,
    reached: Notify,
    release: Notify,
    range_gets: AtomicUsize,
}

impl GateStore {
    fn pause_next_range_of(&self, needle: &str) {
        *self.armed.lock().unwrap() = Some(needle.to_string());
    }
    fn range_gets(&self) -> usize {
        self.range_gets.load(Ordering::SeqCst)
    }
}

impl fmt::Debug for GateStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "GateStore")
    }
}

impl fmt::Display for GateStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "GateStore")
    }
}

#[async_trait]
impl ObjectStore for GateStore {
    async fn put_opts(&self, location: &ObjPath, payload: PutPayload, opts: PutOptions) -> OsResult<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }
    async fn put_multipart_opts(&self, location: &ObjPath, opts: PutMultipartOptions) -> OsResult<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }
    async fn get_opts(&self, location: &ObjPath, options: GetOptions) -> OsResult<GetResult> {
        self.inner.get_opts(location, options).await
    }
    async fn get_range(&self, location: &ObjPath, range: Range<u64>) -> OsResult<Bytes> {
        self.range_gets.fetch_add(1, Ordering::SeqCst);
        let fire = {
            let mut armed = self.armed.lock().unwrap();
            let hit = armed.as_deref().is_some_and(|n| location.as_ref().contains(n));
            if hit { armed.take() } else { None }
        };
        let bytes = self.inner.get_range(location, range).await;
        if fire.is_some() {
            self.reached.notify_one();
            self.release.notified().await;
        }
        bytes
    }
    async fn delete(&self, location: &ObjPath) -> OsResult<()> {
        self.inner.delete(location).await
    }
    fn list(&self, prefix: Option<&ObjPath>) -> BoxStream<'static, OsResult<ObjectMeta>> {
        self.inner.list(prefix)
    }
    async fn list_with_delimiter(&self, prefix: Option<&ObjPath>) -> OsResult<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }
    async fn copy(&self, from: &ObjPath, to: &ObjPath) -> OsResult<()> {
        self.inner.copy(from, to).await
    }
    async fn copy_if_not_exists(&self, from: &ObjPath, to: &ObjPath) -> OsResult<()> {
        self.inner.copy_if_not_exists(from, to).await
    }
}

/// A `RunIo` with RAM and NVMe caches over a `GateStore` holding run objects `R1`..`R3` (and an
/// annotation object named `R1`), 4 KiB each.
async fn gated_io(disk: &std::path::Path) -> (Arc<GateStore>, Arc<RunIo>) {
    let store = Arc::new(GateStore::default());
    let io = Arc::new(RunIo::with_shared_store(store.clone(), "kura", 8 << 20, Some(disk.to_path_buf()), 64 << 20, Arc::new(Metrics::default())).unwrap());
    for key in ["kura/runs/R1.krun", "kura/runs/R2.krun", "kura/runs/R3.krun", "kura/annotations/R1.kannot"] {
        store.put(&ObjPath::from(key), PutPayload::from(vec![7u8; 4096])).await.unwrap();
    }
    (store, io)
}

fn nvme_entries(io: &RunIo) -> u64 {
    io.disk_cache_stats().1
}

fn is_revoked_err<T>(res: &crate::model::Result<T>) -> bool {
    matches!(res, Err(KuraError::StorageUnavailable(m)) if m.contains("revoked"))
}

#[test]
fn run_id_from_key_takes_only_run_objects() {
    assert_eq!(run_id_from_key("kura/runs/01ABC.krun"), Some("01ABC"));
    assert_eq!(run_id_from_key("runs/01ABC.krun"), Some("01ABC"));
    assert_eq!(run_id_from_key("a/b/runs/X.krun"), Some("X"));
    for other in ["kura/annotations/01ABC.kannot", "kura/runs/.krun", "kura/runs/sub/X.krun", "X.krun", "kura/xruns/X.krun", "kura/runs/X.parquet", "kura/CURRENT"] {
        assert_eq!(run_id_from_key(other), None, "{other}");
    }
}

#[tokio::test]
async fn range_read_in_flight_when_its_run_is_revoked_is_neither_served_nor_cached() {
    let disk = tempfile::tempdir().unwrap();
    let (store, io) = gated_io(disk.path()).await;
    // Control: an unrevoked run is cached in RAM and NVMe by the same kind of read.
    io.get_range_cached("kura/runs/R2.krun", 0, 1024).await.unwrap();
    assert!(io.ram_has_key("kura/runs/R2.krun") && nvme_entries(&io) == 1);

    store.pause_next_range_of("runs/R1.krun");
    let reader = { let io = io.clone(); tokio::spawn(async move { io.get_range_cached("kura/runs/R1.krun", 0, 1024).await }) };
    store.reached.notified().await;
    io.set_revoked_runs(&["R1".to_string()]);
    store.release.notify_one();
    assert!(is_revoked_err(&reader.await.unwrap()), "a read that lands after the revocation is not served");
    assert!(!io.ram_has_key("kura/runs/R1.krun") && nvme_entries(&io) == 1, "nor cached in RAM or NVMe");

    // Later reads are refused without touching the store.
    let before = store.range_gets();
    assert!(is_revoked_err(&io.get_range_cached("kura/runs/R1.krun", 0, 1024).await));
    assert!(io.get_range_if_cached("kura/runs/R1.krun", 0, 1024).await.is_none());
    assert_eq!(store.range_gets(), before);
    // Only run objects are matched by id: an annotation object named like the run still reads.
    assert_eq!(io.get_range_cached("kura/annotations/R1.kannot", 0, 16).await.unwrap().len(), 16);
}

#[tokio::test]
async fn bytes_cached_before_a_revocation_are_evicted_and_never_served() {
    let disk = tempfile::tempdir().unwrap();
    let (store, io) = gated_io(disk.path()).await;
    io.get_range_cached("kura/runs/R1.krun", 0, 512).await.unwrap();
    io.get_range_cached("kura/runs/R2.krun", 0, 512).await.unwrap();
    assert!(io.get_range_if_cached("kura/runs/R1.krun", 0, 512).await.is_some());
    assert_eq!(nvme_entries(&io), 2);
    io.set_revoked_runs(&["R1".to_string()]);
    let before = store.range_gets();
    assert!(io.get_range_if_cached("kura/runs/R1.krun", 0, 512).await.is_none(), "RAM hit refused");
    assert!(!io.ram_has_key("kura/runs/R1.krun") && nvme_entries(&io) == 1, "and evicted from RAM and NVMe");
    assert!(is_revoked_err(&io.get_range_cached("kura/runs/R1.krun", 0, 512).await));
    assert_eq!(io.get_range_cached("kura/runs/R2.krun", 0, 512).await.unwrap().len(), 512, "other runs unaffected");
    assert_eq!(store.range_gets(), before, "R2 was a cache hit and R1 was never read");

    // An NVMe-only entry (a restarted node: fresh RAM, same disk cache) is refused too.
    let io2 = RunIo::with_shared_store(store.clone(), "kura", 8 << 20, Some(disk.path().to_path_buf()), 64 << 20, Arc::new(Metrics::default())).unwrap();
    assert!(io2.get_range_if_cached("kura/runs/R2.krun", 0, 512).await.is_some(), "the NVMe entry survived the restart");
    io2.get_range_cached("kura/runs/R3.krun", 0, 512).await.unwrap();
    let io3 = RunIo::with_shared_store(store.clone(), "kura", 8 << 20, Some(disk.path().to_path_buf()), 64 << 20, Arc::new(Metrics::default())).unwrap();
    io3.set_revoked_runs(&["R2".to_string(), "R3".to_string()]);
    assert!(is_revoked_err(&io3.get_range_cached("kura/runs/R2.krun", 0, 512).await));
    assert!(io3.get_range_if_cached("kura/runs/R3.krun", 0, 512).await.is_none());
    assert_eq!(nvme_entries(&io3), 0);
    assert_eq!(store.range_gets(), before + 1, "only io2's R3 read reached the store");
}

#[tokio::test]
async fn decoded_and_admitted_values_of_a_revoked_run_are_refused() {
    let disk = tempfile::tempdir().unwrap();
    let (store, io) = gated_io(disk.path()).await;
    let decode = |raw: &[u8]| Ok((raw.len(), 64));
    assert_eq!(*io.get_decoded_cached("kura/runs/R1.krun", 0, 100, decode).await.unwrap(), 100);
    io.admit_range("kura/runs/R2.krun", 0, Bytes::from_static(b"fresh"));
    assert!(io.get_range_if_cached("kura/runs/R2.krun", 0, 5).await.is_some(), "an unrevoked run is admitted");
    io.set_revoked_runs(&["R1".to_string(), "R3".to_string()]);
    assert!(is_revoked_err(&io.get_decoded_cached("kura/runs/R1.krun", 0, 100, decode).await), "a cached decode is refused");
    assert!(!io.ram_has_key("kura/runs/R1.krun"));
    io.admit_range("kura/runs/R3.krun", 0, Bytes::from_static(b"late"));
    assert!(!io.ram_has_key("kura/runs/R3.krun"), "a revoked run is never admitted");

    // A decode whose read lands after the revocation is neither served nor cached.
    store.pause_next_range_of("runs/R2.krun");
    let reader = { let io = io.clone(); tokio::spawn(async move { io.get_decoded_cached("kura/runs/R2.krun", 10, 50, decode).await }) };
    store.reached.notified().await;
    io.set_revoked_runs(&["R2".to_string()]);
    store.release.notify_one();
    assert!(is_revoked_err(&reader.await.unwrap()));
    assert!(!io.ram_has_key("kura/runs/R2.krun"));

    // The single-flight variant answers `None` for a run revoked mid-read, and still reports a
    // real storage error as an error.
    io.set_revoked_runs(&[]);
    store.pause_next_range_of("runs/R3.krun");
    let reader = {
        let io = io.clone();
        tokio::spawn(async move { io.get_decoded_shared("kura/runs/R3.krun", 0, 50, || !io.is_run_revoked("R3"), decode).await.map(|v| v.is_some()) })
    };
    store.reached.notified().await;
    io.set_revoked_runs(&["R3".to_string()]);
    store.release.notify_one();
    assert!(!reader.await.unwrap().unwrap(), "revoked during the read: no value");
    assert!(!io.ram_has_key("kura/runs/R3.krun"));
    let missing = io.get_decoded_shared("kura/runs/GONE.krun", 0, 50, || true, decode).await;
    assert!(matches!(missing, Err(KuraError::StorageUnavailable(_))), "{:?}", missing.map(|v| v.is_some()));
}

fn kura_cfg(disk: Option<&std::path::Path>) -> Config {
    let mut cfg = Config::default();
    cfg.s3.prefix = "gdprh".into();
    cfg.cache_max_bytes = 8 << 20;
    cfg.disk_cache_dir = disk.map(|d| d.to_path_buf());
    cfg.disk_cache_max_bytes = 64 << 20;
    cfg.auto_compact_wal_runs = 0;
    cfg.auto_compact_wal_rows = 0;
    cfg
}

async fn open(store: Arc<dyn ObjectStore>, disk: Option<&std::path::Path>) -> Arc<Kura> {
    Arc::new(Kura::open_with_store_and_clock(kura_cfg(disk), store, Arc::new(SystemClock)).await.unwrap())
}

async fn ingest(k: &Kura, spans: Vec<Span>) {
    k.ingest(SpanBatch { batch_id: None, spans }).await.unwrap();
}

#[tokio::test]
async fn query_on_a_pinned_snapshot_racing_a_gdpr_delete_never_caches_the_revoked_run() {
    let disk = tempfile::tempdir().unwrap();
    let store = Arc::new(GateStore::default());
    let first = open(store.clone(), None).await;
    ingest(&first, vec![span(500, 1), span(500, 2), span(501, 3)]).await; // subject run
    ingest(&first, vec![span(900, 4)]).await;
    first.shutdown().await;
    drop(first);

    let k = open(store.clone(), Some(disk.path())).await;
    let pinned = k.pin_manifest();
    let subject = pinned.live_runs.iter().find(|r| r.min_trace_id.0 == 500).unwrap().clone();
    // Warm the Bloom frames first: a paused frame read would be the single flight that
    // `delete_data`'s own frame load joins, and the delete would wait for the test's release.
    assert_eq!(crate::bloom_load::load_blooms(&k.io, &pinned.live_runs).await.len(), 2);
    store.pause_next_range_of(&format!("runs/{}.krun", subject.id));
    let reader = {
        let (k, pinned) = (k.clone(), pinned.clone());
        tokio::spawn(async move { crate::trace_load::execute_trace_query(&k.io, &pinned, TraceId(501)).await.map(|s| s.len()) })
    };
    store.reached.notified().await;
    let report = k.delete_data(&DeleteRequest { trace_id: Some(TraceId(500).to_ulid_string()), ..Default::default() }).await.unwrap();
    assert_eq!(report.spans_deleted, 2);
    assert!(k.io.is_run_revoked(&subject.id) && !report.purged_immediately, "the pinned snapshot keeps the object");
    store.release.notify_one();
    let res = reader.await.unwrap();
    assert!(is_revoked_err(&res), "the stale read is refused, not served: {res:?}");
    assert!(!k.io.ram_has_key(&subject.object_key), "nothing of the revoked run is in RAM");
    let before = store.range_gets();
    let again = crate::trace_load::execute_trace_query(&k.io, &pinned, TraceId(501)).await;
    assert!(is_revoked_err(&again) && store.range_gets() == before, "the stale snapshot cannot read it back");
    assert!(!k.io.ram_has_key(&subject.object_key));
    // The live view still answers: trace 501 survived in the rewritten run.
    drop(pinned);
    assert_eq!(k.query_trace(TraceId(501)).await.unwrap().len(), 1);
    assert!(k.query_trace(TraceId(500)).await.unwrap().is_empty());
}

fn ann(trace: Option<String>, span_id: Option<String>, thread: Option<&str>, key: &str) -> AnnotationInput {
    AnnotationInput { trace_id: trace, span_id, thread_id: thread.map(Into::into), key: key.into(), score: Some(1.0), label: None, comment: None, source: "evaluator".into(), idempotency_key: None }
}

fn t(trace: u128) -> Option<String> {
    Some(TraceId(trace).to_ulid_string())
}

async fn kannot_objects(store: &InMemory) -> usize {
    let all: Vec<ObjectMeta> = store.list(Some(&ObjPath::from("gdprh/annotations"))).try_collect().await.unwrap();
    all.len()
}

async fn keys_for(k: &Kura, trace: Option<u128>, thread: Option<&str>) -> Vec<String> {
    let tid = trace.map(|t| TraceId(t).to_ulid_string());
    let mut keys: Vec<String> = k.list_annotations(tid.as_deref(), thread, None).await.unwrap().into_iter().map(|a| a.key).collect();
    keys.sort();
    keys
}

#[tokio::test]
async fn default_post_still_accepts_unknown_and_pre_ingest_targets() {
    let store = Arc::new(InMemory::new());
    let k = open(store.clone(), None).await;
    let r = k.add_annotations(vec![ann(t(77), None, None, "early"), ann(None, None, Some("not-yet"), "early")]).await.unwrap();
    assert_eq!((r.annotations_added, r.annotations_skipped), (2, 0));
    assert_eq!(serde_json::to_value(&r).unwrap().get("annotations_skipped"), None, "default receipt JSON unchanged");
    ingest(&k, vec![span(77, 1)]).await;
    assert_eq!(keys_for(&k, Some(77), None).await, ["early"]);
}

#[tokio::test]
async fn skip_missing_drops_erased_and_unknown_targets_and_writes_the_rest() {
    let store = Arc::new(InMemory::new());
    let k = open(store.clone(), None).await;
    let mut pii = span(10, 2);
    pii.attributes_json = r#"{"email":"a@b.c"}"#.into();
    ingest(&k, vec![span(10, 1), pii, span(20, 3)]).await;
    k.delete_data(&DeleteRequest { trace_id: t(20), ..Default::default() }).await.unwrap();
    let del = DeleteRequest { trace_id: t(10), attr_path: Some("email".into()), attr_value: Some("a@b.c".into()), ..Default::default() };
    assert_eq!(k.delete_data(&del).await.unwrap().spans_deleted, 1);

    let hex10 = format!("{:032x}", 10u128);
    let batch = vec![
        ann(t(20), None, None, "erased-trace"),
        ann(t(10), None, None, "live-trace"),
        ann(Some(hex10.clone()), Some(format!("{:016x}", 1u128)), None, "live-span-hex"),
        ann(t(10), Some(SpanId(2).to_ulid_string()), None, "erased-span"),
        ann(t(99), None, None, "unknown-trace"),
        ann(None, None, Some("gdpr-thread-10"), "live-thread"),
        ann(None, None, Some("gdpr-thread-20"), "erased-thread"),
        ann(None, None, Some("never-seen"), "unknown-thread"),
    ];
    let r = k.add_annotations_skip_missing(batch).await.unwrap();
    assert_eq!((r.annotations_added, r.annotations_skipped), (3, 5));
    assert_eq!(serde_json::to_value(&r).unwrap()["annotations_skipped"], 5);
    assert_eq!(keys_for(&k, Some(10), None).await, ["live-span-hex", "live-trace"]);
    assert_eq!(keys_for(&k, None, Some("gdpr-thread-10")).await, ["live-thread"]);
    assert!(keys_for(&k, Some(20), None).await.is_empty() && keys_for(&k, Some(99), None).await.is_empty());
    let snap = k.pin_manifest();
    let mut stored = crate::catalog::load_all_annotations(&k.io, &snap).await.unwrap();
    stored.sort_by_key(|a| a.batch_index);
    let order: Vec<(u32, &str)> = stored.iter().map(|a| (a.batch_index, a.key.as_str())).collect();
    assert_eq!(order, [(0, "live-trace"), (1, "live-span-hex"), (2, "live-thread")], "kept items renumbered in order");
}

#[tokio::test]
async fn all_missing_batch_writes_no_object_and_keyed_retries_stay_deduplicated() {
    let store = Arc::new(InMemory::new());
    let k = open(store.clone(), None).await;
    ingest(&k, vec![span(30, 1), span(31, 2)]).await;
    k.delete_data(&DeleteRequest { trace_id: t(30), ..Default::default() }).await.unwrap();
    let gen0 = k.pin_manifest().generation;
    let r = k.add_annotations_skip_missing(vec![ann(t(30), None, None, "a"), ann(t(404), None, None, "b"), ann(None, None, Some("ghost"), "c")]).await.unwrap();
    assert_eq!((r.annotations_added, r.annotations_skipped, r.generation, r.annotation_run_id.as_str()), (0, 3, gen0, ""));
    assert_eq!(kannot_objects(&store).await, 0, "no .kannot object for an all-missing batch");
    assert_eq!(k.pin_manifest().generation, gen0, "and no CURRENT write");

    // A keyed batch commits once; its retry is answered as a retry even after the target is erased.
    let keyed = |key: &str| AnnotationInput { idempotency_key: Some(" wb-1 ".into()), ..ann(t(31), None, None, key) };
    assert_eq!(k.add_annotations_skip_missing(vec![keyed("k")]).await.unwrap().annotations_added, 1);
    k.delete_data(&DeleteRequest { trace_id: t(31), ..Default::default() }).await.unwrap();
    let objects = kannot_objects(&store).await;
    let retry = k.add_annotations_skip_missing(vec![keyed("k")]).await.unwrap();
    assert_eq!((retry.annotations_added, retry.annotations_skipped, retry.annotation_run_id.as_str()), (0, 0, ""));
    assert_eq!(kannot_objects(&store).await, objects, "a retry uploads nothing");
    assert!(keys_for(&k, Some(31), None).await.is_empty());
}

#[tokio::test]
async fn skip_missing_checks_targets_only_once_it_holds_compact_lock() {
    let store = Arc::new(InMemory::new());
    let k = open(store.clone(), None).await;
    let held = k.compact_lock.lock().await;
    let writer = { let k = k.clone(); tokio::spawn(async move { k.add_annotations_skip_missing(vec![ann(t(40), None, None, "late")]).await }) };
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!writer.is_finished(), "waits for compact_lock");
    ingest(&k, vec![span(40, 1)]).await; // lands while the writer waits: it must see it
    drop(held);
    let r = writer.await.unwrap().unwrap();
    assert_eq!((r.annotations_added, r.annotations_skipped), (1, 0));
}

#[tokio::test]
async fn concurrent_delete_and_skip_missing_annotation_never_leave_an_orphan() {
    let store = Arc::new(InMemory::new());
    let k = open(store.clone(), None).await;
    // Both orders explicitly, then many truly concurrent pairs.
    ingest(&k, vec![span(50, 1), span(51, 2)]).await;
    k.delete_data(&DeleteRequest { trace_id: t(50), ..Default::default() }).await.unwrap();
    assert_eq!(k.add_annotations_skip_missing(vec![ann(t(50), None, None, "x")]).await.unwrap().annotations_skipped, 1);
    assert_eq!(k.add_annotations_skip_missing(vec![ann(t(51), None, None, "x")]).await.unwrap().annotations_added, 1);
    k.delete_data(&DeleteRequest { trace_id: t(51), ..Default::default() }).await.unwrap();
    assert!(keys_for(&k, Some(50), None).await.is_empty() && keys_for(&k, Some(51), None).await.is_empty());

    for trace in 600..616u128 {
        ingest(&k, vec![span(trace, 1), span(trace, 2)]).await;
        let (a, d) = (k.clone(), k.clone());
        let annotate = tokio::spawn(async move { a.add_annotations_skip_missing(vec![ann(t(trace), None, None, "x")]).await.unwrap() });
        let delete = tokio::spawn(async move { d.delete_data(&DeleteRequest { trace_id: t(trace), ..Default::default() }).await.unwrap() });
        let (r, report) = (annotate.await.unwrap(), delete.await.unwrap());
        assert_eq!(report.spans_deleted, 2);
        assert_eq!(r.annotations_added + r.annotations_skipped, 1);
        assert_eq!(report.annotations_deleted, r.annotations_added, "the delete erased the annotation iff it committed first");
        assert!(keys_for(&k, Some(trace), None).await.is_empty(), "trace {trace}: orphaned annotation");
    }
}

#[tokio::test]
async fn http_skip_missing_query_parameter() {
    let store = Arc::new(InMemory::new());
    let k = open(store.clone(), None).await;
    ingest(&k, vec![span(70, 1)]).await;
    let (addr, srv) = crate::auth_tests::spawn(k.clone(), crate::auth::Authenticator::new(&Default::default(), true).unwrap()).await;
    let post = |path: &'static str, body: Value| async move {
        let (status, resp) = crate::auth_tests::send(addr, "POST", path, None, Some(&body.to_string()), true).await;
        (status, serde_json::from_str::<Value>(resp.split_once("\r\n\r\n").map(|(_, b)| b).unwrap_or_default()).unwrap_or(Value::Null))
    };
    let body = json!([{"trace_id": TraceId(70).to_ulid_string(), "key": "a"}, {"trace_id": TraceId(71).to_ulid_string(), "key": "b"}]);
    let (status, r) = post("/v1/annotations?skip_missing=true", body.clone()).await;
    assert_eq!(status, 200, "{r}");
    assert_eq!((r["annotations_added"].as_u64(), r["annotations_skipped"].as_u64()), (Some(1), Some(1)));
    for path in ["/v1/annotations", "/v1/annotations?skip_missing=false"] {
        let (status, r) = post(path, body.clone()).await;
        assert_eq!((status, r["annotations_added"].as_u64()), (200, Some(2)), "{path}: {r}");
        assert!(r.get("annotations_skipped").is_none(), "{r}");
    }
    assert_eq!(post("/v1/annotations?skip_missing=maybe", body).await.0, 400);
    crate::auth_tests::stop(k, srv).await;
}
