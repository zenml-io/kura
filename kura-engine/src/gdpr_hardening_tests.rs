//! GDPR hardening (follow-up to #17 and the Kitaru write-back):
//! 1. `RunIo` refuses a revoked run in every RAM and NVMe cache path (`get_range_cached`,
//!    `get_range_if_cached`, `get_decoded_cached`, `get_decoded_shared`, `admit_range`): a read
//!    that is in flight when a GDPR delete revokes its run is neither served nor cached, and
//!    bytes cached before the revocation are evicted and never served again.
//! 2. `POST /v1/annotations?skip_missing=true` (`Kura::add_annotations_skip_missing`) drops items
//!    whose target has no live span, writes nothing for an all-missing batch, and is serialised
//!    with `delete_data` by `compact_lock`, so no annotation of an erased subject survives.
//! 3. Review follow-ups: `skip_missing` publishes only onto the generation it checked targets on
//!    (a stale view re-checks), never answers from a fenced-out view, and reports a committed key
//!    as a retry with nothing skipped; padded `thread_id`s are refused; a cancelled read's detached
//!    NVMe write, `admit_range`, uncached reads, replica refreshes and restarts all honour
//!    revocations.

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

/// Rewrite `CURRENT` on the store behind the writer (same `fence_nonce`, generation + 1): what a
/// same-owner CAS leaves when its answer and its reconcile GET are both lost.
async fn advance_current_behind_writer(store: &InMemory, edit: impl FnOnce(&mut crate::catalog::Manifest)) {
    let path = ObjPath::from("gdprh/CURRENT");
    let raw = store.get(&path).await.unwrap().bytes().await.unwrap();
    let mut m = crate::catalog::decode_manifest(&raw).unwrap();
    edit(&mut m);
    m.generation += 1;
    store.put(&path, PutPayload::from(crate::catalog::encode_manifest(&m).unwrap())).await.unwrap();
}

#[tokio::test]
async fn skip_missing_rechecks_targets_when_a_lost_delete_moved_current_behind_the_writer() {
    let store = Arc::new(InMemory::new());
    let k = open(store.clone(), None).await;
    ingest(&k, vec![span(10, 1)]).await;
    ingest(&k, vec![span(11, 2)]).await;
    let stale = k.pin_manifest();
    let subject = stale.live_runs.iter().find(|r| r.min_trace_id.0 == 10).unwrap().clone();
    // A delete of trace 10 landed on the store, but neither its answer nor its reconcile GET did.
    advance_current_behind_writer(&store, |m| {
        m.live_runs.retain(|r| r.id != subject.id);
        m.revoked_run_ids.push(subject.id.clone());
    })
    .await;
    assert_eq!(k.pin_manifest().generation, stale.generation, "the writer's view is stale");
    // Round 1 checks on the stale view (both live), uploads, gets 412, adopts gen+1 and stops;
    // round 2 checks on gen+1, where trace 10 is gone.
    let r = k.add_annotations_skip_missing(vec![ann(t(10), None, None, "erased"), ann(t(11), None, None, "live")]).await.unwrap();
    assert_eq!((r.annotations_added, r.annotations_skipped, r.generation), (1, 1, stale.generation + 2));
    let snap = k.pin_manifest();
    let stored = crate::catalog::load_all_annotations(&k.io, &snap).await.unwrap();
    assert_eq!(stored.iter().map(|a| a.key.as_str()).collect::<Vec<_>>(), ["live"], "nothing about the erased trace");
    assert!(keys_for(&k, Some(10), None).await.is_empty());
    assert_eq!((snap.annotation_runs.len(), kannot_objects(&store).await), (1, 1), "the stale round's upload was deleted");
}

#[tokio::test]
async fn fenced_out_writer_never_answers_skip_missing_from_its_stale_view() {
    let store = Arc::new(InMemory::new());
    let a = open(store.clone(), None).await;
    ingest(&a, vec![span(12, 1)]).await;
    let b = open(store.clone(), None).await; // takes over CURRENT
    // `a` learns it is fenced from its own publish's reconcile, and keeps its upload for GC.
    let err = a.add_annotations_skip_missing(vec![ann(t(12), None, None, "x")]).await.unwrap_err();
    assert!(matches!(err, KuraError::ManifestConflict(_)) && a.is_fenced_out(), "{err:?}");
    assert_eq!(kannot_objects(&store).await, 1, "a fenced writer never deletes, not even its own upload");
    // An all-missing batch and an empty `[]` batch are not answered 200 from the stale view.
    let err = a.add_annotations_skip_missing(vec![ann(t(404), None, None, "y")]).await.unwrap_err();
    assert!(matches!(err, KuraError::ManifestConflict(_)), "{err:?}");
    for empty in [a.add_annotations(vec![]).await, a.add_annotations_skip_missing(vec![]).await] {
        assert!(matches!(empty, Err(KuraError::ManifestConflict(_))), "{empty:?}");
    }
    assert!(keys_for(&b, Some(12), None).await.is_empty() && b.pin_manifest().annotation_runs.is_empty());
}

#[tokio::test]
async fn skip_missing_rejects_all_skipped_when_fenced_during_target_read() {
    let gated = Arc::new(GateStore::default());
    let a = Arc::new(open(gated.clone(), None).await);
    // Ingest trace 16 (span 1) into a run, then pause the next range read of that run so a
    // concurrent WAL publish can discover a takeover while `live_targets_only` is awaiting it.
    ingest(&a, vec![span(16, 1)]).await;
    let run_key = a.pin_manifest().live_runs[0].object_key.clone();
    // Clear caches so `live_targets_only` must hit the store for trace 16.
    a.io.invalidate_key(&run_key);
    let _b = open(gated.clone(), None).await; // takes over CURRENT without `a` knowing yet
    gated.pause_next_range_of(&run_key);
    // Target span 999 on trace 16 does not exist -> `kept` will be empty once target read finishes.
    let check_task = {
        let a = a.clone();
        tokio::spawn(async move { a.add_annotations_skip_missing(vec![ann(t(16), Some(SpanId(999).to_ulid_string()), None, "miss")]).await })
    };
    gated.reached.notified().await;
    // Trigger fencing discovery on `a` via a concurrent ingest while `live_targets_only` is paused.
    assert!(matches!(a.ingest(SpanBatch { batch_id: None, spans: vec![span(17, 1)] }).await, Err(KuraError::ManifestConflict(_))));
    assert!(a.is_fenced_out());
    gated.release.notify_one();
    let res = check_task.await.unwrap();
    assert!(matches!(res, Err(KuraError::ManifestConflict(_))), "must not return 200 all-skipped after fencing: {res:?}");
}

#[tokio::test]
async fn key_committed_behind_a_stale_view_is_a_retry_that_skips_nothing() {
    let store = Arc::new(InMemory::new());
    let k = open(store.clone(), None).await;
    ingest(&k, vec![span(13, 1)]).await;
    // The same keyed batch committed through an earlier call whose answer was lost.
    advance_current_behind_writer(&store, |m| m.recent_ops.push_back("ann-idem:wb-2".into())).await;
    let keyed = |trace: u128, key: &str| AnnotationInput { idempotency_key: Some("wb-2".into()), ..ann(t(trace), None, None, key) };
    // The stale view does not know the key: 13 is kept, 404 skipped, then the publish finds the key.
    let r = k.add_annotations_skip_missing(vec![keyed(13, "live"), keyed(404, "missing")]).await.unwrap();
    assert_eq!((r.annotations_added, r.annotations_skipped, r.annotation_run_id.as_str()), (0, 0, ""));
    assert_eq!(kannot_objects(&store).await, 0, "the unused upload was deleted");
    assert!(keys_for(&k, Some(13), None).await.is_empty());
}

#[tokio::test]
async fn skip_missing_refuses_padded_thread_ids() {
    let store = Arc::new(InMemory::new());
    let k = open(store.clone(), None).await;
    let mut padded = span(14, 1);
    padded.thread_id = crate::model::ThreadId("case ".into());
    let mut plain = span(15, 2);
    plain.thread_id = crate::model::ThreadId("case".into());
    ingest(&k, vec![padded, plain]).await;
    for th in ["case ", " case", "\tcase", "  "] {
        let err = k.add_annotations_skip_missing(vec![ann(None, None, Some(th), "x")]).await.unwrap_err();
        assert!(matches!(&err, KuraError::InvalidInput(m) if m.contains("whitespace")), "{th:?}: {err:?}");
    }
    assert!(keys_for(&k, None, Some("case")).await.is_empty(), "nothing attached to the other thread");
    // Unpadded ids, and an empty `""` thread_id next to a trace (it means "no thread"), still work.
    let r = k.add_annotations_skip_missing(vec![ann(None, None, Some("case"), "a"), ann(t(14), None, Some(""), "b")]).await.unwrap();
    assert_eq!((r.annotations_added, r.annotations_skipped), (2, 0));
}

/// Occupy the runtime's only blocking thread until the sender fires.
fn occupy_blocking_pool() -> (std::sync::mpsc::Sender<()>, tokio::task::JoinHandle<()>) {
    let (release, wait) = std::sync::mpsc::channel::<()>();
    let (started, is_started) = std::sync::mpsc::channel::<()>();
    let blocker = tokio::task::spawn_blocking(move || {
        started.send(()).unwrap();
        wait.recv().unwrap();
    });
    is_started.recv().unwrap();
    (release, blocker)
}

#[test]
fn cancelled_read_leaves_no_revoked_bytes_in_ram_or_nvme() {
    let rt = tokio::runtime::Builder::new_current_thread().max_blocking_threads(1).enable_all().build().unwrap();
    rt.block_on(async {
        let disk = tempfile::tempdir().unwrap();
        let (_store, io) = gated_io(disk.path()).await;
        // (a) The reader is dropped while its NVMe write waits for a blocking thread; the run is
        // revoked before that write runs. The write, detached from the reader, must check itself.
        let key = "kura/runs/R1.krun";
        let (release, blocker) = occupy_blocking_pool();
        let reader = { let io = io.clone(); tokio::spawn(async move { io.get_range_cached(key, 0, 1024).await }) };
        while !io.ram_has_key(key) {
            tokio::task::yield_now().await;
        }
        reader.abort();
        assert!(reader.await.unwrap_err().is_cancelled());
        io.set_revoked_runs(&["R1".to_string()]);
        assert!(!io.ram_has_key(key), "the revocation evicted RAM");
        release.send(()).unwrap();
        blocker.await.unwrap();
        tokio::task::spawn_blocking(|| ()).await.unwrap(); // runs after the queued NVMe write
        assert_eq!((io.nvme_files_for(key), nvme_entries(&io)), (0, 0), "the detached write saw the revocation");

        // (b) Revoked between the last check and the RAM insert, then dropped during the NVMe
        // write: the check right after the insert refuses before the write starts.
        let key = "kura/runs/R2.krun";
        let (release, blocker) = occupy_blocking_pool();
        let hook_io = io.clone();
        crate::store::BEFORE_RAM_INSERT.with(|h| *h.borrow_mut() = Some(Box::new(move || hook_io.set_revoked_runs(&["R1".into(), "R2".into()]))));
        let reader = { let io = io.clone(); tokio::spawn(async move { io.get_range_cached(key, 0, 1024).await }) };
        for _ in 0..100 {
            if reader.is_finished() {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert!(reader.is_finished(), "refused without waiting for the NVMe write");
        assert!(is_revoked_err(&reader.await.unwrap()));
        assert!(!io.ram_has_key(key));
        release.send(()).unwrap();
        blocker.await.unwrap();
        tokio::task::spawn_blocking(|| ()).await.unwrap();
        assert_eq!((io.nvme_files_for(key), nvme_entries(&io)), (0, 0));
        // Control: an unrevoked run still reaches RAM and NVMe.
        io.get_range_cached("kura/runs/R3.krun", 0, 1024).await.unwrap();
        assert!(io.ram_has_key("kura/runs/R3.krun") && io.nvme_files_for("kura/runs/R3.krun") == 1);
    });
}

#[tokio::test]
async fn nvme_write_checks_revocation_before_rename_and_after_the_index_insert() {
    let dir = tempfile::tempdir().unwrap();
    let cache = crate::disk_cache::DiskRangeCache::open(dir.path().to_path_buf(), 16 << 20).unwrap();
    let bytes = Bytes::from(vec![9u8; 4096]);
    let refused_from = |n: usize| {
        let calls = Arc::new(AtomicUsize::new(0));
        move || calls.fetch_add(1, Ordering::SeqCst) >= n
    };
    cache.put("kura/runs/A.krun", 0, bytes.clone(), refused_from(0)).await; // revoked before the rename
    cache.put("kura/runs/B.krun", 0, bytes.clone(), refused_from(1)).await; // revoked after the rename
    cache.put("kura/runs/C.krun", 0, bytes.clone(), refused_from(2)).await; // never
    assert_eq!(["A", "B", "C"].map(|r| cache.files_for_key(&format!("kura/runs/{r}.krun"))), [0, 0, 1]);
    assert_eq!(cache.stats().1, 1, "only C is indexed");
    assert_eq!(std::fs::read_dir(dir.path().join("tmp")).unwrap().count(), 0, "no temp file left behind");
}

#[tokio::test]
async fn admit_range_racing_a_revocation_leaves_ram_clean() {
    let disk = tempfile::tempdir().unwrap();
    let (_store, io) = gated_io(disk.path()).await;
    let hook_io = io.clone();
    crate::store::BEFORE_RAM_INSERT.with(|h| *h.borrow_mut() = Some(Box::new(move || hook_io.set_revoked_runs(&["R1".into()]))));
    io.admit_range("kura/runs/R1.krun", 0, Bytes::from_static(b"fresh"));
    assert!(!io.ram_has_key("kura/runs/R1.krun"), "revoked between the check and the insert: evicted");
    io.admit_range("kura/runs/R2.krun", 0, Bytes::from_static(b"fresh"));
    assert!(io.ram_has_key("kura/runs/R2.krun"));
}

#[tokio::test]
async fn uncached_reads_refuse_a_revoked_run_before_and_after_the_store_read() {
    let disk = tempfile::tempdir().unwrap();
    let (store, io) = gated_io(disk.path()).await;
    io.set_revoked_runs(&["R1".to_string()]);
    let before = store.range_gets();
    assert!(is_revoked_err(&io.get_range_uncached("kura/runs/R1.krun", 0, 64).await));
    assert_eq!(store.range_gets(), before, "refused before the store is read");
    store.pause_next_range_of("runs/R2.krun");
    let reader = { let io = io.clone(); tokio::spawn(async move { io.get_range_uncached("kura/runs/R2.krun", 0, 64).await }) };
    store.reached.notified().await;
    io.set_revoked_runs(&["R1".to_string(), "R2".to_string()]);
    store.release.notify_one();
    assert!(is_revoked_err(&reader.await.unwrap()), "and refused when the run was revoked during the read");
    assert_eq!(io.get_range_uncached("kura/runs/R3.krun", 0, 64).await.unwrap().len(), 64);
}

#[tokio::test]
async fn replicas_and_restarted_nodes_evict_nvme_files_of_newly_revoked_runs() {
    let store = Arc::new(InMemory::new());
    let (replica_disk, node_disk) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let w0 = open(store.clone(), None).await;
    ingest(&w0, vec![span(800, 1), span(800, 2)]).await;
    ingest(&w0, vec![span(801, 3)]).await;
    let subject = w0.pin_manifest().live_runs.iter().find(|r| r.min_trace_id.0 == 800).unwrap().clone();
    w0.shutdown().await;
    drop(w0);
    // A node with a persistent NVMe cache reads the subject, then stops.
    let n1 = open(store.clone(), Some(node_disk.path())).await;
    assert_eq!(n1.query_trace(TraceId(800)).await.unwrap().len(), 2);
    assert!(n1.io.nvme_files_for(&subject.object_key) > 0);
    n1.shutdown().await;
    drop(n1);
    // A read-only replica caches it too.
    let mut ro = kura_cfg(Some(replica_disk.path()));
    ro.read_only = true;
    let replica = Kura::open_with_store_and_clock(ro, store.clone(), Arc::new(SystemClock)).await.unwrap();
    assert_eq!(replica.query_trace(TraceId(800)).await.unwrap().len(), 2);
    assert!(replica.io.nvme_files_for(&subject.object_key) > 0);
    // Another writer erases trace 800.
    let w2 = open(store.clone(), None).await;
    assert_eq!(w2.delete_data(&DeleteRequest { trace_id: t(800), ..Default::default() }).await.unwrap().spans_deleted, 2);
    w2.shutdown().await;
    drop(w2);

    assert!(replica.refresh_replica().await.unwrap());
    assert!(replica.io.is_run_revoked(&subject.id));
    assert_eq!(replica.io.nvme_files_for(&subject.object_key), 0, "the refresh removed the replica's files");
    assert!(!replica.io.ram_has_key(&subject.object_key));
    assert!(replica.query_trace(TraceId(800)).await.unwrap().is_empty());
    assert_eq!(replica.query_trace(TraceId(801)).await.unwrap().len(), 1);
    replica.shutdown().await;

    let n3 = open(store.clone(), Some(node_disk.path())).await;
    assert_eq!(n3.io.nvme_files_for(&subject.object_key), 0, "startup removed the files the node kept on disk");
    n3.shutdown().await;
}
