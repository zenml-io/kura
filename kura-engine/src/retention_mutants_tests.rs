//! Retention and orphan-GC tests added while triaging `cargo mutants` survivors (issue #21):
//! `run_content_retention` and `run_gc_and_retention` in `engine.rs`. A fake clock fixes "now",
//! so the retention cutoff is exact.

use std::sync::Arc;

use object_store::memory::InMemory;

use crate::dst::FakeClock;
use crate::engine::{Config, Kura};
use crate::engine_mutants_tests::quiet_config;
use crate::gdpr_delete_tests::span;
use crate::model::{AnnotationInput, RetentionReport, RetentionRequest, Span, SpanBatch};
use crate::run::{build_run, RunKind};

/// The fake "now": 2100-01-01. Some GC tests compare it with the ULIDs of objects the engine
/// names with the real clock (`Ulid::new()`), so it must stay later than real time; a date only
/// a few months ahead would turn those tests into permanent failures once it passed.
const NOW: i64 = 4_102_444_800_000;
const DAY_MS: i64 = 86_400_000;
const CUTOFF: i64 = NOW - DAY_MS;
const EXPIRED: i64 = CUTOFF - 1_000;

async fn open(cfg: Config) -> Kura {
    Kura::open_with_store_and_clock(cfg, Arc::new(InMemory::new()), Arc::new(FakeClock::new(NOW))).await.unwrap()
}

/// Span `n` of trace `trace` that arrived at `arrival` with `status`, in thread `thread`.
fn sp(trace: u128, n: u128, arrival: i64, status: &str, thread: &str) -> Span {
    let mut s = span(trace, n);
    s.arrival_time_ms = arrival;
    s.status = status.into();
    s.thread_id = crate::model::ThreadId(thread.into());
    s
}

async fn ingest(kura: &Kura, id: &str, spans: Vec<Span>) {
    kura.ingest(SpanBatch { batch_id: Some(id.into()), spans }).await.unwrap();
}

fn req(keep_errors: bool, keep_annotated: bool) -> RetentionRequest {
    RetentionRequest { retention_days: 1, keep_errors, keep_annotated }
}

fn counts(r: &RetentionReport) -> (usize, usize, usize, usize) {
    (r.runs_dropped, r.runs_rewritten, r.spans_expired, r.spans_kept)
}

/// Plain retention drops runs whose newest arrival is strictly before the cutoff and reports
/// exactly their spans; a run whose newest span arrived exactly at the cutoff stays.
#[tokio::test]
async fn plain_retention_reports_exactly_the_spans_of_runs_before_the_cutoff() {
    let kura = open(quiet_config()).await;
    ingest(&kura, "old", vec![sp(1, 1, EXPIRED, "ok", "a"), sp(1, 2, EXPIRED, "ok", "a")]).await;
    ingest(&kura, "edge", (3..6).map(|n| sp(2, n, CUTOFF, "ok", "b")).collect()).await;
    ingest(&kura, "new", vec![sp(3, 9, NOW, "ok", "c")]).await;
    let rep = kura.apply_retention(&req(false, false)).await.unwrap();
    assert_eq!(counts(&rep), (1, 0, 2, 0));
    let mut rows: Vec<u32> = kura.pin_manifest().live_runs.iter().map(|r| r.row_count).collect();
    rows.sort_unstable();
    assert_eq!(rows, vec![1, 3]);
}

/// `keep_errors` on a run written before the `cols` sidecar existed (read through the span
/// fallback): traces with an `error` or a `timeout` span are kept, the rest expire.
#[tokio::test]
async fn keep_errors_protects_error_and_timeout_traces_in_legacy_runs() {
    let kura = open(quiet_config()).await;
    let spans = vec![sp(1, 1, EXPIRED, "error", "a"), sp(2, 2, EXPIRED, "ok", "b"), sp(3, 3, EXPIRED, "timeout", "c")];
    let mut built = build_run(spans, RunKind::Wal, |id| format!("mut/runs/{id}.krun"), 3).unwrap();
    built.run_ref.cols = None;
    kura.publish_built_run_for_test(built).await;
    let rep = kura.apply_retention(&req(true, false)).await.unwrap();
    assert_eq!(counts(&rep), (0, 1, 1, 2));
    let m = kura.pin_manifest();
    assert_eq!(m.live_runs.iter().map(|r| r.row_count).sum::<u32>(), 2);
}

/// `keep_annotated` keeps an expired run whose spans all belong to an annotated thread, even when
/// no trace in it is annotated.
#[tokio::test]
async fn keep_annotated_protects_spans_of_annotated_threads() {
    let kura = open(quiet_config()).await;
    ingest(&kura, "kept", vec![sp(4, 1, EXPIRED, "ok", "keep-th"), sp(5, 2, EXPIRED, "ok", "keep-th")]).await;
    ingest(&kura, "gone", vec![sp(6, 3, EXPIRED, "ok", "other")]).await;
    let ann = AnnotationInput { thread_id: Some("keep-th".into()), key: "k".into(), source: "e".into(), ..Default::default() };
    kura.add_annotations(vec![ann]).await.unwrap();
    let rep = kura.apply_retention(&req(false, true)).await.unwrap();
    assert_eq!(counts(&rep), (1, 0, 1, 2));
}

/// An expired run whose every visible row is protected is kept as it is, even when it also holds
/// a superseded copy of a span (the newer copy lives in another run): no rewrite.
#[tokio::test]
async fn fully_protected_run_with_a_superseded_copy_is_not_rewritten() {
    let kura = open(quiet_config()).await;
    let old = vec![sp(1, 1, EXPIRED, "error", "a"), sp(1, 2, EXPIRED, "ok", "a"), sp(2, 3, EXPIRED, "ok", "b")];
    ingest(&kura, "old", old).await;
    ingest(&kura, "newer-copy", vec![sp(2, 3, NOW, "ok", "b")]).await;
    let before: Vec<String> = kura.pin_manifest().live_runs.iter().map(|r| r.id.clone()).collect();
    let rep = kura.apply_retention(&req(true, false)).await.unwrap();
    assert_eq!(counts(&rep), (0, 0, 0, 2));
    let after: Vec<String> = kura.pin_manifest().live_runs.iter().map(|r| r.id.clone()).collect();
    assert_eq!(after, before);
}

/// An expired run in which every row is a superseded copy (all newer copies live elsewhere) holds
/// nothing visible, so retention drops it.
#[tokio::test]
async fn expired_run_of_only_superseded_copies_is_dropped() {
    let kura = open(quiet_config()).await;
    ingest(&kura, "old", vec![sp(1, 1, EXPIRED, "ok", "a"), sp(1, 2, EXPIRED, "ok", "a")]).await;
    ingest(&kura, "newer", vec![sp(1, 1, NOW, "ok", "a"), sp(1, 2, NOW, "ok", "a")]).await;
    let rep = kura.apply_retention(&req(true, false)).await.unwrap();
    assert_eq!(counts(&rep), (1, 0, 0, 0));
    assert_eq!(kura.pin_manifest().live_runs.len(), 1);
}

/// When no run is older than the cutoff (the oldest arrived exactly at it), retention returns
/// before any cross-run scan: it reads no run object at all, so even unreadable runs (every run
/// GET fails after a restart emptied the caches) cannot make it fail.
#[tokio::test]
async fn retention_with_nothing_before_the_cutoff_reads_no_run() {
    use crate::mutants_hook_store::HookStore;
    let store = Arc::new(HookStore::new("mut"));
    let clock = Arc::new(FakeClock::new(NOW));
    let open_on = |store: &Arc<HookStore>| Kura::open_with_store_and_clock(quiet_config(), store.clone(), clock.clone());
    let kura = open_on(&store).await.unwrap();
    ingest(&kura, "edge", vec![sp(1, 1, CUTOFF, "error", "a"), sp(2, 2, CUTOFF, "ok", "b")]).await;
    kura.shutdown().await;
    drop(kura);

    let kura = open_on(&store).await.unwrap();
    store.fail_reads_containing("/runs/");
    for (keep_errors, keep_annotated) in [(true, false), (false, true), (true, true)] {
        let rep = kura.apply_retention(&req(keep_errors, keep_annotated)).await.unwrap_or_else(|e| panic!("retention read a run: {e}"));
        assert_eq!(counts(&rep), (0, 0, 0, 0));
    }
}

mod gc {
    use super::*;
    use crate::mutants_hook_store::HookStore;
    use object_store::path::Path as ObjPath;
    use object_store::ObjectStore;
    use ulid::Ulid;

    const GC_GRACE_SECS: u64 = 60;

    async fn open_gc(store: &Arc<HookStore>, retention_days: Option<u32>) -> Kura {
        let mut cfg = quiet_config();
        cfg.orphan_gc_grace_secs = GC_GRACE_SECS;
        cfg.retention_days = retention_days;
        Kura::open_with_store_and_clock(cfg, store.clone(), Arc::new(FakeClock::new(NOW))).await.unwrap()
    }

    fn ulid_at(ms: i64) -> String {
        Ulid::from_parts(ms as u64, 7).to_string()
    }

    async fn put(store: &HookStore, key: &str) {
        store.inner.put(&ObjPath::from(key), bytes::Bytes::from_static(b"x").into()).await.unwrap();
    }

    async fn exists(store: &HookStore, key: &str) -> bool {
        store.inner.head(&ObjPath::from(key)).await.is_ok()
    }

    /// Orphan GC deletes only direct `runs/*.krun` and `annotations/*.kannot` objects whose ULID is
    /// at least `orphan_gc_grace_secs` old, never live runs, nested keys, odd names or suffixes.
    #[tokio::test]
    async fn orphan_gc_deletes_exactly_the_old_direct_orphans() {
        let store = Arc::new(HookStore::new("mut"));
        let kura = open_gc(&store, None).await;
        ingest(&kura, "live", vec![sp(1, 1, NOW, "ok", "a")]).await;
        let live_key = kura.pin_manifest().live_runs[0].object_key.clone();
        let edge = NOW - GC_GRACE_SECS as i64 * 1_000;
        let doomed = [format!("mut/runs/{}.krun", ulid_at(edge)), format!("mut/annotations/{}.kannot", ulid_at(edge - 5))];
        let spared = [
            format!("mut/runs/{}.krun", ulid_at(edge + 1)),
            format!("mut/runs/sub/{}.krun", ulid_at(edge - 5)),
            "mut/runs/not-a-ulid.krun".to_string(),
            format!("mut/runs/{}.kannot", ulid_at(edge - 5)),
            format!("mut/annotations/{}.krun", ulid_at(edge - 5)),
        ];
        for key in doomed.iter().chain(&spared) {
            put(&store, key).await;
        }
        let rep = kura.gc_and_retention().await.unwrap();
        assert_eq!((rep.runs_expired, rep.orphans_deleted, rep.delete_failures), (0, 2, 0));
        for key in &doomed {
            assert!(!exists(&store, key).await, "orphan {key} not deleted");
        }
        for key in spared.iter().chain([&live_key]) {
            assert!(exists(&store, key).await, "{key} wrongly deleted");
        }
    }

    /// A failed orphan delete is counted, not hidden, and the other orphans are still deleted.
    #[tokio::test]
    async fn orphan_gc_counts_failed_deletes() {
        let store = Arc::new(HookStore::new("mut"));
        let kura = open_gc(&store, None).await;
        let old = NOW - 3_600_000;
        let (bad, good) = (format!("mut/runs/{}.krun", ulid_at(old)), format!("mut/runs/{}.krun", ulid_at(old + 1)));
        put(&store, &bad).await;
        put(&store, &good).await;
        store.fail_deletes_containing(&bad);
        let rep = kura.gc_and_retention().await.unwrap();
        assert_eq!((rep.orphans_deleted, rep.delete_failures), (1, 1));
        assert!(exists(&store, &bad).await && !exists(&store, &good).await);
    }

    /// With `retention_days` set, the GC sweep runs content retention first and reports every run
    /// it dropped or rewrote; an expired run's object is not an orphan while it is in grace.
    #[tokio::test]
    async fn gc_sweep_runs_retention_and_counts_dropped_and_rewritten_runs() {
        let store = Arc::new(HookStore::new("mut"));
        let mut cfg = quiet_config();
        cfg.orphan_gc_grace_secs = GC_GRACE_SECS;
        cfg.retention_days = Some(1);
        cfg.retention_keep_errors = true;
        let kura = Kura::open_with_store_and_clock(cfg, store.clone(), Arc::new(FakeClock::new(NOW))).await.unwrap();
        ingest(&kura, "mixed", vec![sp(1, 1, EXPIRED, "error", "a"), sp(2, 2, EXPIRED, "ok", "b")]).await;
        ingest(&kura, "plain", vec![sp(3, 3, EXPIRED, "ok", "c")]).await;
        ingest(&kura, "new", vec![sp(4, 4, NOW, "ok", "d")]).await;
        let old_keys: Vec<String> = kura.pin_manifest().live_runs[..2].iter().map(|r| r.object_key.clone()).collect();
        let rep = kura.gc_and_retention().await.unwrap();
        assert_eq!((rep.runs_expired, rep.orphans_deleted), (2, 0));
        assert_eq!(kura.pin_manifest().live_runs.iter().map(|r| r.row_count).sum::<u32>(), 2);
        for key in &old_keys {
            assert!(exists(&store, key).await, "retired run deleted inside its grace window");
        }
    }

    /// With nothing to delete (the only old objects are live runs), GC spends no fencing CAS.
    #[tokio::test]
    async fn gc_without_orphans_leaves_current_untouched() {
        let store = Arc::new(HookStore::new("mut"));
        let kura = open_gc(&store, None).await;
        ingest(&kura, "live", vec![sp(1, 1, NOW, "ok", "a")]).await;
        let key = kura.pin_manifest().live_runs[0].object_key.clone();
        let stem = key.rsplit('/').next().unwrap().trim_end_matches(".krun");
        assert!((Ulid::from_string(stem).unwrap().timestamp_ms() as i64) < NOW - GC_GRACE_SECS as i64 * 1_000);
        let before = kura.pin_manifest().generation;
        assert_eq!(kura.gc_and_retention().await.unwrap().orphans_deleted, 0);
        assert_eq!(kura.pin_manifest().generation, before, "GC fenced CURRENT with no orphan to delete");
        assert!(exists(&store, &key).await);
    }

    /// An old object that looks orphaned when GC lists keys, but becomes a live run before GC's
    /// fencing CAS commits, is not deleted: GC re-checks every candidate after the CAS.
    #[tokio::test]
    async fn orphan_published_during_the_gc_fence_is_not_deleted() {
        let store = Arc::new(HookStore::new("mut"));
        let kura = open_gc(&store, None).await;
        ingest(&kura, "live", vec![sp(1, 1, NOW, "ok", "a")]).await;
        let late_id = ulid_at(NOW - 3_600_000);
        let late_key = format!("mut/runs/{late_id}.krun");
        put(&store, &late_key).await;
        let mut late = kura.pin_manifest().live_runs[0].clone();
        late.id = late_id;
        late.object_key = late_key.clone();
        store.publish_before_put_to("CURRENT", late);
        let rep = kura.gc_and_retention().await.unwrap();
        assert_eq!(rep.orphans_deleted, 0);
        assert!(exists(&store, &late_key).await, "GC deleted a run that went live during its fence");
        assert!(kura.pin_manifest().live_runs.iter().any(|r| r.object_key == late_key));
    }

    /// An ingest whose `CURRENT` PUT times out leaves its WAL object unreferenced. Once the ingest
    /// has returned, that object is no longer "in flight", so the next GC sweep deletes it (and its
    /// fencing CAS makes sure the stale PUT can never land afterwards).
    #[tokio::test]
    async fn abandoned_upload_stops_being_in_flight_and_gc_deletes_it() {
        use crate::gdpr_delete_tests::{CurrentPut, HoldingStore};
        let store = Arc::new(HoldingStore::default());
        let mut cfg = quiet_config();
        cfg.s3.prefix = crate::gdpr_delete_tests::PREFIX.into();
        cfg.orphan_gc_grace_secs = 0;
        let kura = Kura::open_with_store_and_clock(cfg, store.clone(), Arc::new(FakeClock::new(NOW))).await.unwrap();
        store.queue(CurrentPut::Hold);
        assert!(kura.ingest(SpanBatch { batch_id: Some("lost".into()), spans: vec![sp(1, 1, NOW, "ok", "a")] }).await.is_err());
        let runs = |s: &HoldingStore| {
            let s = s.inner.list(Some(&ObjPath::from("gdpr/runs")));
            async move { futures::TryStreamExt::try_collect::<Vec<_>>(s).await.unwrap().len() }
        };
        assert_eq!(runs(&store).await, 1, "the abandoned WAL object was uploaded");
        let rep = kura.gc_and_retention().await.unwrap();
        assert_eq!(rep.orphans_deleted, 1, "abandoned upload still protected as in flight");
        assert_eq!(runs(&store).await, 0);
    }

    async fn run_object_count(store: &HookStore) -> usize {
        use futures::TryStreamExt;
        store.inner.list(Some(&ObjPath::from("mut/runs"))).try_collect::<Vec<_>>().await.unwrap().len()
    }

    /// `CURRENT` moves (same owner) between the retention scan and its CAS: retention rescans and
    /// commits. A writer fenced out by a takeover fails at once and deletes nothing, not even the
    /// rewrite it just uploaded.
    #[tokio::test]
    async fn retention_rescans_on_a_moved_current_and_a_fenced_writer_deletes_nothing() {
        let mixed = || vec![sp(1, 1, EXPIRED, "error", "a"), sp(2, 2, EXPIRED, "ok", "b")];
        let store = Arc::new(HookStore::new("mut"));
        let kura = open_gc(&store, None).await;
        ingest(&kura, "mixed", mixed()).await;
        store.bump_current_before_put_to("/runs/");
        let rep = kura.apply_retention(&req(true, false)).await.unwrap_or_else(|e| panic!("no rescan: {e}"));
        assert_eq!(counts(&rep), (0, 1, 1, 1));

        let store = Arc::new(HookStore::new("mut"));
        let kura = open_gc(&store, None).await;
        ingest(&kura, "mixed", mixed()).await;
        let shared: Arc<dyn ObjectStore> = store.clone();
        let io = Arc::new(crate::store::RunIo::with_shared_store(shared, "mut", 1 << 20, None, 0, Default::default()).unwrap());
        let _takeover = crate::catalog::Catalog::open(io, std::time::Duration::from_secs(30)).await.unwrap();
        assert!(kura.apply_retention(&req(true, false)).await.is_err());
        assert_eq!(run_object_count(&store).await, 2, "fenced writer deleted an object");
    }
}
