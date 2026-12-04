//! Catalog tests added while triaging `cargo mutants` survivors (issue #21).
//!
//! Each test pins down one rule in `catalog.rs` that no earlier test checked: a mutant that flips
//! a comparison or empties a function there now fails at least one of these. They drive the
//! catalog directly (no engine) on an in-memory store with a fake clock, so grace windows are
//! exact and nothing sleeps.

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use object_store::ObjectStore;

use crate::catalog::{decode_manifest, encode_manifest, AnnotationRunRef, Catalog, Manifest, RetiredRunEntry};
use crate::dst::FakeClock;
use crate::gdpr_delete_tests::{CurrentPut, HoldingStore, PREFIX};
use crate::metrics::Metrics;
use crate::model::TraceId;
use crate::run::{Extent, RunKind, RunRef};
use crate::store::{CasOutcome, RunIo};

pub(crate) const GRACE_MS: i64 = 1_000;
pub(crate) const T0: i64 = 1_700_000_000_000;
pub(crate) const CURRENT: &str = "gdpr/CURRENT";

pub(crate) fn io_over(store: &Arc<HoldingStore>) -> Arc<RunIo> {
    let shared: Arc<dyn ObjectStore> = store.clone();
    Arc::new(RunIo::with_shared_store(shared, PREFIX, 1 << 20, None, 0, Arc::new(Metrics::default())).unwrap())
}

pub(crate) async fn open(io: &Arc<RunIo>, clock: &Arc<FakeClock>) -> Catalog {
    Catalog::open_with_clock(io.clone(), Duration::from_millis(GRACE_MS as u64), clock.clone()).await.unwrap()
}

pub(crate) struct Fixture {
    pub store: Arc<HoldingStore>,
    pub clock: Arc<FakeClock>,
    pub io: Arc<RunIo>,
    pub cat: Catalog,
}

pub(crate) async fn fixture() -> Fixture {
    let store = Arc::new(HoldingStore::default());
    let clock = Arc::new(FakeClock::new(T0));
    let io = io_over(&store);
    let cat = open(&io, &clock).await;
    Fixture { store, clock, io, cat }
}

pub(crate) fn run_key(id: &str) -> String {
    format!("{PREFIX}/runs/{id}.krun")
}

/// A footer-last run ref (so `parquet_http_len() == object_bytes > 0`).
pub(crate) fn run_ref(id: &str, max_arrival_ms: i64) -> RunRef {
    RunRef {
        id: id.into(),
        kind: RunKind::Wal,
        object_key: run_key(id),
        object_bytes: 100,
        row_count: 1,
        min_start_ms: 1,
        max_start_ms: 2,
        max_arrival_ms,
        min_trace_id: TraceId(1),
        max_trace_id: TraceId(1),
        min_thread_id: "t".into(),
        max_thread_id: "t".into(),
        trace_bloom: None,
        thread_bloom: None,
        parquet: Extent { offset: 0, len: 50 },
        routes: Extent { offset: 25, len: 25 },
        filter: Extent { offset: 50, len: 25 },
        fts: Extent { offset: 75, len: 25 },
        fts_dict_len: 0,
        cols: None,
        commit_gen: 0,
        deduped: true,
        max_feed_ms: 0,
        routes_bloom_len: 0,
    }
}

pub(crate) fn ann_ref(id: &str) -> AnnotationRunRef {
    AnnotationRunRef {
        id: id.into(),
        object_key: format!("{PREFIX}/annotations/{id}.kannot"),
        object_bytes: 10,
        count: 1,
        created_at_ms: T0,
        commit_gen: None,
    }
}

impl Fixture {
    /// Upload a run object and publish it as a WAL run.
    pub(crate) async fn publish_run(&self, id: &str) {
        self.put_object(&run_key(id)).await;
        let res = self.cat.publish_wal(run_ref(id, self.clock_now()), None, format!("d-{id}"), None).await;
        assert!(res.is_ok(), "publish_wal {id} failed");
    }

    pub(crate) async fn put_object(&self, key: &str) {
        let out = self.io.put_if_absent(key, Bytes::from_static(b"object")).await.unwrap();
        assert!(matches!(out, CasOutcome::Stored { .. }));
    }

    pub(crate) async fn exists(&self, key: &str) -> bool {
        self.io.head_etag(key).await.unwrap().is_some()
    }

    pub(crate) async fn current(&self) -> Manifest {
        current(&self.io).await
    }

    pub(crate) fn clock_now(&self) -> i64 {
        use crate::catalog::Clock;
        self.clock.now_ms()
    }
}

pub(crate) async fn current(io: &RunIo) -> Manifest {
    let (raw, _) = io.get_with_etag(CURRENT).await.unwrap().unwrap();
    decode_manifest(&raw).unwrap()
}

fn retired_ids(m: &Manifest) -> Vec<String> {
    m.retired_runs.iter().map(|e| e.id.clone()).collect()
}

/// `recent_ops` keeps exactly the newest 256 op ids, so a retry inside that window is deduped and
/// one outside it is not.
#[tokio::test]
async fn recent_ops_window_keeps_exactly_the_newest_256_op_ids() {
    let f = fixture().await;
    for i in 0..300 {
        let (_, used) = f.cat.publish_annotations(ann_ref(&format!("a{i}")), Some(&format!("k{i}"))).await.unwrap();
        assert!(used, "fresh key k{i} must publish");
    }
    let m = f.current().await;
    assert_eq!(m.recent_ops.len(), 256);
    assert_eq!(m.recent_ops.front().map(String::as_str), Some("ann-idem:k44"));
    assert_eq!(m.recent_ops.back().map(String::as_str), Some("ann-idem:k299"));
    let (generation, used) = f.cat.publish_annotations(ann_ref("retry"), Some("k299")).await.unwrap();
    assert!(!used, "a retry inside the window must not publish a second batch");
    assert_eq!(generation, m.generation);
    assert_eq!(f.current().await.annotation_runs.len(), 300);
}

/// Two HTTP Range pins on one retired run: the object survives until BOTH are dropped.
#[tokio::test]
async fn retired_object_is_deleted_only_after_every_range_pin_drops() {
    let f = fixture().await;
    f.publish_run("r1").await;
    f.cat.publish_compaction(&["r1".into()], vec![]).await.unwrap();
    let (pin_a, key, _) = f.cat.pin_run_for_range("r1").expect("retired run pinnable in grace");
    let (pin_b, _, _) = f.cat.pin_run_for_range("r1").expect("second pin");
    assert_eq!(key, run_key("r1"));
    f.clock.advance_ms(GRACE_MS);

    f.cat.reclaim_drained_retired().await;
    assert!(f.exists(&key).await, "deleted while two range pins were live");
    drop(pin_a);
    f.cat.reclaim_drained_retired().await;
    assert!(f.exists(&key).await, "deleted while one range pin was still live");
    drop(pin_b);
    f.cat.reclaim_drained_retired().await;
    assert!(!f.exists(&key).await, "never deleted after the last range pin dropped");
}

/// First open on an empty bucket: the create PUT lands but its response is lost. The re-read shows
/// our own nonce, so open must succeed; a create that never landed must fail.
#[tokio::test]
async fn open_on_empty_bucket_adopts_its_own_lost_create_and_fails_otherwise() {
    let clock = Arc::new(FakeClock::new(T0));
    let store = Arc::new(HoldingStore::default());
    store.queue(CurrentPut::DropResponse);
    let io = io_over(&store);
    let cat = Catalog::open_with_clock(io.clone(), Duration::from_millis(GRACE_MS as u64), clock.clone()).await;
    let cat = cat.unwrap_or_else(|e| panic!("lost create response must be adopted: {e}"));
    assert_eq!(cat.pin().fence_nonce, current(&io).await.fence_nonce);

    let store = Arc::new(HoldingStore::default());
    store.queue(CurrentPut::Hold);
    let io = io_over(&store);
    let res = Catalog::open_with_clock(io, Duration::from_millis(GRACE_MS as u64), clock).await;
    assert!(res.is_err(), "a create that never landed must not open");
}

/// Failover open: the fencing PUT lands but its response is lost, so open must adopt it (our new
/// nonce is live). A fencing PUT that never landed must fail instead of adopting the old owner.
#[tokio::test]
async fn failover_open_adopts_its_own_lost_fence_and_fails_when_it_never_landed() {
    let f = fixture().await;
    let old_nonce = f.cat.pin().fence_nonce.clone();

    f.store.queue(CurrentPut::DropResponse);
    let b = Catalog::open_with_clock(f.io.clone(), Duration::from_millis(GRACE_MS as u64), f.clock.clone()).await;
    let b = b.unwrap_or_else(|e| panic!("lost fence response must be adopted: {e}"));
    let live = f.current().await;
    assert_ne!(live.fence_nonce, old_nonce);
    assert_eq!(b.pin().fence_nonce, live.fence_nonce);

    f.store.queue(CurrentPut::Hold);
    let res = Catalog::open_with_clock(f.io.clone(), Duration::from_millis(GRACE_MS as u64), f.clock.clone()).await;
    assert!(res.is_err(), "a fence that never landed must not open as the old owner");
    assert_eq!(f.current().await.fence_nonce, live.fence_nonce);
}

/// A reclaimed retired entry leaves `CURRENT.retired_runs` on the next CAS once exactly
/// `deletion_grace` has passed.
#[tokio::test]
async fn reclaimed_retired_entry_is_pruned_from_current_at_exactly_grace() {
    let f = fixture().await;
    f.publish_run("r1").await;
    f.cat.publish_compaction(&["r1".into()], vec![]).await.unwrap();
    assert_eq!(retired_ids(&f.current().await), vec!["r1".to_string()]);

    f.clock.advance_ms(GRACE_MS - 1);
    f.cat.reclaim_drained_retired().await;
    assert!(f.exists(&run_key("r1")).await, "reclaimed before grace elapsed");
    assert!(f.cat.lookup_run_for_range("r1").is_some());
    f.clock.advance_ms(1);
    f.cat.reclaim_drained_retired().await;
    assert!(!f.exists(&run_key("r1")).await);
    assert!(f.cat.lookup_run_for_range("r1").is_none(), "deleted run still offered for range reads");

    f.publish_run("r2").await;
    assert!(retired_ids(&f.current().await).is_empty(), "grace-expired reclaimed entry kept in CURRENT");
}

/// After a GDPR purge deletes a revoked run at once, `CURRENT` keeps its retired entry and its
/// revoked id for the rest of the grace window (replicas refuse it meanwhile), then drops both.
#[tokio::test]
async fn purged_revoked_run_stays_listed_in_current_until_grace_expires() {
    let f = fixture().await;
    f.publish_run("r1").await;
    let (_, keys) = f.cat.replace_runs_and_annotations(&["r1".into()], vec![], &[], vec![], None, true).await.unwrap();
    assert_eq!(f.cat.reclaim_revoked_immediately(&keys).await, (1, 0));
    assert!(!f.exists(&run_key("r1")).await);

    f.clock.advance_ms(10);
    f.publish_run("r2").await;
    let m = f.current().await;
    assert_eq!(retired_ids(&m), vec!["r1".to_string()], "in-grace purged entry pruned early");
    assert_eq!(m.revoked_run_ids, vec!["r1".to_string()]);

    // The next CAS re-tracks the persisted entry locally WITHOUT flooring its grace start at now
    // (it is revoked), so the sweep at exactly T0 + grace untracks it and the next CAS prunes it.
    f.clock.advance_ms(GRACE_MS - 10);
    f.cat.reclaim_drained_retired().await;
    f.publish_run("r3").await;
    let m = f.current().await;
    assert!(m.retired_runs.is_empty());
    assert!(m.revoked_run_ids.is_empty(), "revoked id kept after its retired entry was pruned");
}

/// `revoked_run_ids` is capped at 4096, dropping the oldest ids first.
#[tokio::test]
async fn revoked_run_ids_are_capped_at_4096_dropping_the_oldest() {
    let f = fixture().await;
    let (raw, etag) = f.io.get_with_etag(CURRENT).await.unwrap().unwrap();
    let mut m = decode_manifest(&raw).unwrap();
    for i in 0..4_100 {
        let id = format!("rv{i}");
        m.retired_runs.push(RetiredRunEntry {
            id: id.clone(),
            object_key: run_key(&id),
            parquet_http_len: 0,
            retired_at_gen: 1,
            retired_at_ms: T0,
        });
        m.revoked_run_ids.push(id);
    }
    f.io.put_if_match(CURRENT, &etag, encode_manifest(&m).unwrap()).await.unwrap();
    let b = open(&f.io, &f.clock).await;
    b.publish_wal(run_ref("w", T0), None, "d".into(), None).await.ok().unwrap();
    let m = f.current().await;
    assert_eq!(m.revoked_run_ids.len(), 4_096);
    assert_eq!(m.revoked_run_ids.first().map(String::as_str), Some("rv4"));
    assert_eq!(m.revoked_run_ids.last().map(String::as_str), Some("rv4099"));
}

/// A replica keeps a compacted-away run range-readable for exactly `deletion_grace`, then forgets it.
#[tokio::test]
async fn replica_serves_retired_run_metadata_for_exactly_the_grace_window() {
    let f = fixture().await;
    f.publish_run("x").await;
    let replica = Catalog::open_read_only_with_clock(f.io.clone(), Duration::from_millis(GRACE_MS as u64), f.clock.clone())
        .await
        .unwrap();
    assert!(replica.lookup_run_for_range("x").is_some());
    f.cat.publish_compaction(&["x".into()], vec![]).await.unwrap();
    assert!(replica.refresh_from_s3().await.unwrap());
    assert!(replica.lookup_run_for_range("x").is_some(), "replica dropped a run inside its grace window");

    f.clock.advance_ms(GRACE_MS - 1);
    f.publish_run("y").await;
    assert!(replica.refresh_from_s3().await.unwrap());
    assert!(replica.lookup_run_for_range("x").is_some(), "replica dropped a run 1 ms before grace ended");

    f.clock.advance_ms(1);
    f.publish_run("z").await;
    assert!(replica.refresh_from_s3().await.unwrap());
    assert!(replica.lookup_run_for_range("x").is_none(), "replica kept a run after grace ended");
}

/// Revoking one run refuses that run only: other live runs stay pinnable and are not revoked.
#[tokio::test]
async fn revoking_one_run_never_refuses_other_live_runs() {
    let f = fixture().await;
    f.publish_run("r1").await;
    f.publish_run("r2").await;
    assert!(!f.cat.is_run_revoked("r1"));
    f.cat.replace_runs_and_annotations(&["r1".into()], vec![], &[], vec![], None, true).await.unwrap();
    assert!(f.cat.is_run_revoked("r1"));
    assert!(!f.cat.is_run_revoked("r2"));
    assert!(f.cat.pin_live_run("r1").is_none());
    assert!(f.cat.pin_live_run("r2").is_some(), "live run refused because another run was revoked");
    assert!(f.cat.pin_run_for_range("r1").is_none(), "revoked run still range-readable");
    assert!(f.cat.pin_run_for_range("r2").is_some());
}

/// A retired run with no Parquet bytes to expose is never offered for HTTP Range reads.
#[tokio::test]
async fn retired_run_without_parquet_bytes_is_not_range_pinnable() {
    let f = fixture().await;
    let mut empty = run_ref("e", T0);
    empty.parquet = Extent { offset: 0, len: 0 };
    assert_eq!(empty.parquet_http_len(), 0);
    f.put_object(&run_key("e")).await;
    f.cat.publish_wal(empty, None, "d".into(), None).await.ok().unwrap();
    f.cat.publish_compaction(&["e".into()], vec![]).await.unwrap();
    assert!(f.cat.pin_run_for_range("e").is_none());
}

/// A replica can see a run vanish from `live_runs` with no `retired_runs` entry for it (the
/// writer already pruned the entry before this replica's next refresh). The replica still tracks
/// the run for its grace window, but one with no Parquet bytes is never offered for Range reads,
/// while one with bytes is.
#[tokio::test]
async fn run_vanishing_without_a_retired_entry_is_range_pinnable_only_with_parquet_bytes() {
    let f = fixture().await;
    let mut empty = run_ref("e", T0);
    empty.parquet = Extent { offset: 0, len: 0 };
    f.put_object(&run_key("e")).await;
    f.cat.publish_wal(empty, None, "d-e".into(), None).await.ok().unwrap();
    f.publish_run("full").await;
    let replica = Catalog::open_read_only_with_clock(f.io.clone(), Duration::from_millis(GRACE_MS as u64), f.clock.clone())
        .await
        .unwrap();
    assert!(replica.lookup_run_for_range("e").is_some_and(|(_, len)| len == 0));
    set_remote(&f, |m| {
        m.generation += 1;
        m.live_runs.clear();
        m.retired_runs.clear();
    })
    .await;
    assert!(replica.refresh_from_s3().await.unwrap());
    assert!(replica.pin_live_run("full").is_none());
    assert!(replica.lookup_run_for_range("full").is_some(), "vanished run with bytes not tracked");
    assert!(replica.lookup_run_for_range("e").is_none(), "vanished run with no Parquet bytes offered for Range reads");
}

/// A GDPR purge also deletes unrelated in-grace retired runs at once. When the next CAS re-tracks
/// such a (non-revoked) entry, its local grace restarts at that moment, so it stays protected and
/// listed in `CURRENT` for a full grace window from then, not from its original retirement.
#[tokio::test]
async fn retracked_purged_entry_restarts_its_grace_at_the_next_cas() {
    let f = fixture().await;
    f.publish_run("x").await;
    f.publish_run("r").await;
    f.cat.publish_compaction(&["x".into()], vec![]).await.unwrap();
    f.clock.advance_ms(100);
    let (_, keys) = f.cat.replace_runs_and_annotations(&["r".into()], vec![], &[], vec![], None, true).await.unwrap();
    assert_eq!(f.cat.reclaim_revoked_immediately(&keys).await, (2, 0), "purge deletes x and r");
    f.clock.advance_ms(100);
    f.publish_run("w1").await; // re-tracks x with local grace starting at T0 + 200

    f.clock.advance_ms(GRACE_MS - 200);
    f.cat.reclaim_drained_retired().await;
    f.publish_run("w2").await;
    assert!(retired_ids(&f.current().await).contains(&"x".to_string()), "re-tracked entry lost its floored grace");
}

/// The run a WAL publish adds carries the generation of the CAS that made it visible, and so does
/// a raw annotation batch: span dedup and annotation latest-wins order by these.
#[tokio::test]
async fn published_runs_and_annotation_batches_carry_their_commit_generation() {
    let f = fixture().await;
    f.publish_run("a").await;
    f.publish_run("b").await;
    let m = f.current().await;
    let gens: Vec<(String, u64)> = m.live_runs.iter().map(|r| (r.id.clone(), r.commit_gen)).collect();
    assert_eq!(gens, vec![("a".to_string(), 1), ("b".to_string(), 2)]);
    let (generation, _) = f.cat.publish_annotations(ann_ref("n"), None).await.unwrap();
    assert_eq!(generation, 3);
    assert_eq!(f.current().await.annotation_runs[0].commit_gen, Some(3));
}

/// Make `CURRENT` hold run `id` at `generation` (as if an earlier PUT of ours landed and the
/// owner moved on), optionally under another writer's nonce.
async fn land_run_remotely(f: &Fixture, id: &str, generation: u64, other_owner: bool) {
    let (raw, etag) = f.io.get_with_etag(CURRENT).await.unwrap().unwrap();
    let mut m = decode_manifest(&raw).unwrap();
    m.generation = generation;
    m.live_runs.push(run_ref(id, T0));
    if other_owner {
        m.fence_nonce = "other-writer".into();
    }
    f.io.put_if_match(CURRENT, &etag, encode_manifest(&m).unwrap()).await.unwrap();
}

/// When reconciliation proves the WAL run already committed, the receipt reports the generation of
/// the live `CURRENT` that proved it, for a 412 and for an ambiguous transport error alike.
#[tokio::test]
async fn reconciled_wal_receipt_reports_the_live_generation() {
    for (transport_error, other_owner) in [(false, false), (false, true), (true, false), (true, true)] {
        let f = fixture().await;
        land_run_remotely(&f, "r", 5, other_owner).await;
        if transport_error {
            f.store.queue(CurrentPut::Hold);
        }
        let res = f.cat.publish_wal(run_ref("r", T0), None, "d".into(), None).await;
        let res = res.ok().unwrap_or_else(|| panic!("committed run not acknowledged ({transport_error}, {other_owner})"));
        assert!(res.used_uploaded_run);
        assert_eq!(res.receipt.generation, 5, "transport_error={transport_error} other_owner={other_owner}");
        assert_eq!(f.cat.is_fenced_out(), other_owner);
    }
}

/// A WAL publish times out with its PUT still in flight; the PUT lands later. The next GC
/// ownership check must adopt that newer same-owner `CURRENT` and protect the run it added, or GC
/// would delete a live run's object as an orphan.
#[tokio::test]
async fn gc_ownership_check_adopts_a_late_landing_own_put_and_protects_its_run() {
    let f = fixture().await;
    f.put_object(&run_key("late")).await;
    f.store.queue(CurrentPut::Hold);
    assert!(f.cat.publish_wal(run_ref("late", T0), None, "d".into(), None).await.is_err());
    assert!(f.store.release_held().await.iter().all(|r| r.is_ok()));
    assert!(f.current().await.live_runs.iter().any(|r| r.id == "late"));

    let protected = f.cat.verify_ownership_for_gc().await.unwrap();
    assert!(protected.contains(&run_key("late")), "late-landing live run left unprotected from GC");
    assert!(f.cat.pin().live_runs.iter().any(|r| r.id == "late"), "view did not adopt the landed PUT");
}

/// Retention expiry drops runs strictly older than the cutoff, keeps one exactly at it, and
/// advances `CURRENT` by one generation, recording that generation on the retired entry.
#[tokio::test]
async fn expiry_drops_runs_strictly_older_than_cutoff_in_one_generation() {
    let f = fixture().await;
    for (id, arrival) in [("old", T0 - 1), ("edge", T0), ("new", T0 + 1)] {
        f.put_object(&run_key(id)).await;
        f.cat.publish_wal(run_ref(id, arrival), None, format!("d-{id}"), None).await.ok().unwrap();
    }
    let before = f.current().await.generation;
    assert_eq!(f.cat.expire_runs_older_than(T0).await.unwrap(), 1);
    let m = f.current().await;
    let live: Vec<&str> = m.live_runs.iter().map(|r| r.id.as_str()).collect();
    assert_eq!(live, vec!["edge", "new"]);
    assert_eq!(m.generation, before + 1);
    assert_eq!(m.retired_runs.len(), 1);
    assert_eq!((m.retired_runs[0].id.as_str(), m.retired_runs[0].retired_at_gen), ("old", before + 1));
}

/// Expiry whose `CURRENT` PUT times out without landing must report failure (the run stays live),
/// even when `recent_ops` already holds other op ids; one whose response was lost after it landed
/// reports success.
#[tokio::test]
async fn expiry_reconciles_by_its_own_op_id_only() {
    let f = fixture().await;
    f.cat.publish_annotations(ann_ref("a"), Some("other-op")).await.unwrap();
    f.publish_run("old").await;
    f.clock.advance_ms(10);

    f.store.queue(CurrentPut::Hold);
    assert!(f.cat.expire_runs_older_than(T0 + 5).await.is_err(), "unlanded expiry acknowledged");
    assert!(f.current().await.live_runs.iter().any(|r| r.id == "old"));
    assert!(f.cat.pin().live_runs.iter().any(|r| r.id == "old"));
    assert_eq!(f.store.held_count(), 1);
    // The held PUT is never delivered.

    f.store.queue(CurrentPut::DropResponse);
    assert_eq!(f.cat.expire_runs_older_than(T0 + 5).await.unwrap(), 1);
    assert!(f.current().await.live_runs.is_empty());
    assert!(f.cat.pin().live_runs.is_empty());
}

/// A `batch_id` already in `recent_receipts`: the same digest answers from the stored receipt
/// without adding the new run, a different digest is refused as definitely not published.
#[tokio::test]
async fn repeated_batch_id_answers_from_its_receipt_or_is_refused() {
    use crate::catalog::WalPublishError;
    let f = fixture().await;
    let first = f.cat.publish_wal(run_ref("r1", T0), Some("b".into()), "dg".into(), None).await.ok().unwrap();
    assert!(first.used_uploaded_run);
    let again = f.cat.publish_wal(run_ref("r2", T0), Some("b".into()), "dg".into(), None).await.ok().unwrap();
    assert!(!again.used_uploaded_run, "duplicate batch published a second run");
    assert_eq!((again.receipt.run_id.as_str(), again.receipt.generation), ("r1", first.receipt.generation));
    let clash = f.cat.publish_wal(run_ref("r3", T0), Some("b".into()), "other".into(), None).await;
    assert!(matches!(clash, Err(WalPublishError::ConfirmedNotPublished(_))));
    let live: Vec<String> = f.current().await.live_runs.iter().map(|r| r.id.clone()).collect();
    assert_eq!(live, vec!["r1".to_string()]);
}

/// `recent_receipts` keeps exactly the newest 1000 batch receipts.
#[tokio::test]
async fn recent_receipts_keep_exactly_the_newest_1000() {
    use crate::catalog::BatchReceipt;
    use crate::model::CommitReceipt;
    let f = fixture().await;
    let (raw, etag) = f.io.get_with_etag(CURRENT).await.unwrap().unwrap();
    let mut m = decode_manifest(&raw).unwrap();
    for i in 0..1_000 {
        let receipt = CommitReceipt { run_id: format!("old{i}"), generation: 0, spans_accepted: 1, object_bytes: 1 };
        m.recent_receipts.push_back(BatchReceipt { batch_id: format!("b{i}"), digest_hex: "d".into(), receipt });
    }
    f.io.put_if_match(CURRENT, &etag, encode_manifest(&m).unwrap()).await.unwrap();
    let b = open(&f.io, &f.clock).await;
    b.publish_wal(run_ref("new", T0), Some("fresh".into()), "d".into(), None).await.ok().unwrap();
    let m = f.current().await;
    assert_eq!(m.recent_receipts.len(), 1_000);
    assert_eq!(m.recent_receipts.front().map(|r| r.batch_id.as_str()), Some("b1"));
    assert_eq!(m.recent_receipts.back().map(|r| r.batch_id.as_str()), Some("fresh"));
}

/// Releasing a batch that never published does not write `CURRENT` when the feed horizon is
/// already at (or past) the newest stamp: the horizon only rises and no empty CAS is spent.
#[tokio::test]
async fn finish_feed_skips_the_cas_when_the_horizon_is_already_raised() {
    use crate::feed::FeedStamper;
    let f = fixture().await;
    let (s1, s2) = (Arc::new(FeedStamper::default()), Arc::new(FeedStamper::default()));
    let unpublished = s1.stamp(&f.cat, &mut []);
    let mut published = s2.stamp(&f.cat, &mut []);
    f.put_object(&run_key("r")).await;
    f.cat.publish_wal(run_ref("r", T0), None, "d".into(), Some(&mut published)).await.ok().unwrap();
    let before = f.current().await;
    assert_eq!(before.feed_safe_ms, Some(T0));

    f.cat.finish_feed(unpublished).await; // its stamp is T0 too
    let after = f.current().await;
    assert_eq!(after.generation, before.generation, "finish_feed spent a CAS with nothing to raise");
    assert_eq!(after.feed_safe_ms, Some(T0));
}

/// A blank idempotency key is no key: two batches sent with one both publish.
#[tokio::test]
async fn blank_idempotency_keys_never_dedupe_distinct_annotation_batches() {
    let f = fixture().await;
    assert!(f.cat.publish_annotations(ann_ref("a1"), Some("   ")).await.unwrap().1);
    assert!(f.cat.publish_annotations(ann_ref("a2"), Some("")).await.unwrap().1);
    assert!(f.cat.publish_annotations(ann_ref("a3"), Some(" \t ")).await.unwrap().1);
    assert_eq!(f.current().await.annotation_runs.len(), 3);
}

/// Put `CURRENT` into a state an annotation PUT of ours could have produced before a 412.
async fn set_remote(f: &Fixture, edit: impl FnOnce(&mut Manifest)) {
    let (raw, etag) = f.io.get_with_etag(CURRENT).await.unwrap().unwrap();
    let mut m = decode_manifest(&raw).unwrap();
    edit(&mut m);
    f.io.put_if_match(CURRENT, &etag, encode_manifest(&m).unwrap()).await.unwrap();
}

/// Annotation reconciliation after a 412 counts the batch as committed when EITHER its op id is in
/// `recent_ops` OR its batch is in `annotation_runs` (one may be gone: op ids age out, batches get
/// compacted), and reports whether the batch itself is still listed.
#[tokio::test]
async fn annotation_reconcile_accepts_either_proof_of_commit() {
    // Our batch landed and is listed: committed, and used.
    let f = fixture().await;
    set_remote(&f, |m| {
        m.generation = 4;
        m.recent_ops.push_back("ann-idem:k".into());
        m.annotation_runs.push(ann_ref("a"));
    })
    .await;
    assert_eq!(f.cat.publish_annotations(ann_ref("a"), Some("k")).await.unwrap(), (4, true));

    // Listed, but its op id aged out of `recent_ops`: committed once, never appended twice.
    let f = fixture().await;
    set_remote(&f, |m| {
        m.generation = 4;
        m.annotation_runs.push(ann_ref("a"));
    })
    .await;
    assert_eq!(f.cat.publish_annotations(ann_ref("a"), Some("k")).await.unwrap(), (4, true));
    assert_eq!(f.current().await.annotation_runs.len(), 1, "committed batch appended twice");

    // Op id recorded, batch already compacted away, and another writer took over since.
    let f = fixture().await;
    set_remote(&f, |m| {
        m.generation = 4;
        m.recent_ops.push_back("ann-idem:k".into());
        m.annotation_runs.push(ann_ref("compacted"));
        m.fence_nonce = "other-writer".into();
    })
    .await;
    assert_eq!(f.cat.publish_annotations(ann_ref("a"), Some("k")).await.unwrap(), (4, true));
    assert!(f.cat.is_fenced_out());
}

/// Annotation compaction puts its output where the first replaced batch was, so batches appended
/// concurrently after the inputs stay after the output.
#[tokio::test]
async fn rewritten_annotations_take_the_place_of_the_first_replaced_batch() {
    let f = fixture().await;
    for id in ["a1", "a2", "a3"] {
        f.cat.publish_annotations(ann_ref(id), None).await.unwrap();
    }
    f.cat.replace_runs_and_annotations(&[], vec![], &["a1".into(), "a2".into()], vec![ann_ref("c")], None, false)
        .await
        .unwrap();
    let order: Vec<String> = f.current().await.annotation_runs.iter().map(|a| a.id.clone()).collect();
    assert_eq!(order, vec!["c".to_string(), "a3".to_string()]);
}

/// A writer that has learned it is fenced out never deletes anything, in the GDPR purge or in the
/// regular reclaim sweep.
#[tokio::test]
async fn fenced_writer_gdpr_purge_deletes_nothing() {
    let f = fixture().await;
    f.publish_run("r1").await;
    f.cat.publish_compaction(&["r1".into()], vec![]).await.unwrap();
    let _b = open(&f.io, &f.clock).await;
    f.put_object(&run_key("w")).await;
    assert!(f.cat.publish_wal(run_ref("w", T0), None, "d".into(), None).await.is_err());
    assert!(f.cat.is_fenced_out());
    assert_eq!(f.cat.reclaim_revoked_immediately(&[run_key("r1")]).await, (0, 1));
    assert!(f.exists(&run_key("r1")).await, "fenced writer deleted an object");
    f.clock.advance_ms(GRACE_MS);
    f.cat.reclaim_drained_retired().await;
    assert!(f.exists(&run_key("r1")).await, "fenced writer reclaimed a retired object");
}

/// The GDPR purge waits for readers pinning a snapshot older than the delete, and for HTTP Range
/// pins on the object, then deletes as soon as they are gone.
#[tokio::test]
async fn gdpr_purge_waits_for_snapshot_readers_and_range_pins() {
    let f = fixture().await;
    f.publish_run("r1").await;
    let reader = f.cat.pin();
    let (_, keys) = f.cat.replace_runs_and_annotations(&["r1".into()], vec![], &[], vec![], None, true).await.unwrap();
    assert_eq!(f.cat.reclaim_revoked_immediately(&keys).await, (0, 1), "purged under a live reader");
    drop(reader);
    assert_eq!(f.cat.reclaim_revoked_immediately(&keys).await, (1, 0), "dropped reader still blocks the purge");
    assert!(!f.exists(&run_key("r1")).await);

    // An older compaction-retired run pinned for a range read survives the purge until unpinned.
    f.publish_run("x").await;
    f.publish_run("y").await;
    f.cat.publish_compaction(&["x".into()], vec![]).await.unwrap();
    let (pin, key, _) = f.cat.pin_run_for_range("x").unwrap();
    let (_, keys) = f.cat.replace_runs_and_annotations(&["y".into()], vec![], &[], vec![], None, true).await.unwrap();
    f.cat.reclaim_revoked_immediately(&keys).await;
    assert!(f.exists(&key).await, "range-pinned object deleted by the purge");
    drop(pin);
    assert_eq!(f.cat.reclaim_revoked_immediately(&keys).await.1, 0);
    assert!(!f.exists(&key).await);
    assert!(!f.exists(&run_key("y")).await);
}

/// Reclaiming one retired batch keeps every other batch tracked, including an annotation-only
/// batch (keys but no range-readable runs) still inside its grace window.
#[tokio::test]
async fn reclaiming_one_batch_keeps_tracking_a_later_annotation_batch() {
    let f = fixture().await;
    f.publish_run("r").await;
    for id in ["a1", "a2"] {
        f.put_object(&ann_ref(id).object_key).await;
        f.cat.publish_annotations(ann_ref(id), None).await.unwrap();
    }
    f.cat.publish_compaction(&["r".into()], vec![]).await.unwrap();
    f.clock.advance_ms(GRACE_MS / 2);
    f.cat.replace_runs_and_annotations(&[], vec![], &["a1".into(), "a2".into()], vec![ann_ref("c")], None, false)
        .await
        .unwrap();

    f.clock.advance_ms(GRACE_MS / 2);
    f.cat.reclaim_drained_retired().await;
    assert!(!f.exists(&run_key("r")).await);
    assert!(f.exists(&ann_ref("a1").object_key).await, "annotation batch reclaimed before its grace");
    f.clock.advance_ms(GRACE_MS / 2);
    f.cat.reclaim_drained_retired().await;
    assert!(!f.exists(&ann_ref("a1").object_key).await, "retired annotation object leaked");
    assert!(!f.exists(&ann_ref("a2").object_key).await, "retired annotation object leaked");
}

/// Releasing a stamped batch that never published raises `feed_safe_ms` with one CAS that advances
/// the generation by exactly one; after a 412 caused by our own earlier (same-owner) PUT it adopts
/// the newer `CURRENT` and retries.
#[tokio::test]
async fn finish_feed_raises_the_horizon_in_one_generation_even_after_a_412() {
    use crate::feed::FeedStamper;
    for moved in [false, true] {
        let f = fixture().await;
        let stamper = Arc::new(FeedStamper::default());
        let ticket = stamper.stamp(&f.cat, &mut []);
        if moved {
            set_remote(&f, |m| m.generation += 1).await;
        }
        let before = f.current().await.generation;
        f.cat.finish_feed(ticket).await;
        let m = f.current().await;
        assert_eq!(m.feed_safe_ms, Some(T0), "horizon not raised (moved={moved})");
        assert_eq!(m.generation, before + 1);
        assert_eq!(f.cat.pin().generation, m.generation);
    }
}

/// Zero-output compaction (dedup dropped every row) proves a lost or 412 CAS landed only by its
/// own op id AND every input having left `live_runs`.
#[tokio::test]
async fn zero_output_compaction_reconciles_by_its_op_id_and_its_inputs_leaving() {
    // Not landed, while `recent_ops` holds another op id: failure, input still live.
    let f = fixture().await;
    f.cat.publish_annotations(ann_ref("a"), Some("other-op")).await.unwrap();
    f.publish_run("x").await;
    f.publish_run("y").await;
    f.store.queue(CurrentPut::Hold);
    assert!(f.cat.publish_compaction(&["x".into()], vec![]).await.is_err(), "unlanded compaction acknowledged");
    assert!(f.cat.pin().live_runs.iter().any(|r| r.id == "x"));

    // Landed, response lost, another run still live: success.
    let f = fixture().await;
    f.publish_run("x").await;
    f.publish_run("y").await;
    f.store.queue(CurrentPut::DropResponse);
    f.cat.publish_compaction(&["x".into()], vec![]).await.unwrap();
    let live: Vec<String> = f.cat.pin().live_runs.iter().map(|r| r.id.clone()).collect();
    assert_eq!(live, vec!["y".to_string()]);

    // The input left `CURRENT` some other way (no op id of ours): not our commit, so it fails.
    let f = fixture().await;
    f.publish_run("x").await;
    f.publish_run("y").await;
    set_remote(&f, |m| {
        m.generation += 1;
        m.live_runs.retain(|r| r.id != "x");
    })
    .await;
    assert!(f.cat.publish_compaction(&["x".into()], vec![]).await.is_err(), "foreign removal taken as our commit");
}

/// The GDPR purge also deletes older compaction-retired objects; once deleted, such a run is no
/// longer offered for range reads. A retired annotation batch that readers still pin stays tracked
/// through a purge that deletes something else, and is reclaimed after they drop.
#[tokio::test]
async fn gdpr_purge_forgets_deleted_runs_and_keeps_tracking_pinned_batches() {
    let f = fixture().await;
    f.publish_run("x").await;
    f.publish_run("r").await;
    f.cat.publish_compaction(&["x".into()], vec![]).await.unwrap();
    let reader = f.cat.pin(); // drains `x`, but not anything retired after it
    for id in ["a1", "a2"] {
        f.put_object(&ann_ref(id).object_key).await;
        f.cat.publish_annotations(ann_ref(id), None).await.unwrap();
    }
    f.cat.replace_runs_and_annotations(&[], vec![], &["a1".into(), "a2".into()], vec![ann_ref("c")], None, false)
        .await
        .unwrap();
    let (_, keys) = f.cat.replace_runs_and_annotations(&["r".into()], vec![], &[], vec![], None, true).await.unwrap();
    f.cat.reclaim_revoked_immediately(&keys).await;
    assert!(!f.exists(&run_key("x")).await, "drained compaction-retired run not purged");
    assert!(f.cat.pin_run_for_range("x").is_none(), "purged run still offered for range reads");
    assert!(f.exists(&ann_ref("a1").object_key).await, "pinned batch deleted");

    drop(reader);
    f.clock.advance_ms(GRACE_MS);
    f.cat.reclaim_drained_retired().await;
    assert!(!f.exists(&ann_ref("a1").object_key).await, "retired annotation batch leaked after the purge");
    assert!(!f.exists(&run_key("r")).await);
}
