//! Regression tests for the replica deletion grace timer when a retiring `CURRENT` PUT is delayed.
//!
//! The bug (seeded DST seed 1150): a writer stamps `retired_at_ms` on compacted-away runs BEFORE it
//! sends the `CURRENT` PUT. If that PUT sits in flight longer than `deletion_grace` (30s) and then
//! lands, the writer that adopts it (the same writer via a 412, or a failover writer via `open`)
//! used to copy the stale stamp into its local grace timer. `reclaim_drained_retired` then saw the
//! grace as already elapsed and deleted the runs at once, so a read-only replica still on the
//! previous generation got 404s. The fix floors a writer's local grace start at the moment it
//! first tracks the persisted entry.
//!
//! All tests share one fake clock so grace windows are exact and no test sleeps.

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

use object_store::path::Path as ObjPath;
use object_store::ObjectStore;

use crate::catalog::{Clock, SystemClock};
use crate::engine::{Config, Kura};
use crate::gdpr_delete_tests::{span, CurrentPut, HoldingStore, PREFIX};
use crate::model::{DeleteRequest, SpanBatch, TraceId};

const GRACE_MS: i64 = 30_000;

struct FakeClock(AtomicI64);

impl FakeClock {
    fn advance(&self, ms: i64) {
        self.0.fetch_add(ms, Ordering::SeqCst);
    }
}

impl Clock for FakeClock {
    fn now_ms(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }
}

fn config(read_only: bool) -> Config {
    let mut cfg = Config::default();
    cfg.s3.prefix = PREFIX.into();
    cfg.cache_max_bytes = 8 * 1024 * 1024;
    cfg.auto_compact_wal_runs = 0;
    cfg.read_only = read_only;
    cfg.replica_poll_ms = 600_000;
    cfg.orphan_gc_grace_secs = 0;
    cfg.retired_deletion_grace_secs = (GRACE_MS / 1_000) as u64;
    cfg
}

async fn open(store: &Arc<HoldingStore>, clock: &Arc<FakeClock>, read_only: bool) -> Kura {
    Kura::open_with_store_and_clock(config(read_only), store.clone(), clock.clone())
        .await
        .unwrap()
}

fn new_clock() -> Arc<FakeClock> {
    Arc::new(FakeClock(AtomicI64::new(SystemClock.now_ms())))
}

async fn exists(store: &HoldingStore, key: &str) -> bool {
    store.inner.head(&ObjPath::from(key)).await.is_ok()
}

async fn ingest_trace(kura: &Kura, trace: u128) {
    let batch = SpanBatch { batch_id: Some(format!("t{trace}")), spans: vec![span(trace, trace)] };
    kura.ingest(batch).await.unwrap();
}

/// The replica (still on the pre-compaction generation) can read both WAL traces.
async fn assert_replica_reads_both(replica: &Kura, when: &str) {
    for trace in [1, 2] {
        let res = replica.query_trace_detail(TraceId(trace)).await;
        assert!(
            matches!(&res, Ok(spans) if spans.len() == 1),
            "replica lost live trace {trace} {when}: {res:?}"
        );
    }
}

/// Writer A ingests 2 WAL runs, a replica polls at `t0`, then A's compaction `CURRENT` PUT (stamped
/// `retired_at_ms = t0`) is held in flight for 35s and finally lands on S3 at `t0 + 35s`.
/// Returns `(writer_a, replica, wal_keys)`.
async fn compaction_put_lands_after_grace(
    store: &Arc<HoldingStore>,
    clock: &Arc<FakeClock>,
) -> (Kura, Kura, Vec<String>) {
    let a = open(store, clock, false).await;
    ingest_trace(&a, 1).await;
    ingest_trace(&a, 2).await;
    let wal_keys: Vec<String> =
        a.pin_manifest().live_runs.iter().map(|r| r.object_key.clone()).collect();
    assert_eq!(wal_keys.len(), 2);

    let replica = open(store, clock, true).await;
    assert_eq!(replica.pin_manifest().live_runs.len(), 2);

    store.queue(CurrentPut::Hold);
    assert!(a.compact_all().await.is_err(), "held compaction PUT must surface as an error");
    assert_eq!(store.held_count(), 1);
    assert_eq!(a.pin_manifest().live_runs.len(), 2, "A must not adopt an unconfirmed compaction");

    clock.advance(35_000);
    for res in store.release_held().await {
        assert!(res.is_ok(), "delayed compaction PUT must land on S3: {res:?}");
    }
    (a, replica, wal_keys)
}

#[tokio::test]
async fn delayed_compaction_put_past_grace_keeps_full_grace_after_adoption() {
    let store = Arc::new(HoldingStore::default());
    let clock = new_clock();
    let (a, replica, wal_keys) = compaction_put_lands_after_grace(&store, &clock).await;
    let wal_ids: Vec<String> =
        replica.pin_manifest().live_runs.iter().map(|r| r.id.clone()).collect();

    // A's next ingest gets 412, adopts the delayed compaction generation, and retries.
    ingest_trace(&a, 3).await;
    assert!(a.pin_manifest().live_runs.iter().all(|r| !wal_keys.contains(&r.object_key)));
    a.reclaim_retired_now().await;
    a.gc_and_retention().await.unwrap();
    assert_replica_reads_both(&replica, "right after A adopted the delayed compaction").await;
    for key in &wal_keys {
        assert!(exists(&store, key).await, "retired WAL {key} deleted with zero grace");
    }

    // Replica refreshes onto the delayed compaction, then refreshes a SECOND time after another
    // ingest: Range reads for the retired WAL IDs must stay served across both refreshes.
    assert!(replica.refresh_replica().await.unwrap());
    ingest_trace(&a, 4).await;
    assert!(replica.refresh_replica().await.unwrap());
    for id in &wal_ids {
        assert!(replica.run_object_size(id).is_some(), "replica evicted retired Range metadata for {id}");
        assert!(
            replica.read_run_range(id, 0, 16).await.unwrap().is_some(),
            "replica 404ed retired Range read for {id} inside grace window"
        );
    }

    // One second before grace ends (measured from adoption at t0 + 35s): still protected.
    clock.advance(GRACE_MS - 1_000);
    ingest_trace(&a, 5).await;
    a.reclaim_retired_now().await;
    a.gc_and_retention().await.unwrap();
    for key in &wal_keys {
        assert!(exists(&store, key).await, "retired WAL {key} deleted before grace elapsed");
    }
    for id in &wal_ids {
        assert!(
            replica.read_run_range(id, 0, 16).await.unwrap().is_some(),
            "replica 404ed retired Range read for {id} one second before grace elapsed"
        );
    }
    assert!(
        a.pin_manifest().retired_runs.iter().any(|e| wal_keys.contains(&e.object_key)),
        "CURRENT.retired_runs must keep in-grace entries for failover writers"
    );

    // Past grace from adoption (t0 + 66s): reclaim deletes both WAL runs cleanly.
    clock.advance(2_000);
    a.reclaim_retired_now().await;
    for key in &wal_keys {
        assert!(!exists(&store, key).await, "retired WAL {key} must be reclaimed after grace");
    }
}

#[tokio::test]
async fn failover_after_delayed_compaction_put_keeps_full_grace() {
    let store = Arc::new(HoldingStore::default());
    let clock = new_clock();
    let (a, replica, wal_keys) = compaction_put_lands_after_grace(&store, &clock).await;
    drop(a);

    // Writer B takes over at t0 + 35s, inheriting `retired_runs` stamped with the stale t0.
    let b = open(&store, &clock, false).await;
    b.gc_and_retention().await.unwrap();
    b.reclaim_retired_now().await;
    assert_replica_reads_both(&replica, "right after failover").await;
    for key in &wal_keys {
        assert!(exists(&store, key).await, "failover writer deleted {key} with zero grace");
    }

    clock.advance(GRACE_MS - 1_000);
    b.gc_and_retention().await.unwrap();
    b.reclaim_retired_now().await;
    for key in &wal_keys {
        assert!(exists(&store, key).await, "failover writer deleted {key} before grace elapsed");
    }
    assert_replica_reads_both(&replica, "one second before grace ends").await;

    clock.advance(2_000);
    b.reclaim_retired_now().await;
    for key in &wal_keys {
        assert!(!exists(&store, key).await, "retired WAL {key} must be reclaimed after grace");
    }
}

fn delete_trace(trace: u128) -> DeleteRequest {
    DeleteRequest { trace_id: Some(TraceId(trace).to_ulid_string()), ..Default::default() }
}

#[tokio::test]
async fn gdpr_purge_is_not_delayed_by_grace_floor() {
    let store = Arc::new(HoldingStore::default());
    let clock = new_clock();
    let a = open(&store, &clock, false).await;
    ingest_trace(&a, 50).await;
    let x_key = a.pin_manifest().live_runs[0].object_key.clone();
    ingest_trace(&a, 51).await;
    let live = a.pin_manifest();
    let y_key = live.live_runs.iter().find(|r| r.object_key != x_key).unwrap().object_key.clone();
    drop(live);

    // A reader pin keeps erased trace X on disk past the delete ack (revoked, pending purge).
    let pin = a.pin_manifest();
    let del_x = a.delete_data(&delete_trace(50)).await.unwrap();
    assert_eq!(del_x.spans_deleted, 1);
    assert!(!del_x.purged_immediately);
    assert!(exists(&store, &x_key).await);
    drop(pin);
    drop(a);

    // Failover B floors X's inherited grace timer at its open time, yet the next GDPR delete
    // still purges every revoked/retired object at once, with the clock nowhere near grace.
    clock.advance(1_000);
    let b = open(&store, &clock, false).await;
    let del_y = b.delete_data(&delete_trace(51)).await.unwrap();
    assert_eq!(del_y.spans_deleted, 1);
    assert!(del_y.purged_immediately, "GDPR purge must not wait for deletion grace: {del_y:?}");
    assert!(!exists(&store, &y_key).await, "erased trace Y must be physically purged at once");
    assert!(!exists(&store, &x_key).await, "inherited erased trace X must be purged at once");
}

#[tokio::test]
async fn failover_reclaims_inherited_revoked_run_via_gc_without_second_delete() {
    let store = Arc::new(HoldingStore::default());
    let clock = new_clock();
    let a = open(&store, &clock, false).await;
    ingest_trace(&a, 60).await;
    let x_key = a.pin_manifest().live_runs[0].object_key.clone();

    // Pin keeps the revoked run on disk past the delete ack.
    let pin = a.pin_manifest();
    let del = a.delete_data(&delete_trace(60)).await.unwrap();
    assert_eq!(del.spans_deleted, 1);
    assert!(!del.purged_immediately);
    assert!(exists(&store, &x_key).await);
    drop(pin);
    drop(a);

    // After the persisted grace window has already elapsed, Writer B takes over and runs a
    // normal GC/reclaim sweep (no second delete): the revoked run must be purged immediately.
    clock.advance(GRACE_MS + 1_000);
    let b = open(&store, &clock, false).await;
    b.gc_and_retention().await.unwrap();
    assert!(
        !exists(&store, &x_key).await,
        "failover must not restart grace timer for an already-revoked GDPR run"
    );
}
