//! Seeded fault-injection workloads for the manifest paths added after the first DST suite:
//! annotation batches (with idempotent retries), annotation compaction, GDPR delete with
//! immediate revocation + reclaim, and content-aware retention rewrites, all running on the real
//! `Kura` + `Catalog` code over `FaultyCasStore` (dropped responses after commit, delayed
//! conditional PUTs, transient 503s), writer failover, stale-writer attacks and a lagging replica.
//!
//!   `CARGO_BUILD_JOBS=6 cargo test --manifest-path kura-engine/Cargo.toml --locked dst_workload`
//!   `KURA_DST_SEED=42 cargo test --manifest-path kura-engine/Cargo.toml --locked dst_workload -- --nocapture`
//!
//! Invariants mirror `formal/KuraManifestProtocol.tla`, including the GDPR revocation exception:
//! objects deleted by `reclaim_revoked_immediately` inside a `delete_data` call may vanish before
//! the replica grace window ends; everything else must not.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use crate::catalog::{Clock, Manifest};
use crate::dst::{dst_config, make_dst_span, DetRng, FakeClock, FaultyCasStore, GRACE_MS};
use crate::engine::Kura;
use crate::model::{AnnotationInput, DeleteRequest, RetentionRequest, SpanBatch, TraceId};

const DAY_MS: i64 = 86_400_000;

/// What the clients were told, used to decide what must (and must not) be readable.
#[derive(Default)]
struct Oracle {
    /// trace -> (first arrival ms, acknowledged span count)
    traces: BTreeMap<u128, (i64, usize)>,
    /// Traces that also received spans from an ingest whose outcome was uncertain.
    maybe_extra: BTreeSet<u128>,
    /// Traces erased by an acknowledged GDPR delete: must never be readable again.
    deleted: BTreeSet<u128>,
    /// Traces a failed GDPR delete may or may not have erased (its CAS can still land).
    maybe_deleted: BTreeSet<u128>,
    /// Acknowledged annotation batches: batch number -> annotated trace.
    acked_anns: BTreeMap<u64, u128>,
    /// Annotation batches whose publish failed and may be retried with the same key.
    pending_anns: BTreeMap<u64, u128>,
    /// Traces a committed content-retention rewrite may have expired: older than its cutoff and
    /// not protected by an acknowledged annotation (`keep_annotated: true`) when it ran.
    retention_committed: BTreeSet<u128>,
    /// The same for a retention call by the active writer that returned an error: its rewrite CAS
    /// may still land later (lost response or delayed PUT), so those traces may vanish too.
    retention_uncertain: BTreeSet<u128>,
    /// Every object key ever referenced by an observed `CURRENT` (live, annotation, retired).
    ever_referenced: BTreeSet<String>,
    /// Objects deleted inside a `delete_data` call (immediate GDPR reclaim, grace skipped).
    gdpr_licensed: BTreeSet<String>,
    /// Every run id an observed `CURRENT` has listed in `revoked_run_ids`.
    ever_revoked: BTreeSet<String>,
}

fn annotation_input(batch: u64, trace: u128) -> Vec<AnnotationInput> {
    vec![AnnotationInput {
        trace_id: Some(TraceId(trace).to_ulid_string()),
        key: format!("eval-{batch}"),
        score: Some(0.25),
        source: "evaluator".into(),
        idempotency_key: Some(format!("idem-{batch}")),
        ..Default::default()
    }]
}

async fn all_keys(store: &FaultyCasStore) -> BTreeSet<String> {
    let mut keys = store.keys_under("runs").await;
    keys.extend(store.keys_under("annotations").await);
    keys
}

fn manifest_keys(m: &Manifest) -> impl Iterator<Item = &String> {
    m.live_runs
        .iter()
        .map(|r| &r.object_key)
        .chain(m.annotation_runs.iter().map(|a| &a.object_key))
}

/// GDPR delete of `trace` on `writer`, recording which objects the call itself deleted.
async fn gdpr_delete(writer: &Kura, store: &FaultyCasStore, oracle: &mut Oracle, trace: u128) -> bool {
    let before = all_keys(store).await;
    let res = writer
        .delete_data(&DeleteRequest {
            trace_id: Some(TraceId(trace).to_ulid_string()),
            ..Default::default()
        })
        .await;
    let after = all_keys(store).await;
    oracle.gdpr_licensed.extend(before.difference(&after).cloned());
    if res.is_ok() {
        oracle.deleted.insert(trace);
    } else {
        oracle.maybe_deleted.insert(trace);
    }
    res.is_ok()
}

const RETENTION: RetentionRequest =
    RetentionRequest { retention_days: 1, keep_errors: false, keep_annotated: true };

/// Content-aware retention on the ACTIVE writer. Only traces older than the cutoff and with no
/// acknowledged, still-live annotation may be expired (`keep_annotated: true`); every other trace
/// stays under the lost-write check. A stale writer must never call this: it would widen the set.
async fn retention(writer: &Kura, clock: &FakeClock, oracle: &mut Oracle) {
    let cutoff_ms = clock.now_ms() - DAY_MS;
    let annotated: BTreeSet<u128> = oracle
        .acked_anns
        .values()
        .filter(|t| !oracle.deleted.contains(t) && !oracle.maybe_deleted.contains(t))
        .copied()
        .collect();
    let eligible = oracle
        .traces
        .iter()
        .filter(|(t, (arrival, _))| *arrival < cutoff_ms && !annotated.contains(t))
        .map(|(&t, _)| t);
    match writer.apply_retention(&RETENTION).await {
        Ok(_) => oracle.retention_committed.extend(eligible),
        Err(_) => oracle.retention_uncertain.extend(eligible),
    }
}

/// After an acknowledged GDPR delete: the replica's old view keeps serving objects that still exist,
/// and once it polls the new generation it refuses every revoked run id while every run in its live
/// view is readable again (ReplicaRecoversAfterRevocation, checked with real Range reads).
async fn check_replica_revocation(
    ctx: &str,
    store: &FaultyCasStore,
    replica: &Kura,
    before: &Manifest,
    oracle: &Oracle,
) {
    let (cur, _) = store.read_current_manifest().await.expect("CURRENT missing");
    let keys = all_keys(store).await;
    for r in &before.live_runs {
        let got = replica.read_run_range(&r.id, 0, r.parquet_http_len().min(16)).await;
        if keys.contains(&r.object_key) {
            assert!(matches!(got, Ok(Some(_))), "{ctx} lagging replica lost readable run {}: {got:?}", r.id);
        } else {
            // The GDPR exception covers every object reclaim_revoked_immediately deleted, revoked
            // or not: it deletes all locally retired keys (catalog.rs:1736-1745), so seed 3 sees a
            // never-revoked run vanish from under a lagging replica here.
            assert!(
                oracle.gdpr_licensed.contains(&r.object_key),
                "{ctx} lagging replica run {} deleted outside the GDPR exception (ever revoked: {})",
                r.id,
                oracle.ever_revoked.contains(&r.id)
            );
        }
    }
    store.clear_faults();
    replica.refresh_replica().await.unwrap_or_else(|e| panic!("{ctx} replica refresh failed: {e}"));
    store.set_fault_rates(180, 120, 100, 80);
    let rep = replica.pin_manifest();
    assert_eq!(rep.generation, cur.generation, "{ctx} replica did not reach the GDPR generation");
    for id in &cur.revoked_run_ids {
        assert!(replica.run_object_size(id).is_none(), "{ctx} replica still sizes revoked run {id}");
        let got = replica.read_run_range(id, 0, 16).await;
        assert!(matches!(got, Ok(None)), "{ctx} replica served revoked run {id}: {got:?}");
    }
    for r in &rep.live_runs {
        assert!(replica.run_object_size(&r.id).is_some(), "{ctx} replica cannot size live run {}", r.id);
        let got = replica.read_run_range(&r.id, 0, r.parquet_http_len().min(16)).await;
        assert!(matches!(got, Ok(Some(_))), "{ctx} replica range read failed after refresh for {}: {got:?}", r.id);
    }
}

#[allow(clippy::too_many_arguments)]
async fn assert_workload_invariants(
    seed: u64,
    step: usize,
    store: &FaultyCasStore,
    clock: &FakeClock,
    active: &Kura,
    pins: &[Arc<Manifest>],
    replica: &Kura,
    oracle: &mut Oracle,
    check_reads: bool,
) {
    let ctx = format!("[workload seed={seed} step={step}]");
    let (bad_puts, bad_dels) = store.audit_violations();
    assert!(bad_puts.is_empty(), "{ctx} fenced/ro actor mutated CURRENT: {bad_puts:?}");
    for (actor, key) in &bad_dels {
        // A stale writer may delete its own never-published upload (idempotent-retry cleanup);
        // it must never delete anything a CURRENT manifest has referenced.
        assert!(
            !oracle.ever_referenced.contains(key),
            "{ctx} fenced/ro actor {actor} deleted referenced object {key}"
        );
    }

    let keys = all_keys(store).await;
    let (cur, _) = store.read_current_manifest().await.expect("CURRENT missing");
    for k in manifest_keys(&cur) {
        assert!(keys.contains(k), "{ctx} DANGLING CURRENT REF (run or annotation): {k}");
    }
    for snap in pins {
        for k in manifest_keys(snap) {
            assert!(keys.contains(k), "{ctx} OWNER-PINNED OBJECT DELETED gen={}: {k}", snap.generation);
        }
    }
    let now_ms = clock.now_ms();
    for e in &cur.retired_runs {
        if now_ms.saturating_sub(e.retired_at_ms) < GRACE_MS {
            assert!(
                keys.contains(&e.object_key) || oracle.gdpr_licensed.contains(&e.object_key),
                "{ctx} IN-GRACE RETIRED OBJECT DELETED outside the GDPR exception: {}",
                e.object_key
            );
        }
    }
    let rep = replica.pin_manifest();
    for k in manifest_keys(&rep) {
        assert!(
            keys.contains(k) || oracle.gdpr_licensed.contains(k),
            "{ctx} REPLICA OBJECT DELETED outside the GDPR exception gen={}: {k}",
            rep.generation
        );
    }
    for r in &rep.live_runs {
        if !oracle.gdpr_licensed.contains(&r.object_key) {
            let got = replica.read_run_range(&r.id, 0, r.parquet_http_len().min(16)).await;
            assert!(matches!(got, Ok(Some(_))), "{ctx} replica range read failed for {}: {got:?}", r.id);
        }
    }

    oracle.ever_revoked.extend(cur.revoked_run_ids.iter().cloned());
    oracle.ever_referenced.extend(manifest_keys(&cur).cloned());
    oracle.ever_referenced.extend(cur.retired_runs.iter().map(|e| e.object_key.clone()));
    if !check_reads {
        return;
    }

    // NoLostCommittedWrites (minus retention-eligible and GDPR-touched traces).
    for (&tid, &(_, expected)) in &oracle.traces {
        if oracle.retention_committed.contains(&tid)
            || oracle.retention_uncertain.contains(&tid)
            || oracle.deleted.contains(&tid)
            || oracle.maybe_deleted.contains(&tid)
        {
            continue;
        }
        let n = active.query_trace(TraceId(tid)).await.unwrap().len();
        if oracle.maybe_extra.contains(&tid) {
            assert!(n >= expected, "{ctx} LOST COMMITTED WRITE trace {tid}: {n} < {expected}");
        } else {
            assert_eq!(n, expected, "{ctx} LOST COMMITTED WRITE trace {tid}");
        }
    }
    // NoResurrectedDeletedData: erased spans and their annotations never come back.
    for &tid in &oracle.deleted {
        let spans = active.query_trace(TraceId(tid)).await.unwrap();
        assert!(spans.is_empty(), "{ctx} RESURRECTED GDPR-DELETED SPANS trace {tid}");
        let tid_s = TraceId(tid).to_ulid_string();
        let anns = active.list_annotations(Some(&tid_s), None, None).await.unwrap();
        assert!(anns.is_empty(), "{ctx} RESURRECTED GDPR-DELETED ANNOTATIONS trace {tid}");
    }
    // NoLostCommittedAnnotations + AnnotationPublishedAtMostOnce.
    // Check raw `.kannot` objects directly for at-most-once publication because `list_annotations`
    // collapses duplicate effective `(target, key, source)` entries.
    let all = active.list_annotations(None, None, None).await.unwrap();
    for (&batch, &tid) in &oracle.acked_anns {
        if oracle.deleted.contains(&tid) || oracle.maybe_deleted.contains(&tid) {
            continue;
        }
        let key = format!("eval-{batch}");
        let n = all.iter().filter(|a| a.key == key).count();
        assert!(n >= 1, "{ctx} LOST COMMITTED ANNOTATION batch {batch}");
    }
    let mut raw_anns = Vec::new();
    for ann_ref in &cur.annotation_runs {
        let bytes = store.read_raw_bytes(&ann_ref.object_key).await;
        let (batch_anns, _) = crate::annotation_order::decode_annotations_zstd(&bytes).unwrap();
        raw_anns.extend(batch_anns);
    }
    for batch in oracle.acked_anns.keys().chain(oracle.pending_anns.keys()) {
        let key = format!("eval-{batch}");
        let n = raw_anns.iter().filter(|a| a.key == key).count();
        assert!(n <= 1, "{ctx} ANNOTATION BATCH {batch} PUBLISHED {n} TIMES");
    }
}

async fn run_workload(seed: u64) {
    run_workload_with(seed, 0).await;
}

/// The workload; `conflict_permille > 0` also answers that share of conditional PUTs with 409.
pub(crate) async fn run_workload_with(seed: u64, conflict_permille: u16) {
    let mut rng = DetRng::new(seed ^ 0x5eed_0a77);
    let store = FaultyCasStore::new(seed ^ 0x0bad_cafe);
    let base_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
        + 2_000;
    let clock = Arc::new(FakeClock::new(base_ms));
    let open = |name: &str, ro: bool| {
        Kura::open_with_store_and_clock(dst_config(ro, None), store.for_actor(name), clock.clone())
    };
    let mut writers: Vec<(String, Kura)> = vec![("A".into(), open("A", false).await.unwrap())];
    store.mark_actor_read_only("replica");
    let replica = open("replica", true).await.unwrap();
    let mut active = 0usize;
    let mut pins: Vec<Arc<Manifest>> = Vec::new();
    let mut oracle = Oracle::default();
    let mut next_trace: u128 = 500_000 + u128::from(seed) * 1_000;
    let mut next_span: u128 = 5_000_000 + u128::from(seed) * 10_000;
    let mut pii_trace = next_trace;
    next_trace += 1;
    let mut next_batch: u64 = 0;
    store.set_fault_rates(180, 120, 100, 80);
    store.set_conflict_permille(conflict_permille);

    for step in 0..50usize {
        let op = rng.u8_below(100);
        let w = &writers[active].1;
        match op {
            0..=24 => {
                let (tid, now) = (next_trace, clock.now_ms());
                next_trace += 1;
                let mut spans = vec![make_dst_span(tid, next_span, now, "wl")];
                let with_pii = rng.next_bool();
                if with_pii {
                    spans.push(make_dst_span(pii_trace, next_span + 1, now, "pii"));
                }
                next_span += 2;
                let batch = SpanBatch { batch_id: Some(format!("wl-{seed}-{step}")), spans };
                let touched: Vec<u128> = if with_pii { vec![tid, pii_trace] } else { vec![tid] };
                match w.ingest(batch).await {
                    Ok(r) if r.spans_accepted > 0 => {
                        for t in touched {
                            let e = oracle.traces.entry(t).or_insert((now, 0));
                            e.1 += 1;
                        }
                    }
                    _ => oracle.maybe_extra.extend(touched),
                }
            }
            25..=37 => {
                let retry = oracle
                    .pending_anns
                    .iter()
                    .find(|(_, t)| !oracle.deleted.contains(t) && !oracle.maybe_deleted.contains(t))
                    .map(|(&b, &t)| (b, t));
                let (batch, tid) = match retry {
                    Some(bt) if rng.next_bool() => bt,
                    _ => {
                        next_batch += 1;
                        let known: Vec<u128> = oracle.traces.keys().copied().collect();
                        let tid = if known.is_empty() || rng.next_bool() {
                            pii_trace
                        } else {
                            known[rng.usize_below(known.len())]
                        };
                        (next_batch, tid)
                    }
                };
                if oracle.deleted.contains(&tid) || oracle.maybe_deleted.contains(&tid) {
                    continue;
                }
                match w.add_annotations(annotation_input(batch, tid)).await {
                    Ok(_) => {
                        oracle.pending_anns.remove(&batch);
                        oracle.acked_anns.insert(batch, tid);
                    }
                    Err(_) => {
                        oracle.pending_anns.insert(batch, tid);
                    }
                }
            }
            38..=45 => {
                let _ = store.deliver_one_delayed_put().await;
            }
            46..=53 => {
                let _ = w.compact_all().await;
            }
            54..=60 => {
                let replica_before = replica.pin_manifest();
                let acked = gdpr_delete(w, &store, &mut oracle, pii_trace).await;
                if acked && rng.next_bool() {
                    let ctx = format!("[workload seed={seed} step={step}]");
                    check_replica_revocation(&ctx, &store, &replica, &replica_before, &oracle).await;
                }
                pii_trace = next_trace;
                next_trace += 1;
            }
            61..=66 => retention(w, &clock, &mut oracle).await,
            67..=72 => {
                let _ = w.gc_and_retention().await;
            }
            73..=78 => {
                if pins.len() < 3 && rng.next_bool() {
                    pins.push(w.pin_manifest());
                } else if !pins.is_empty() {
                    pins.remove(rng.usize_below(pins.len()));
                }
            }
            79..=84 => {
                let _ = replica.refresh_replica().await;
            }
            85..=90 => {
                if rng.next_bool() {
                    clock.advance_ms(5_000);
                } else {
                    // Bounded-grace contract: the replica polls before a jump past grace.
                    store.clear_faults();
                    let _ = replica.refresh_replica().await;
                    clock.advance_ms(if rng.u8_below(3) == 0 { 2 * DAY_MS } else { GRACE_MS + 5_000 });
                    w.reclaim_retired_now().await;
                    store.set_fault_rates(180, 120, 100, 80);
                }
            }
            91..=95 if writers.len() < 3 => {
                let name = if writers.len() == 1 { "B" } else { "C" };
                store.clear_faults();
                let fresh = open(name, false).await.unwrap();
                let old = writers[active].0.clone();
                store.mark_actor_fenced(&old);
                pins.clear();
                writers.push((name.to_string(), fresh));
                active = writers.len() - 1;
                store.set_fault_rates(180, 120, 100, 80);
            }
            _ if writers.len() > 1 => {
                // Stale-writer attack on every new path.
                let stale = &writers[rng.usize_below(active)].1;
                next_batch += 1;
                let _ = stale.add_annotations(annotation_input(next_batch, pii_trace)).await;
                oracle.pending_anns.insert(next_batch, pii_trace);
                let _ = stale.compact_all().await;
                let target = oracle.traces.keys().next().copied().unwrap_or(pii_trace);
                let before = all_keys(&store).await;
                let res = stale
                    .delete_data(&DeleteRequest {
                        trace_id: Some(TraceId(target).to_ulid_string()),
                        ..Default::default()
                    })
                    .await;
                assert!(res.is_err(), "[workload seed={seed} step={step}] stale delete_data succeeded");
                let after = all_keys(&store).await;
                assert!(before.is_subset(&after), "[workload seed={seed} step={step}] stale delete_data deleted objects");
                // A stale writer's retention must never commit, and it never touches the oracle.
                // When nothing is eligible to drop or rewrite (including expired runs whose rows
                // are all protected by `keep_annotated`), it returns Ok with zero changes and no
                // CAS; otherwise its rewrite CAS must fail.
                let cur_before = store.read_current_manifest().await.map(|(_, etag)| etag);
                let stale_ret = stale.apply_retention(&RETENTION).await;
                let unchanged = match &stale_ret {
                    Err(_) => true,
                    Ok(r) => r.runs_dropped == 0 && r.runs_rewritten == 0,
                };
                assert!(unchanged, "[workload seed={seed} step={step}] stale apply_retention changed data: {stale_ret:?}");
                let cur_after = store.read_current_manifest().await.map(|(_, etag)| etag);
                assert_eq!(cur_before, cur_after, "[workload seed={seed} step={step}] stale apply_retention moved CURRENT");
                let _ = stale.gc_and_retention().await;
                stale.reclaim_retired_now().await;
            }
            _ => w.reclaim_retired_now().await,
        }

        let cur_gen = store.read_current_manifest().await.map(|(m, _)| m.generation).unwrap_or(0);
        let w = &writers[active].1;
        let check_reads = w.pin_manifest().generation == cur_gen;
        assert_workload_invariants(seed, step, &store, &clock, w, &pins, &replica, &mut oracle, check_reads)
            .await;
    }

    // Quiescent end: no faults, drain delayed PUTs, heal any lagging view, re-check everything.
    store.clear_faults();
    while store.delayed_count() > 0 {
        let _ = store.deliver_one_delayed_put().await;
    }
    let w = &writers[active].1;
    let heal = w
        .ingest(SpanBatch {
            batch_id: Some(format!("wl-final-{seed}")),
            spans: vec![make_dst_span(next_trace, next_span, clock.now_ms(), "final")],
        })
        .await
        .unwrap_or_else(|e| panic!("[workload seed={seed}] active writer wedged: {e}"));
    assert_eq!(heal.spans_accepted, 1);
    oracle.traces.insert(next_trace, (clock.now_ms(), 1));
    let _ = replica.refresh_replica().await;
    assert_workload_invariants(seed, 999, &store, &clock, w, &pins, &replica, &mut oracle, true).await;
    eprintln!(
        "[workload seed={seed}] writers={} gdpr_acked={} gdpr_uncertain={} gdpr_purged={} anns_acked={} anns_pending={}",
        writers.len(),
        oracle.deleted.len(),
        oracle.maybe_deleted.len(),
        oracle.gdpr_licensed.len(),
        oracle.acked_anns.len(),
        oracle.pending_anns.len()
    );

    replica.shutdown().await;
    for (_, w) in writers {
        w.shutdown().await;
    }
}

#[tokio::test]
async fn dst_workload_annotations_gdpr_retention() {
    let seeds: Vec<u64> = match std::env::var("KURA_DST_SEED") {
        Ok(v) => vec![v.trim().parse().expect("KURA_DST_SEED must be a u64")],
        // Seed 14 fails at once if add_annotations deletes an upload whose publish was uncertain.
        Err(_) => vec![3, 8, 14, 21, 55, 144, 377, 610, 987],
    };
    for seed in seeds {
        run_workload(seed).await;
    }
}
