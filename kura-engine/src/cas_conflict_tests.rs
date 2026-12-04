//! `409 Conflict` ("conflict, retry") handling, issue #22.
//!
//! 1. Classification over a real HTTP server (`s3_mock.rs`) and object_store 0.12.5's real S3
//!    client: 409 vs 412 vs 500, on `If-Match` and on `If-None-Match: *`.
//! 2. Every `CURRENT` CAS (ingest, compaction, annotations, GDPR delete, retention expiry and
//!    rewrite, GC fence, `finish_feed`, takeover) and `rules/CURRENT` / `rules/STATE` over
//!    `FaultyCasStore` with injected 409s: a few 409s are retried past and never fence the sole
//!    owner (`OwnerNeverFalselyFenced`); a 409 that never ends fails the call within a bounded
//!    time; a real takeover still fences the stale writer.
//! 3. The seeded DST simulation and workload with random 409s on every conditional PUT.

use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;

use crate::catalog::Clock;
use crate::dst::{dst_config, make_dst_span, FakeClock, FaultyCasStore, CURRENT_KEY};
use crate::engine::Kura;
use crate::model::{AnnotationInput, DeleteRequest, KuraError, RetentionRequest, SpanBatch, TraceId};
use crate::s3_mock::{MockS3, PutBehavior};
use crate::store::{CasOutcome, PutOutcome, CONFLICT_ATTEMPTS};

const DAY_MS: i64 = 86_400_000;

fn now_ms() -> i64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_millis() as i64 + 2_000
}

async fn open(store: &Arc<FaultyCasStore>, name: &str, clock: &Arc<FakeClock>) -> Kura {
    Kura::open_with_store_and_clock(dst_config(false, None), store.for_actor(name), clock.clone()).await.unwrap()
}

fn batch(trace: u128, at_ms: i64) -> SpanBatch {
    SpanBatch { batch_id: Some(format!("b-{trace}")), spans: vec![make_dst_span(trace, trace * 10, at_ms, "c")] }
}

/// The writer still owns `CURRENT` and believes it does (`OwnerNeverFalselyFenced`), and no
/// fenced writer ever changed `CURRENT`.
async fn assert_owner(store: &FaultyCasStore, k: &Kura, step: &str) {
    let (live, _) = store.read_current_manifest().await.unwrap();
    assert_eq!(live.fence_nonce, k.pin_manifest().fence_nonce, "{step}: writer lost CURRENT");
    assert!(!k.catalog.is_fenced_out(), "{step}: sole owner was falsely fenced after 409");
    assert_eq!(store.audit_violations().0, Vec::<String>::new(), "{step}");
}

/// Force `n` 409s on `CURRENT`, run `op`, and check every one of them was injected.
async fn with_conflicts<T>(store: &FaultyCasStore, n: u32, op: impl std::future::Future<Output = T>) -> T {
    let before = store.conflicts_injected();
    store.force_conflicts(CURRENT_KEY, n);
    let out = op.await;
    assert_eq!(store.conflicts_injected() - before, n, "every forced 409 must have been sent");
    out
}

// ---- 1. Classification over real HTTP --------------------------------------------------------

#[tokio::test]
async fn http_if_match_409_412_and_500_are_told_apart() {
    let mock = MockS3::start(PutBehavior::FixedStatus(409)).await;
    let io = mock.run_io(0);
    let key = io.prefixed_key("CURRENT");
    let body = || Bytes::from_static(b"m");
    assert_eq!(io.try_put_if_match(&key, "\"e\"", body()).await.unwrap(), PutOutcome::ConflictRetry);
    mock.set_behavior(PutBehavior::FixedStatus(412));
    assert_eq!(io.try_put_if_match(&key, "\"e\"", body()).await.unwrap(), PutOutcome::PreconditionFailed);
    assert_eq!(io.put_if_match(&key, "\"e\"", body()).await.unwrap(), CasOutcome::PreconditionFailed);
    mock.set_behavior(PutBehavior::FixedStatus(500));
    let err = io.try_put_if_match(&key, "\"e\"", body()).await.unwrap_err();
    assert!(matches!(err, KuraError::StorageUnavailable(_)), "500 is a transport error, not a conflict: {err}");
}

#[tokio::test]
async fn http_create_409_is_not_mistaken_for_already_exists() {
    // object_store 0.12.5 maps both 409 and 412 on `If-None-Match: *` to `AlreadyExists`. Before
    // this fix a 409 (e.g. a locked bucket) read as "the object is already there", so an immutable
    // run upload that never happened could be published.
    let mock = MockS3::start(PutBehavior::FixedStatus(409)).await;
    let io = mock.run_io(0);
    let key = io.prefixed_key("runs/01ARZ3NDEKTSV4RRFFQ69G5FAV.krun");
    assert_eq!(io.try_put_if_absent(&key, Bytes::from_static(b"r")).await.unwrap(), PutOutcome::ConflictRetry);
    let err = io.put_if_absent(&key, Bytes::from_static(b"r")).await.unwrap_err();
    assert!(err.to_string().contains("409 Conflict"), "{err}");
    assert_eq!(mock.put_statuses().get(&409), Some(&(1 + CONFLICT_ATTEMPTS)), "bounded: exactly CONFLICT_ATTEMPTS retries");
    assert!(mock.keys().is_empty(), "nothing was written");
    mock.set_behavior(PutBehavior::FixedStatus(412));
    assert_eq!(io.try_put_if_absent(&key, Bytes::from_static(b"r")).await.unwrap(), PutOutcome::PreconditionFailed);
}

#[tokio::test]
async fn s3_session_token_is_sent_only_when_non_empty() {
    let mock = MockS3::start(PutBehavior::Compliant).await;
    for (tok, want) in [(Some("sts-session-tok"), Some("sts-session-tok")), (Some(""), None), (None, None)] {
        let mut cfg = mock.s3_config(0);
        cfg.session_token = tok.map(str::to_string);
        let io = crate::store::RunIo::s3(&cfg, 1 << 20, None, 0, Arc::new(crate::metrics::Metrics::default())).unwrap();
        let key = io.prefixed_key(&format!("probe-{}", want.unwrap_or("none")));
        let _ = io.put_if_absent(&key, Bytes::from_static(b"ok")).await.unwrap();
        assert_eq!(mock.last_security_token().as_deref(), want, "token={tok:?}");
    }
}

#[tokio::test]
async fn http_create_412_whose_body_quotes_409_is_still_precondition_failed() {
    // A 412 on `If-None-Match: *` whose error body happens to contain the 409 status text must not
    // be read as "conflict, retry": the run already exists, and retrying would only waste requests.
    let body = "Server returned non-2xx status code: 409 Conflict: quoted by a proxy";
    let mock = MockS3::start(PutBehavior::FixedStatusWithMessage(412, body)).await;
    let io = mock.run_io(0);
    let key = io.prefixed_key("runs/01ARZ3NDEKTSV4RRFFQ69G5FAV.krun");
    assert_eq!(io.put_if_absent(&key, Bytes::from_static(b"r")).await.unwrap(), CasOutcome::PreconditionFailed);
    assert_eq!(mock.put_statuses(), [(412, 1)].into_iter().collect(), "one request, not retried as a 409");
}

#[tokio::test]
async fn object_store_retries_if_match_409_itself_before_reporting_conflict() {
    let mock = MockS3::start(PutBehavior::FixedStatus(409)).await;
    let io = mock.run_io(2);
    let key = io.prefixed_key("CURRENT");
    assert_eq!(io.try_put_if_match(&key, "\"e\"", Bytes::from_static(b"m")).await.unwrap(), PutOutcome::ConflictRetry);
    assert_eq!(mock.put_statuses().get(&409), Some(&3), "1 request + max_retries 2 inside object_store");
}

#[tokio::test]
async fn compliant_http_store_answers_every_conditional_write_as_expected() {
    let mock = MockS3::start(PutBehavior::Compliant).await;
    let io = mock.run_io(0);
    let key = io.prefixed_key("CURRENT");
    let CasOutcome::Stored { etag } = io.put_if_absent(&key, Bytes::from_static(b"v1")).await.unwrap() else { panic!() };
    assert_eq!(io.put_if_absent(&key, Bytes::from_static(b"v2")).await.unwrap(), CasOutcome::PreconditionFailed);
    assert_eq!(io.put_if_match(&key, "\"stale\"", Bytes::from_static(b"v2")).await.unwrap(), CasOutcome::PreconditionFailed);
    let missing = io.prefixed_key("missing");
    assert_eq!(io.put_if_match(&missing, &etag, Bytes::from_static(b"x")).await.unwrap(), CasOutcome::PreconditionFailed, "404 on If-Match");
    let CasOutcome::Stored { etag: e2 } = io.put_if_match(&key, &etag, Bytes::from_static(b"v2")).await.unwrap() else { panic!() };
    assert_eq!(io.get_with_etag(&key).await.unwrap().unwrap(), (Bytes::from_static(b"v2"), e2));
}

#[tokio::test]
async fn concurrent_if_match_on_a_conflicting_store_still_has_exactly_one_winner() {
    let mock = MockS3::start(PutBehavior::Compliant).await;
    let io = mock.run_io(0);
    let key = io.prefixed_key("CURRENT");
    let CasOutcome::Stored { etag } = io.put_if_absent(&key, Bytes::from_static(b"seed")).await.unwrap() else { panic!() };
    mock.set_behavior(PutBehavior::ConflictWhileBusy { hold_ms: 40 });
    let bodies: Vec<Bytes> = (0..8).map(|i| Bytes::from(format!("w{i}"))).collect();
    let res = futures::future::join_all(bodies.iter().map(|b| io.put_if_match_counting(&key, &etag, b.clone()))).await;
    let winners: Vec<usize> = res.iter().enumerate().filter(|(_, r)| matches!(r, Ok((PutOutcome::Stored { .. }, _)))).map(|(i, _)| i).collect();
    assert_eq!(winners.len(), 1, "{res:?}");
    // Losers end with 412, or (when other losers kept the key busy through every retry) with
    // ConflictRetry, which put_if_match turns into an error. Never a second success.
    assert!(res.iter().all(|r| matches!(r, Ok((PutOutcome::Stored { .. } | PutOutcome::PreconditionFailed | PutOutcome::ConflictRetry, _)))), "{res:?}");
    let conflicts: u32 = res.iter().map(|r| r.as_ref().unwrap().1).sum();
    assert!(conflicts > 0 && mock.put_statuses().contains_key(&409), "losers must have seen 409 first");
    assert_eq!(io.get_with_etag(&key).await.unwrap().unwrap().0, bodies[winners[0]]);
}

// ---- 2. Every CAS caller under injected 409s ---------------------------------------------------

#[tokio::test]
async fn spurious_409_on_every_current_cas_never_fences_the_sole_owner() {
    let store = FaultyCasStore::new(22);
    let clock = Arc::new(FakeClock::new(now_ms()));
    let k = open(&store, "A", &clock).await;
    let n = CONFLICT_ATTEMPTS - 1;
    let t0 = clock.now_ms();

    // Ingest (publish_wal).
    let r = with_conflicts(&store, n, k.ingest(batch(1, t0))).await.unwrap();
    assert_eq!(r.spans_accepted, 1);
    assert_owner(&store, &k, "ingest").await;
    k.ingest(batch(2, t0)).await.unwrap();
    k.ingest(batch(3, t0)).await.unwrap();

    // Compaction (publish_compaction).
    let rep = with_conflicts(&store, n, k.compact_all()).await.unwrap();
    assert!(rep.runs_compacted >= 2, "{rep:?}");
    assert_owner(&store, &k, "compaction").await;

    // Annotations (publish_annotations).
    let ann = AnnotationInput { trace_id: Some(TraceId(2).to_ulid_string()), key: "q".into(), score: Some(1.0), source: "eval".into(), ..Default::default() };
    with_conflicts(&store, n, k.add_annotations(vec![ann])).await.unwrap();
    assert_eq!(k.pin_manifest().annotation_runs.len(), 1);
    assert_owner(&store, &k, "annotations").await;

    // GDPR delete (replace_runs_and_annotations, revoke).
    let del = DeleteRequest { trace_id: Some(TraceId(1).to_ulid_string()), ..Default::default() };
    with_conflicts(&store, n, k.delete_data(&del)).await.unwrap();
    assert!(k.query_trace(TraceId(1)).await.unwrap().is_empty());
    assert_owner(&store, &k, "gdpr delete").await;

    // GC fence (fencing_cas(None)) with one orphan to delete.
    let orphan = k.io.prefixed_key(&format!("runs/{}.krun", ulid::Ulid::new()));
    k.io.put_if_absent(&orphan, Bytes::from_static(b"orphan")).await.unwrap();
    clock.advance_ms(1_000);
    let gc = with_conflicts(&store, n, k.gc_and_retention()).await.unwrap();
    assert_eq!(gc.orphans_deleted, 1);
    assert_owner(&store, &k, "gc").await;

    // finish_feed: a stamped batch that never publishes releases the horizon.
    let mut spans = vec![make_dst_span(9, 90, t0, "never")];
    let ticket = k.feed.stamp(&k.catalog, &mut spans);
    k.ingest(batch(4, t0)).await.unwrap();
    let held = store.read_current_manifest().await.unwrap().0.feed_safe_ms;
    with_conflicts(&store, n, k.catalog.finish_feed(ticket)).await;
    assert!(store.read_current_manifest().await.unwrap().0.feed_safe_ms > held, "finish_feed must land after 409s");
    assert_owner(&store, &k, "finish_feed").await;

    // Content-aware retention rewrite (keep_annotated: trace 2 is kept by a rewrite) and plain
    // expiry (expire_runs_older_than), two days later.
    clock.advance_ms(2 * DAY_MS);
    let rewrite = RetentionRequest { retention_days: 1, keep_errors: false, keep_annotated: true };
    with_conflicts(&store, n, k.apply_retention(&rewrite)).await.unwrap();
    assert_owner(&store, &k, "retention rewrite").await;
    assert_eq!(k.query_trace(TraceId(2)).await.unwrap().len(), 1, "annotated trace kept");
    let expire = RetentionRequest { retention_days: 1, keep_errors: false, keep_annotated: false };
    with_conflicts(&store, n, k.apply_retention(&expire)).await.unwrap();
    assert!(k.pin_manifest().live_runs.is_empty(), "every run expired");
    assert_owner(&store, &k, "retention expiry").await;
    assert!(k.metrics.s3_put_conflicts.load(std::sync::atomic::Ordering::Relaxed) >= u64::from(8 * n));
}

#[tokio::test]
async fn spurious_409_on_object_uploads_is_retried_and_never_publishes_a_missing_object() {
    let store = FaultyCasStore::new(23);
    let clock = Arc::new(FakeClock::new(now_ms()));
    let k = open(&store, "A", &clock).await;
    let runs = k.io.prefixed_key("runs/");
    store.force_conflicts(&runs, CONFLICT_ATTEMPTS - 1);
    k.ingest(batch(1, clock.now_ms())).await.unwrap();
    // A create that keeps getting 409 must fail the ingest, never count as "already uploaded".
    store.force_conflicts(&runs, u32::MAX);
    let err = k.ingest(batch(2, clock.now_ms())).await.unwrap_err();
    assert!(err.to_string().contains("409 Conflict"), "{err}");
    store.force_conflicts(&runs, 0);
    let live = k.pin_manifest();
    assert_eq!(live.live_runs.len(), 1);
    for r in &live.live_runs {
        assert!(store.live_run_keys_in_store().await.contains(&r.object_key), "dangling {}", r.object_key);
    }
    assert_eq!(k.query_trace(TraceId(1)).await.unwrap().len(), 1);
    assert_owner(&store, &k, "uploads").await;
}

#[tokio::test]
async fn persistent_409_fails_each_cas_within_a_bounded_time_and_keeps_the_owner() {
    let store = FaultyCasStore::new(24);
    let clock = Arc::new(FakeClock::new(now_ms()));
    let k = open(&store, "A", &clock).await;
    k.ingest(batch(1, clock.now_ms())).await.unwrap();
    k.ingest(batch(2, clock.now_ms())).await.unwrap();
    let gen_before = store.read_current_manifest().await.unwrap().0.generation;

    store.force_conflicts(CURRENT_KEY, u32::MAX); // a locked bucket
    let started = Instant::now();
    let err = k.ingest(batch(3, clock.now_ms())).await.unwrap_err();
    assert!(started.elapsed() < Duration::from_secs(5), "must not spin on a locked bucket");
    assert!(matches!(err, KuraError::StorageUnavailable(_)) && err.to_string().contains("409"), "{err}");
    assert!(k.compact_all().await.is_err());
    let ann = AnnotationInput { trace_id: Some(TraceId(1).to_ulid_string()), key: "q".into(), score: Some(1.0), source: "eval".into(), ..Default::default() };
    assert!(k.add_annotations(vec![ann]).await.is_err());
    assert_eq!(store.read_current_manifest().await.unwrap().0.generation, gen_before, "nothing landed");
    assert_owner(&store, &k, "locked bucket").await;

    store.force_conflicts(CURRENT_KEY, 0); // unlocked
    k.ingest(batch(4, clock.now_ms())).await.unwrap();
    for t in [1, 2, 4] {
        assert_eq!(k.query_trace(TraceId(t)).await.unwrap().len(), 1, "acked trace {t} lost");
    }
    assert_owner(&store, &k, "after unlock").await;
}

#[tokio::test]
async fn takeover_plus_409_still_fences_the_stale_writer() {
    let store = FaultyCasStore::new(25);
    let clock = Arc::new(FakeClock::new(now_ms()));
    let a = open(&store, "A", &clock).await;
    a.ingest(batch(1, clock.now_ms())).await.unwrap();
    let b = open(&store, "B", &clock).await;
    store.mark_actor_fenced("A");

    // Every one of A's requests gets 409: after the bounded retries the reconcile GET sees B's
    // fence nonce, so A fences itself instead of reporting a plain storage error forever.
    store.force_conflicts(CURRENT_KEY, u32::MAX);
    let err = a.ingest(batch(2, clock.now_ms())).await.unwrap_err();
    assert!(a.catalog.is_fenced_out(), "stale writer must be fenced: {err}");
    store.force_conflicts(CURRENT_KEY, 0);
    assert!(a.compact_all().await.is_err() && a.gc_and_retention().await.is_err());

    // The takeover CAS itself retries past 409s; then B's next CAS gets 409s, and its retry gets
    // 412 (C moved CURRENT), and reconcile fences B.
    b.ingest(batch(3, clock.now_ms())).await.unwrap();
    store.force_conflicts(CURRENT_KEY, CONFLICT_ATTEMPTS - 1);
    let c = open(&store, "C", &clock).await;
    store.mark_actor_fenced("B");
    let err = with_conflicts(&store, CONFLICT_ATTEMPTS - 1, b.ingest(batch(4, clock.now_ms()))).await.unwrap_err();
    assert!(b.catalog.is_fenced_out(), "stale writer must be fenced: {err}");

    assert_eq!(store.audit_violations(), (vec![], vec![]), "a fenced writer changed CURRENT or deleted");
    c.ingest(batch(5, clock.now_ms())).await.unwrap();
    for t in [1, 3, 5] {
        assert_eq!(c.query_trace(TraceId(t)).await.unwrap().len(), 1, "acked trace {t} lost");
    }
    assert_owner(&store, &c, "new owner").await;
}

#[tokio::test]
async fn rules_current_and_state_cas_retry_past_409_and_fail_cleanly_when_it_persists() {
    use crate::rules_tests::{spec, trace, T0};
    use crate::rules_watch::{RuleWatcherConfig, WatchState, STATE_KEY};
    let store = FaultyCasStore::new(26);
    let clock = Arc::new(FakeClock::new(T0));
    let k = open(&store, "A", &clock).await;
    let rule = |name: &str| spec(name, serde_json::json!({"traces": {"no_node": {"status": "error"}}, "match_means": "pass", "settled_for_ms": 0}));
    let rules_key = k.io.prefixed_key(crate::rules::RULES_KEY);

    store.force_conflicts(&rules_key, CONFLICT_ATTEMPTS - 1);
    k.create_rule(rule("first")).await.unwrap(); // rules/CURRENT created after 409s
    store.force_conflicts(&rules_key, CONFLICT_ATTEMPTS - 1);
    k.create_rule(rule("second")).await.unwrap(); // and replaced after 409s
    store.force_conflicts(&rules_key, u32::MAX);
    assert!(k.create_rule(rule("third")).await.is_err());
    store.force_conflicts(&rules_key, 0);
    let names: Vec<String> = k.list_rules().await.unwrap().into_iter().map(|r| r.name).collect();
    assert_eq!(names, vec!["first", "second"]);

    let state_key = k.io.prefixed_key(STATE_KEY);
    k.ingest(SpanBatch { batch_id: None, spans: trace(1, T0, &["submit"]) }).await.unwrap();
    let mut st = WatchState::new(RuleWatcherConfig::default());
    store.force_conflicts(&state_key, u32::MAX);
    clock.advance_ms(1_000);
    assert!(st.tick(&k).await.is_err(), "a STATE write that keeps getting 409 must surface as an error");
    assert!(k.io.get_with_etag(&state_key).await.unwrap().is_none());
    store.force_conflicts(&state_key, CONFLICT_ATTEMPTS - 1);
    k.ingest(SpanBatch { batch_id: None, spans: trace(2, T0, &["submit"]) }).await.unwrap();
    clock.advance_ms(1_000);
    st.tick(&k).await.unwrap();
    assert!(k.io.get_with_etag(&state_key).await.unwrap().is_some(), "rules/STATE saved after 409s");
    assert_owner(&store, &k, "rules").await;
}

// ---- 3. Seeded DST with random 409s -------------------------------------------------------------

#[tokio::test]
async fn dst_simulation_and_workload_with_random_409s() {
    for seed in [1, 42, 2026] {
        crate::dst::run_seeded_simulation_with(seed, 150).await;
    }
    for seed in [3, 14, 144] {
        crate::dst_workloads::run_workload_with(seed, 150).await;
    }
}
