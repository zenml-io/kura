//! Issue #17: per-run Bloom filters moved out of `CURRENT` into a frame at the end of each run's
//! `routes` extent. Checks, end to end through `Kura`:
//! 1. a pre-#17 `CURRENT` (inline filters) plus a real pre-#17 `.krun` reads cleanly on a new
//!    replica and a new writer, and the writer keeps the legacy run's inline filters while new
//!    runs carry only `routes_bloom_len`;
//! 2. a mixed manifest answers trace / thread / search queries identically before and after
//!    compaction, and compaction leaves no inline filter in `CURRENT`;
//! 3. `CURRENT` costs well under 1 KB per run;
//! 4. cold (empty cache) and warm lookups agree, never miss a span, and a warm lookup prunes runs
//!    whose id bounds overlap (so the Bloom frame, not `[min..=max]`, did the pruning); concurrent
//!    cold loads share one read per frame;
//! 5. a GDPR delete cannot delete a run a pinned snapshot still lists, and once a run is revoked
//!    no stale snapshot reloads or re-admits its frame into the cache;
//! 6. a valid frame copied from another run fails its run-bound checksum, so lookups and GDPR
//!    deletes still find the run's spans;
//! 7. rollback: what an older binary does with the new bytes (`CURRENT` JSON and `routes`).

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use object_store::memory::InMemory;
use object_store::path::Path as ObjPath;
use object_store::{ObjectStore, PutPayload};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::bloom::{decode_bloom_frame, CompactBloom};
use crate::bloom_load::{bloom_frame_range, fetch_run_blooms, load_blooms, prefetch_blooms};
use crate::catalog::{decode_manifest, SystemClock};
use crate::engine::{Config, Kura};
use crate::model::{DeleteRequest, Span, ThreadId, TraceId};
use crate::promoted_engine_tests::{ingest, random_spans, search_keys};
use crate::run::{decode_routes_sidecar, Extent, RunRef};

const FIXTURE_KRUN: &[u8] = include_bytes!("../tests/fixtures/pre16_wal_run.krun");
const FIXTURE_REF: &str = include_str!("../tests/fixtures/pre16_wal_run_ref.json");

async fn open(store: &Arc<dyn ObjectStore>, read_only: bool) -> Kura {
    let cfg = Config {
        auto_compact_wal_runs: 0,
        auto_compact_wal_rows: 0,
        read_only,
        replica_poll_ms: 3_600_000,
        ..Config::default()
    };
    Kura::open_with_store_and_clock(cfg, store.clone(), Arc::new(SystemClock)).await.unwrap()
}

async fn put(store: &Arc<dyn ObjectStore>, key: &str, bytes: Vec<u8>) {
    store.put(&ObjPath::from(key), PutPayload::from(bytes)).await.unwrap();
}

async fn current_json(store: &Arc<dyn ObjectStore>) -> Value {
    let raw = store.get(&ObjPath::from("kura/CURRENT")).await.unwrap().bytes().await.unwrap();
    serde_json::from_slice(&raw).unwrap()
}

/// A bucket as a pre-#17 writer left it: the real pre-#16 `.krun` fixture and a `CURRENT`
/// (format v2) whose only run carries base64 `trace_bloom` / `thread_bloom`.
async fn legacy_bucket() -> Arc<dyn ObjectStore> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let run: Value = serde_json::from_str(FIXTURE_REF).unwrap();
    assert!(run["trace_bloom"].is_object() && run.get("routes_bloom_len").is_none(), "fixture is pre-#17");
    put(&store, run["object_key"].as_str().unwrap(), FIXTURE_KRUN.to_vec()).await;
    let current = json!({
        "version": 2, "generation": 3, "fence_nonce": "01LEGACYWRITER000000000000",
        "live_runs": [run], "recent_receipts": [], "retired_runs": [], "annotation_runs": [],
        "recent_ops": [], "revoked_run_ids": [],
    });
    put(&store, "kura/CURRENT", serde_json::to_vec(&current).unwrap()).await;
    store
}

/// Sorted span keys of every trace and thread lookup in `traces` / `threads`, plus a search.
async fn answers(k: &Kura, traces: &[u128], threads: &[&str]) -> Vec<BTreeSet<(u128, u128)>> {
    let mut out = Vec::new();
    for &t in traces {
        out.push(k.query_trace(TraceId(t)).await.unwrap().iter().map(|s| (s.trace_id.0, s.span_id.0)).collect());
    }
    for th in threads {
        let spans = k.query_thread(&ThreadId((*th).into())).await.unwrap();
        out.push(spans.iter().map(|s| (s.trace_id.0, s.span_id.0)).collect());
    }
    let hits = search_keys(k, "prompt").await;
    out.push(hits.iter().map(|(t, s)| (TraceId::parse(t).unwrap().0, crate::model::SpanId::parse(s).unwrap().0)).collect());
    out
}

fn range_gets(k: &Kura) -> u64 {
    k.metrics.s3_range_gets.load(Ordering::Relaxed)
}

/// 48 spans (12 traces, 4 threads) for run `run` of `runs`, with trace and thread ids
/// interleaved across runs (`base + run + runs * k`), so every run's `[min..=max]` bounds overlap
/// every other run's and only the Bloom frames can tell the runs apart.
fn interleaved(run: usize, runs: usize, seed: u64) -> Vec<Span> {
    let base = 100_000u128 + 1_000 * run as u128;
    let mut spans = random_spans(seed, 48, base);
    for (i, s) in spans.iter_mut().enumerate() {
        let k = (s.trace_id.0 - base) as usize;
        s.trace_id = TraceId(100_000 + (run + runs * k) as u128);
        s.thread_id = ThreadId(format!("th-{}", 100_000 + run + runs * (i / 12)));
    }
    spans
}

async fn object(store: &Arc<dyn ObjectStore>, key: &str) -> Vec<u8> {
    store.get(&ObjPath::from(key)).await.unwrap().bytes().await.unwrap().to_vec()
}

#[tokio::test]
async fn legacy_current_reads_on_new_replica_and_writer_and_mixes_with_new_runs() {
    let store = legacy_bucket().await;
    let traces = [1000u128, 1007, 1049, 2000, 2003];
    let threads = ["thread-0", "thread-9", "th-2000"];

    // New replica first (the documented upgrade order), then the new writer takes over.
    let replica = open(&store, true).await;
    let legacy = replica.pin_manifest().live_runs[0].clone();
    assert!(legacy.trace_bloom.is_some() && legacy.routes_bloom_len == 0 && !legacy.needs_bloom_frame());
    assert_eq!(replica.query_trace(TraceId(1000)).await.unwrap().len(), 6);
    let legacy_answers = answers(&replica, &traces[..3], &threads[..2]).await;
    assert!(legacy_answers[..5].iter().all(|a| !a.is_empty()), "{:?}", legacy_answers.iter().map(BTreeSet::len).collect::<Vec<_>>());

    let writer = open(&store, false).await;
    assert_eq!(answers(&writer, &traces[..3], &threads[..2]).await, legacy_answers);
    ingest(&writer, random_spans(7, 96, 2000)).await;
    ingest(&writer, random_spans(8, 24, 1000)).await; // more spans for legacy traces 1000..1005

    // The writer kept the legacy run's inline filters and wrote new runs without any.
    let cur = current_json(&store).await;
    let runs = cur["live_runs"].as_array().unwrap();
    assert!(runs.len() >= 3);
    let (old, new): (Vec<&Value>, Vec<&Value>) = runs.iter().partition(|r| r["id"] == legacy.id.as_str());
    assert!(old[0]["trace_bloom"].is_object() && old[0]["thread_bloom"].is_object());
    assert!(old[0].get("routes_bloom_len").is_none());
    for r in &new {
        assert!(r.get("trace_bloom").is_none() && r.get("thread_bloom").is_none(), "{r}");
        assert!(r["routes_bloom_len"].as_u64().unwrap() > 0);
    }

    // Mixed manifest: identical answers on the writer, on a refreshed replica, and on a cold one.
    let mixed = answers(&writer, &traces, &threads).await;
    assert!(mixed[0].len() > legacy_answers[0].len(), "trace 1000 now spans the legacy run and a new one");
    assert!(replica.catalog.refresh_from_s3().await.unwrap());
    assert_eq!(answers(&replica, &traces, &threads).await, mixed);
    assert_eq!(answers(&open(&store, true).await, &traces, &threads).await, mixed);

    // Compaction rewrites everything into new-format runs: same answers, no inline filter left.
    writer.compact_all().await.unwrap();
    assert_eq!(answers(&writer, &traces, &threads).await, mixed);
    let compacted = current_json(&store).await;
    for r in compacted["live_runs"].as_array().unwrap() {
        assert!(r.get("trace_bloom").is_none() && r["routes_bloom_len"].as_u64().unwrap() > 0, "{r}");
    }
    let cold = open(&store, true).await;
    assert_eq!(answers(&cold, &traces, &threads).await, mixed);
    let per_run = serde_json::to_vec(&compacted["live_runs"]).unwrap().len() / compacted["live_runs"].as_array().unwrap().len();
    assert!(per_run < 1024, "{per_run} bytes per compacted run in CURRENT");
}

#[tokio::test]
async fn current_costs_a_few_hundred_bytes_per_run() {
    const RUNS: usize = 100;
    const TRACES_PER_RUN: usize = 1_000;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let k = open(&store, false).await;
    for r in 0..RUNS {
        // One span per trace and per thread, so each run's filters are sized for 1,000 items.
        let base = 10_000 + (r * TRACES_PER_RUN) as u128;
        let mut spans = random_spans(r as u64, TRACES_PER_RUN, base);
        for (i, s) in spans.iter_mut().enumerate() {
            s.trace_id = TraceId(base + i as u128);
            s.thread_id = ThreadId(format!("th-{}", base + i as u128));
        }
        k.ingest(crate::model::SpanBatch { batch_id: None, spans }).await.unwrap();
    }
    let raw = serde_json::to_vec(&current_json(&store).await).unwrap();
    let m = decode_manifest(&raw).unwrap();
    assert_eq!(m.live_runs.len(), RUNS);
    let refs: Vec<usize> = m.live_runs.iter().map(|r| serde_json::to_vec(r).unwrap().len()).collect();
    let (max_ref, mean_ref) = (*refs.iter().max().unwrap(), refs.iter().sum::<usize>() / RUNS);
    // What the same runs cost before #17: the filters inline as base64.
    let mut legacy = m.clone();
    for (r, live) in legacy.live_runs.iter_mut().zip(&k.pin_manifest().live_runs) {
        let b = fetch_run_blooms(&k.io, live).await.unwrap().expect("the run's Bloom frame loads");
        r.trace_bloom = Some(b.trace.clone());
        r.thread_bloom = Some(b.thread.clone());
    }
    let legacy_mean = legacy.live_runs.iter().map(|r| serde_json::to_vec(r).unwrap().len()).sum::<usize>() / RUNS;
    eprintln!("CURRENT {} bytes for {RUNS} runs ({} B/run incl. receipts); RunRef mean {mean_ref} B, max {max_ref} B; pre-#17 RunRef mean {legacy_mean} B", raw.len(), raw.len() / RUNS);
    assert!(max_ref < 700, "a RunRef should be a few hundred bytes, got {max_ref}");
    assert!(raw.len() / RUNS < 1024, "CURRENT grew {} bytes per run (receipts included)", raw.len() / RUNS);
    assert!(legacy_mean > 4 * mean_ref, "pre-#17 {legacy_mean} B/run vs now {mean_ref} B/run");
}

#[tokio::test]
async fn cold_and_warm_lookups_agree_and_warm_lookups_prune() {
    const RUNS: usize = 16;
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let writer = open(&store, false).await;
    let mut all = Vec::new();
    for r in 0..RUNS {
        let spans = interleaved(r, RUNS, r as u64);
        all.extend(spans.clone());
        ingest(&writer, spans).await; // 48 spans = one batch = one run
    }
    assert_eq!(writer.pin_manifest().live_runs.len(), RUNS);
    let traces: BTreeSet<u128> = all.iter().map(|s| s.trace_id.0).collect();
    let threads: BTreeSet<String> = all.iter().map(|s| s.thread_id.0.clone()).collect();
    let expect = |t: u128| all.iter().filter(|s| s.trace_id.0 == t).count();
    // Traces from the middle of the id space: inside every run's `[min..=max]` bounds.
    let (first, probe) = (100_000 + 3 + RUNS as u128 * 5, 100_000 + 7 + RUNS as u128 * 6);
    let runs = writer.pin_manifest().live_runs.clone();
    assert!(runs.iter().all(|r| r.may_contain_trace(TraceId(first)) && r.may_contain_trace(TraceId(probe))), "bounds overlap");

    // Cold: a fresh replica holds no frames; the first lookup loads every frame (one small range
    // read per run, since every run's bounds admit the trace) and the answer is still exact.
    let cold = open(&store, true).await;
    assert!(cold.pin_manifest().live_runs.iter().all(RunRef::needs_bloom_frame));
    let before = range_gets(&cold);
    assert_eq!(cold.query_trace(TraceId(first)).await.unwrap().len(), expect(first));
    assert!(range_gets(&cold) - before >= RUNS as u64, "cold lookup reads every frame");

    // Warm: a lookup in another run reads only that run (routes + its row groups), not 16.
    let before = range_gets(&cold);
    assert_eq!(cold.query_trace(TraceId(probe)).await.unwrap().len(), expect(probe));
    let warm_gets = range_gets(&cold) - before;
    assert!(warm_gets <= 3, "warm lookup pruned to one run, got {warm_gets} range reads");
    let blooms = load_blooms(&cold.io, &runs).await;
    assert_eq!((blooms.len(), range_gets(&cold) - before), (RUNS, warm_gets), "frames come from the cache");
    let pruned = runs.iter().filter(|r| !blooms.may_contain_trace(r, TraceId(probe))).count();
    assert!(pruned >= RUNS - 2, "Bloom frames prune: only {pruned} of {RUNS} runs skipped");

    // Zero false negatives: every trace and thread, cold replica vs the writer that built them.
    for &t in &traces {
        assert_eq!(cold.query_trace(TraceId(t)).await.unwrap().len(), expect(t), "trace {t}");
    }
    for th in &threads {
        let id = ThreadId(th.clone());
        assert_eq!(cold.query_thread(&id).await.unwrap().len(), writer.query_thread(&id).await.unwrap().len(), "{th}");
    }

    // Concurrent cold loads of the same frames share one read per frame (single flight).
    let racing = open(&store, true).await;
    let before = range_gets(&racing);
    let loads = futures::future::join_all((0..8).map(|_| load_blooms(&racing.io, &runs))).await;
    assert!(loads.iter().all(|b| b.len() == RUNS));
    assert_eq!(range_gets(&racing) - before, RUNS as u64, "8 concurrent loads, one GET per frame");

    // Startup prefetch (what `main` starts after `Kura::open`) loads every frame up front.
    let restarted = open(&store, true).await;
    assert_eq!(prefetch_blooms(&restarted.io, &restarted.catalog).await, RUNS);
    let before = range_gets(&restarted);
    assert_eq!(restarted.query_trace(TraceId(probe)).await.unwrap().len(), expect(probe));
    assert!(range_gets(&restarted) - before <= 3, "prefetched filters prune the first lookup");
    // The background prefetch is a maintenance task: `shutdown` stops and awaits it.
    let stopping = open(&store, true).await;
    stopping.spawn_bloom_prefetch().await;
    stopping.shutdown().await;
}

#[tokio::test]
async fn revoked_runs_frames_are_never_reloaded_or_readmitted() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let first = open(&store, false).await;
    ingest(&first, random_spans(1, 48, 500)).await; // subject run: traces 500..511
    ingest(&first, random_spans(2, 48, 900)).await; // other run: traces 900..911
    drop(first);

    // A restarted writer: nothing cached. Pin the snapshot before the delete.
    let k = open(&store, false).await;
    let pinned = k.pin_manifest();
    let subject = pinned.live_runs.iter().find(|r| r.min_trace_id.0 == 500).unwrap().clone();
    let other = pinned.live_runs.iter().find(|r| r.min_trace_id.0 == 900).unwrap().clone();
    assert_eq!(load_blooms(&k.io, &pinned.live_runs).await.len(), 2, "both frames cached before the delete");
    let report = k.delete_data(&DeleteRequest { trace_id: Some(TraceId(500).to_ulid_string()), ..Default::default() }).await.unwrap();
    assert_eq!(report.spans_deleted, 4);
    assert!(k.catalog.is_run_revoked(&subject.id) && k.io.is_run_revoked(&subject.id));
    assert!(!report.purged_immediately, "the pinned snapshot must keep the revoked run's object");
    assert!(!k.io.ram_has_key(&subject.object_key), "revocation evicted the run's cached ranges");

    // The stale pinned snapshot still lists the revoked run (its object still exists), but no
    // load through it reads the run's frame or puts it back in the cache.
    let before = range_gets(&k);
    assert!(fetch_run_blooms(&k.io, &subject).await.unwrap().is_none());
    let stale = load_blooms(&k.io, &pinned.live_runs).await;
    assert!(stale.get(&subject).is_none() && stale.get(&other).is_some(), "only the revoked run is refused");
    assert!(stale.may_contain_trace(&subject, TraceId(501)), "a refused frame never prunes");
    assert_eq!(prefetch_blooms(&k.io, &k.catalog).await, k.pin_manifest().live_runs.len());
    assert_eq!(range_gets(&k), before, "nothing of the revoked run was read");
    assert!(!k.io.ram_has_key(&subject.object_key), "nothing of the revoked run was re-admitted");

    // A read that races a revocation (allowed before it starts, revoked by the time it lands) is
    // neither served nor cached.
    let (start, len) = bloom_frame_range(&other).unwrap();
    k.io.invalidate_key(&other.object_key);
    let calls = AtomicUsize::new(0);
    let admit = || calls.fetch_add(1, Ordering::SeqCst) == 0;
    let id = other.id.clone();
    let raced = k.io.get_decoded_shared(&other.object_key, start, len, admit, move |raw| Ok((decode_bloom_frame(&id, raw)?.0, 64))).await;
    assert!(raced.unwrap().is_none() && !k.io.ram_has_key(&other.object_key));
    drop((pinned, stale));

    // After the pin is gone the revoked object is purged; the live view never lists the run again.
    assert_eq!(k.catalog.reclaim_revoked_immediately(&[subject.object_key.clone()]).await.0, 1);
    let live = k.pin_manifest();
    assert!(live.live_runs.iter().all(|r| r.id != subject.id));
    assert!(store.head(&ObjPath::from(subject.object_key.as_str())).await.is_err(), "revoked object purged");
    assert!(k.query_trace(TraceId(500)).await.unwrap().is_empty());
    assert_eq!(k.query_trace(TraceId(900)).await.unwrap().len(), 4);
    let replica = open(&store, true).await;
    assert!(replica.io.is_run_revoked(&subject.id), "a replica learns revocations from CURRENT");
    assert!(replica.query_trace(TraceId(500)).await.unwrap().is_empty());
    assert_eq!(replica.query_trace(TraceId(905)).await.unwrap().len(), 4);
    assert!(replica.pin_manifest().live_runs.iter().all(|r| r.id != subject.id));
}

#[tokio::test]
async fn a_frame_copied_from_another_run_never_prunes_that_run() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let k = open(&store, false).await;
    // Two runs of the same shape (so their frames have the same length) whose id bounds overlap.
    let (a, b) = (interleaved(0, 2, 11), interleaved(1, 2, 12));
    ingest(&k, a.clone()).await;
    ingest(&k, b.clone()).await;
    let snap = k.pin_manifest();
    let run_of = |t: TraceId| snap.live_runs.iter().find(|r| r.min_trace_id == t).unwrap().clone();
    let (ra, rb) = (run_of(a[0].trace_id), run_of(b[0].trace_id));
    let ((sa, la), (sb, lb)) = (bloom_frame_range(&ra).unwrap(), bloom_frame_range(&rb).unwrap());
    assert_eq!(la, lb);
    let obj_a = object(&store, &ra.object_key).await;
    let frame_a = &obj_a[sa as usize..(sa + la) as usize];
    let (filters_a, _) = decode_bloom_frame(&ra.id, frame_a).unwrap();
    assert!(decode_bloom_frame(&rb.id, frame_a).is_err(), "run A's frame does not verify as run B's");

    // Put run A's (valid) frame where run B's belongs, in a copy of the bucket.
    let mut obj_b = object(&store, &rb.object_key).await;
    obj_b[sb as usize..(sb + lb) as usize].copy_from_slice(frame_a);
    let bad: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    put(&bad, &ra.object_key, obj_a.clone()).await;
    put(&bad, &rb.object_key, obj_b).await;
    put(&bad, "kura/CURRENT", serde_json::to_vec(&current_json(&store).await).unwrap()).await;

    // A trace and a thread of run B that run A's filters reject: accepting A's frame for B would
    // have pruned B and lost their spans.
    let victim = b.iter().map(|s| s.trace_id).find(|t| !filters_a.trace.might_contain_bytes(&t.0.to_be_bytes())).unwrap();
    let thread = b.iter().map(|s| s.thread_id.clone()).find(|t| !filters_a.thread.might_contain_bytes(t.0.as_bytes())).unwrap();
    let count = |pred: &dyn Fn(&Span) -> bool| b.iter().filter(|s| pred(s)).count();
    let replica = open(&bad, true).await;
    assert_eq!(replica.query_trace(victim).await.unwrap().len(), count(&|s| s.trace_id == victim));
    assert_eq!(replica.query_thread(&thread).await.unwrap().len(), count(&|s| s.thread_id == thread));
    let loaded = fetch_run_blooms(&replica.io, &rb).await.unwrap().unwrap();
    assert!(loaded.trace.bits.is_empty() && loaded.thread.bits.is_empty(), "rejected frame = match-all, never A's filters");

    // A GDPR delete on a writer over that bucket still finds and removes run B's spans.
    let w = open(&bad, false).await;
    let report = w.delete_data(&DeleteRequest { trace_id: Some(victim.to_ulid_string()), ..Default::default() }).await.unwrap();
    assert_eq!(report.spans_deleted, count(&|s| s.trace_id == victim));
    assert!(w.query_trace(victim).await.unwrap().is_empty());
}

/// The subset of `RunRef` as binaries before #17 declared it: same serde attributes, no
/// `routes_bloom_len`, no `deny_unknown_fields`.
#[derive(Deserialize)]
struct PreBloomFrameRunRef {
    #[serde(default)]
    trace_bloom: Option<CompactBloom>,
    #[serde(default)]
    thread_bloom: Option<CompactBloom>,
    routes: Extent,
    row_count: u32,
}

#[tokio::test]
async fn older_binaries_read_new_current_and_routes_without_pruning() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let k = open(&store, false).await;
    ingest(&k, random_spans(3, 48, 700)).await;
    let cur = current_json(&store).await;
    let run = k.pin_manifest().live_runs[0].clone();

    // An older binary parses the new `RunRef`: no filters (so it never prunes, which is still
    // correct) and the unknown `routes_bloom_len` is ignored.
    let old: PreBloomFrameRunRef = serde_json::from_value(cur["live_runs"][0].clone()).unwrap();
    assert!(old.trace_bloom.is_none() && old.thread_bloom.is_none() && old.row_count == 48);

    // It decodes the whole `routes` extent (Bloom frame included) with the decoders older
    // binaries used: zstd skips the skippable frame, so the payload is byte-identical.
    let obj = store.get(&ObjPath::from(run.object_key.as_str())).await.unwrap().bytes().await.unwrap();
    let routes = &obj[old.routes.offset as usize..(old.routes.offset + old.routes.len) as usize];
    let (start, len) = bloom_frame_range(&run).unwrap();
    let head = &routes[..routes.len() - len as usize];
    assert_eq!(start + len, old.routes.offset + old.routes.len);
    assert_eq!(zstd::stream::decode_all(routes).unwrap(), zstd::stream::decode_all(head).unwrap());
    assert_eq!(zstd::bulk::decompress(routes, 1 << 24).unwrap(), zstd::stream::decode_all(head).unwrap());
    let (decoded, _) = decode_routes_sidecar(routes).unwrap();
    assert_eq!(decoded.traces.len(), 12);

    // An older writer that rewrote `CURRENT` dropped `routes_bloom_len`. The new binary then has
    // neither inline filters nor a frame length: it reads the end of `routes` once, finds the
    // frame there (checksum-verified), and prunes again.
    let mut stripped = cur.clone();
    for r in stripped["live_runs"].as_array_mut().unwrap() {
        r.as_object_mut().unwrap().remove("routes_bloom_len");
    }
    let other: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    put(&other, &run.object_key, obj.to_vec()).await;
    put(&other, "kura/CURRENT", serde_json::to_vec(&stripped).unwrap()).await;
    let after = open(&other, true).await;
    let after_run = after.pin_manifest().live_runs[0].clone();
    assert!(after_run.needs_bloom_frame() && after_run.routes_bloom_len == 0);
    assert_eq!(after.query_trace(TraceId(705)).await.unwrap().len(), 4);
    let found = fetch_run_blooms(&after.io, &after_run).await.unwrap().expect("frame searched");
    let (written, _) = decode_bloom_frame(&run.id, &obj[start as usize..(start + len) as usize]).unwrap();
    assert_eq!(found.trace.bits, written.trace.bits, "recovered the written frame");
    assert_eq!(found.thread.bits, written.thread.bits);

    // A run with no filters anywhere (inline filters removed from a pre-#17 run): the search finds
    // no frame, the run is never pruned, and its answers are unchanged.
    let mut bare: Value = serde_json::from_str(FIXTURE_REF).unwrap();
    bare.as_object_mut().unwrap().retain(|k, _| k != "trace_bloom" && k != "thread_bloom");
    let store3: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    put(&store3, bare["object_key"].as_str().unwrap(), FIXTURE_KRUN.to_vec()).await;
    let cur3 = json!({"version": 2, "generation": 1, "fence_nonce": "01LEGACY", "live_runs": [bare], "recent_receipts": []});
    put(&store3, "kura/CURRENT", serde_json::to_vec(&cur3).unwrap()).await;
    let bare_k = open(&store3, true).await;
    assert_eq!(bare_k.query_trace(TraceId(1000)).await.unwrap().len(), 6);
    let r = bare_k.pin_manifest().live_runs[0].clone();
    let b = fetch_run_blooms(&bare_k.io, &r).await.unwrap().unwrap();
    assert!(b.trace.bits.is_empty() && r.may_contain_trace(TraceId(1001)));
    assert_eq!(bare_k.query_thread(&ThreadId("thread-0".into())).await.unwrap().len(), 30);
}
