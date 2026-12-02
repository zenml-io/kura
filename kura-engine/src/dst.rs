//! Seeded Deterministic Simulation Tests (`FaultyCasStore` + `FakeClock`) and
//! `everystate conform` trace exporter for Kura's `CURRENT` manifest coordination protocol.
//!
//! Run all default seeds under normal `cargo test`:
//!   `CARGO_BUILD_JOBS=6 cargo test --manifest-path kura-engine/Cargo.toml --locked dst_`
//!
//! Reproduce one specific seed:
//!   `KURA_DST_SEED=42 cargo test --manifest-path kura-engine/Cargo.toml --locked dst_manifest_protocol_simulation -- --nocapture`
//!
//! Export a JSONL trace and cross-check it mechanically against `formal/KuraManifestProtocol.tla`:
//!   `KURA_DST_TRACE=/tmp/kura_dst_trace.jsonl cargo test --manifest-path kura-engine/Cargo.toml --locked dst_export_conform_trace`
//!   `everystate conform -config formal/KuraManifestProtocol.conform.cfg -hidden 3 -trace /tmp/kura_dst_trace.jsonl formal/KuraManifestProtocol.tla`

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt;
use std::ops::Range;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use futures::TryStreamExt;
use object_store::memory::InMemory;
use object_store::path::Path as ObjPath;
use object_store::{
    Error as OsError, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result as OsResult,
};

use crate::catalog::{Clock, Manifest};
use crate::engine::{Config, Kura};
use crate::model::{Span, SpanBatch, SpanId, ThreadId, TraceId};
use crate::run::RunKind;

const PREFIX: &str = "dst";
const CURRENT_KEY: &str = "dst/CURRENT";
const GRACE_SECS: u64 = 30;
const GRACE_MS: i64 = (GRACE_SECS as i64) * 1_000;

/// Controllable deterministic wall clock injected into `Catalog` and `Kura`.
struct FakeClock(AtomicI64);

impl FakeClock {
    fn new(start_ms: i64) -> Self {
        Self(AtomicI64::new(start_ms))
    }

    fn advance_ms(&self, delta_ms: i64) {
        self.0.fetch_add(delta_ms, Ordering::SeqCst);
    }
}

impl Clock for FakeClock {
    fn now_ms(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }
}

#[derive(Clone, Debug)]
enum FaultAction {
    /// Apply the PUT to the backing store, then return a simulated timeout/503 error.
    DropResponseAfterCommit,
    /// Hold the conditional PUT in memory for later delivery and return a timeout error now.
    DelayPutAndTimeout,
    /// Reject the request with transient 503 without mutating the backing store.
    Transient503,
}

#[derive(Clone)]
struct DelayedPut {
    actor: String,
    location: ObjPath,
    bytes: Bytes,
    opts: PutOptions,
}

/// Tiny zero-dependency deterministic SplitMix64 PRNG so DST seeds are stable forever.
struct DetRng(u64);

impl DetRng {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_add(0x9e37_79b9_7f4a_7c15))
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn u8_below(&mut self, bound: u8) -> u8 {
        (self.next_u64() % u64::from(bound)) as u8
    }

    fn u16_below(&mut self, bound: u16) -> u16 {
        (self.next_u64() % u64::from(bound)) as u16
    }

    fn usize_below(&mut self, bound: usize) -> usize {
        (self.next_u64() as usize) % bound
    }

    fn next_bool(&mut self) -> bool {
        (self.next_u64() & 1) == 0
    }
}

struct FaultState {
    rng: DetRng,
    /// Optional forced next fault on `CURRENT` PUTs (for targeted deterministic scenarios).
    forced_current_fault: Option<FaultAction>,
    /// Per-op random fault probabilities (0..1000 per-mille) on `CURRENT` and run PUTs.
    current_drop_permille: u16,
    current_delay_permille: u16,
    current_503_permille: u16,
    run_503_permille: u16,
    delayed_puts: Vec<DelayedPut>,
    /// Audit counters / logs for invariant assertions.
    fenced_current_mutations: Vec<String>,
    fenced_or_ro_deletes: Vec<(String, String)>,
    /// Map of actor name -> fence_nonce once known, plus which actors are currently fenced or read-only.
    known_fenced_actors: HashSet<String>,
    read_only_actors: HashSet<String>,
}

/// Deterministic fault-injecting `ObjectStore` wrapping `object_store::memory::InMemory`.
struct FaultyCasStore {
    inner: Arc<InMemory>,
    state: Mutex<FaultState>,
}

impl FaultyCasStore {
    fn new(seed: u64) -> Arc<Self> {
        Arc::new(Self {
            inner: Arc::new(InMemory::new()),
            state: Mutex::new(FaultState {
                rng: DetRng::new(seed),
                forced_current_fault: None,
                current_drop_permille: 0,
                current_delay_permille: 0,
                current_503_permille: 0,
                run_503_permille: 0,
                delayed_puts: Vec::new(),
                fenced_current_mutations: Vec::new(),
                fenced_or_ro_deletes: Vec::new(),
                known_fenced_actors: HashSet::new(),
                read_only_actors: HashSet::new(),
            }),
        })
    }

    fn set_fault_rates(
        &self,
        current_drop_permille: u16,
        current_delay_permille: u16,
        current_503_permille: u16,
        run_503_permille: u16,
    ) {
        let mut st = self.state.lock().unwrap();
        st.current_drop_permille = current_drop_permille;
        st.current_delay_permille = current_delay_permille;
        st.current_503_permille = current_503_permille;
        st.run_503_permille = run_503_permille;
    }

    fn force_next_current_fault(&self, fault: FaultAction) {
        self.state.lock().unwrap().forced_current_fault = Some(fault);
    }

    fn clear_faults(&self) {
        let mut st = self.state.lock().unwrap();
        st.forced_current_fault = None;
        st.current_drop_permille = 0;
        st.current_delay_permille = 0;
        st.current_503_permille = 0;
        st.run_503_permille = 0;
    }

    fn mark_actor_fenced(&self, actor: &str) {
        self.state
            .lock()
            .unwrap()
            .known_fenced_actors
            .insert(actor.to_string());
    }

    fn mark_actor_read_only(&self, actor: &str) {
        self.state
            .lock()
            .unwrap()
            .read_only_actors
            .insert(actor.to_string());
    }

    fn delayed_count(&self) -> usize {
        self.state.lock().unwrap().delayed_puts.len()
    }

    /// Deliver one queued delayed conditional PUT against the backing `InMemory` store.
    /// Returns `Some((actor, succeeded))` if a delayed PUT was delivered.
    async fn deliver_one_delayed_put(&self) -> Option<(String, bool)> {
        let item = {
            let mut st = self.state.lock().unwrap();
            if st.delayed_puts.is_empty() {
                return None;
            }
            let n = st.delayed_puts.len();
            let idx = st.rng.usize_below(n);
            st.delayed_puts.remove(idx)
        };
        let is_current = item.location.as_ref() == CURRENT_KEY;
        let res = self
            .inner
            .put_opts(&item.location, PutPayload::from(item.bytes), item.opts)
            .await;
        let ok = res.is_ok();
        if ok && is_current {
            let mut st = self.state.lock().unwrap();
            if st.known_fenced_actors.contains(&item.actor)
                || st.read_only_actors.contains(&item.actor)
            {
                st.fenced_current_mutations
                    .push(format!("delayed PUT by {} succeeded", item.actor));
            }
        }
        Some((item.actor, ok))
    }

    async fn read_current_manifest(&self) -> Option<(Manifest, String)> {
        let path = ObjPath::from(CURRENT_KEY);
        let res = self.inner.get(&path).await.ok()?;
        let etag = res.meta.e_tag.clone().unwrap_or_default();
        let bytes = res.bytes().await.ok()?;
        let manifest: Manifest = serde_json::from_slice(&bytes).ok()?;
        Some((manifest, etag))
    }

    async fn live_run_keys_in_store(&self) -> BTreeSet<String> {
        let prefix = ObjPath::from(format!("{PREFIX}/runs"));
        let metas: Vec<ObjectMeta> = self
            .inner
            .list(Some(&prefix))
            .try_collect()
            .await
            .unwrap_or_default();
        metas.into_iter().map(|m| m.location.to_string()).collect()
    }

    fn audit_violations(&self) -> (Vec<String>, Vec<(String, String)>) {
        let st = self.state.lock().unwrap();
        (
            st.fenced_current_mutations.clone(),
            st.fenced_or_ro_deletes.clone(),
        )
    }

    fn for_actor(self: &Arc<Self>, actor: &str) -> Arc<dyn ObjectStore> {
        Arc::new(TaggedStore {
            actor: actor.to_string(),
            inner: self.clone(),
        })
    }
}

/// Thin actor-tagging wrapper over `FaultyCasStore` so every PUT/DELETE identifies its caller.
struct TaggedStore {
    actor: String,
    inner: Arc<FaultyCasStore>,
}

impl fmt::Debug for TaggedStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "TaggedStore({})", self.actor)
    }
}

impl fmt::Display for TaggedStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "TaggedStore({})", self.actor)
    }
}

#[async_trait]
impl ObjectStore for TaggedStore {
    async fn put_opts(
        &self,
        location: &ObjPath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> OsResult<PutResult> {
        let is_current = location.as_ref() == CURRENT_KEY;
        let bytes = Bytes::from(payload);

        // Select deterministic fault if configured.
        let chosen_fault = {
            let mut st = self.inner.state.lock().unwrap();
            if is_current {
                if let Some(forced) = st.forced_current_fault.take() {
                    Some(forced)
                } else {
                    let roll = st.rng.u16_below(1000);
                    let drop_cut = st.current_drop_permille;
                    let delay_cut = drop_cut.saturating_add(st.current_delay_permille);
                    let err_cut = delay_cut.saturating_add(st.current_503_permille);
                    if roll < drop_cut {
                        Some(FaultAction::DropResponseAfterCommit)
                    } else if roll < delay_cut {
                        Some(FaultAction::DelayPutAndTimeout)
                    } else if roll < err_cut {
                        Some(FaultAction::Transient503)
                    } else {
                        None
                    }
                }
            } else {
                let roll = st.rng.u16_below(1000);
                if roll < st.run_503_permille {
                    Some(FaultAction::Transient503)
                } else {
                    None
                }
            }
        };

        match chosen_fault {
            Some(FaultAction::Transient503) => {
                return Err(OsError::Generic {
                    store: "FaultyCasStore",
                    source: "injected transient 503 Service Unavailable".into(),
                });
            }
            Some(FaultAction::DelayPutAndTimeout) => {
                self.inner.state.lock().unwrap().delayed_puts.push(DelayedPut {
                    actor: self.actor.clone(),
                    location: location.clone(),
                    bytes,
                    opts,
                });
                return Err(OsError::Generic {
                    store: "FaultyCasStore",
                    source: "injected timeout; conditional PUT still in flight".into(),
                });
            }
            Some(FaultAction::DropResponseAfterCommit) => {
                let res = self
                    .inner
                    .inner
                    .put_opts(location, PutPayload::from(bytes), opts)
                    .await;
                if res.is_ok() && is_current {
                    let mut st = self.inner.state.lock().unwrap();
                    if st.known_fenced_actors.contains(&self.actor)
                        || st.read_only_actors.contains(&self.actor)
                    {
                        st.fenced_current_mutations
                            .push(format!("dropped-resp PUT by {} succeeded", self.actor));
                    }
                }
                return match res {
                    Ok(_) => Err(OsError::Generic {
                        store: "FaultyCasStore",
                        source: "injected dropped response AFTER commit landed".into(),
                    }),
                    Err(e) => Err(e),
                };
            }
            None => {}
        }

        let res = self
            .inner
            .inner
            .put_opts(location, PutPayload::from(bytes), opts)
            .await;
        if res.is_ok() && is_current {
            let mut st = self.inner.state.lock().unwrap();
            if st.known_fenced_actors.contains(&self.actor)
                || st.read_only_actors.contains(&self.actor)
            {
                st.fenced_current_mutations
                    .push(format!("PUT by {} succeeded while fenced/ro", self.actor));
            }
        }
        res
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjPath,
        opts: PutMultipartOptions,
    ) -> OsResult<Box<dyn MultipartUpload>> {
        self.inner.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &ObjPath, options: GetOptions) -> OsResult<GetResult> {
        self.inner.inner.get_opts(location, options).await
    }

    async fn get_range(&self, location: &ObjPath, range: Range<u64>) -> OsResult<Bytes> {
        self.inner.inner.get_range(location, range).await
    }

    async fn delete(&self, location: &ObjPath) -> OsResult<()> {
        {
            let mut st = self.inner.state.lock().unwrap();
            if st.known_fenced_actors.contains(&self.actor)
                || st.read_only_actors.contains(&self.actor)
            {
                st.fenced_or_ro_deletes
                    .push((self.actor.clone(), location.to_string()));
            }
        }
        self.inner.inner.delete(location).await
    }

    fn list(&self, prefix: Option<&ObjPath>) -> BoxStream<'static, OsResult<ObjectMeta>> {
        self.inner.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&ObjPath>) -> OsResult<ListResult> {
        self.inner.inner.list_with_delimiter(prefix).await
    }

    async fn copy(&self, from: &ObjPath, to: &ObjPath) -> OsResult<()> {
        self.inner.inner.copy(from, to).await
    }

    async fn copy_if_not_exists(&self, from: &ObjPath, to: &ObjPath) -> OsResult<()> {
        self.inner.inner.copy_if_not_exists(from, to).await
    }
}

fn dst_config(read_only: bool, retention_days: Option<u32>) -> Config {
    let mut cfg = Config::default();
    cfg.s3.prefix = PREFIX.into();
    cfg.cache_max_bytes = 8 * 1024 * 1024;
    cfg.wal_zstd_level = 1;
    cfg.compact_zstd_level = 1;
    cfg.auto_compact_wal_runs = 0; // simulation drives compaction explicitly
    cfg.read_only = read_only;
    cfg.replica_poll_ms = 60_000; // simulation drives replica refreshes explicitly
    cfg.retention_days = retention_days;
    cfg.orphan_gc_grace_secs = 0; // maximum hostility: every unprotected run is immediately eligible!
    cfg.retired_deletion_grace_secs = GRACE_SECS;
    cfg
}

fn make_dst_span(trace_num: u128, span_num: u128, now_ms: i64, tag: &str) -> Span {
    Span {
        trace_id: TraceId(trace_num),
        span_id: SpanId(span_num),
        parent_span_id: None,
        thread_id: ThreadId(format!("dst-thread-{}", trace_num % 4)),
        turn_index: 0,
        agent: "dst-agent".into(),
        name: "llm.chat".into(),
        span_type: "llm".into(),
        status: "ok".into(),
        model: Some("claude-sonnet-4-6".into()),
        provider: Some("anthropic".into()),
        tool_name: None,
        start_time_ms: now_ms,
        end_time_ms: now_ms + 50,
        arrival_time_ms: now_ms,
        input_tokens: 42,
        output_tokens: 17,
        cost_usd: 0.001,
        prompt: Some(format!("dst prompt {tag}")),
        completion: Some(format!("dst reply {tag}")),
        tool_io_text: None,
        attributes_json: r#"{"dst":true}"#.into(),
    }
}

/// Assert every core protocol invariant against the real `FaultyCasStore`, active writer,
/// pinned local readers, and lagging read-only replica.
async fn assert_all_invariants(
    seed: u64,
    step: usize,
    store: &FaultyCasStore,
    clock: &FakeClock,
    active_writer: &Kura,
    pinned_owner_snaps: &[Arc<Manifest>],
    replica: &Kura,
    replica_within_grace: bool,
    acked_traces: &BTreeMap<u128, (i64, usize)>, // trace_id -> (arrival_ms, expected_spans)
    retention_days: Option<u32>,
) {
    // 1. Audit log: fenced writers and read-only replicas NEVER mutate CURRENT or issue DELETEs.
    let (bad_puts, bad_dels) = store.audit_violations();
    assert!(
        bad_puts.is_empty(),
        "[seed={seed} step={step}] fenced/ro actor mutated CURRENT: {bad_puts:?}"
    );
    assert!(
        bad_dels.is_empty(),
        "[seed={seed} step={step}] fenced/ro actor deleted S3 object: {bad_dels:?}"
    );

    let live_keys = store.live_run_keys_in_store().await;
    let (cur_manifest, _) = store
        .read_current_manifest()
        .await
        .unwrap_or_else(|| panic!("[seed={seed} step={step}] CURRENT missing from store"));

    // 2. NoDanglingCurrentRef: every live run in CURRENT exists in object storage.
    for r in &cur_manifest.live_runs {
        assert!(
            live_keys.contains(&r.object_key),
            "[seed={seed} step={step}] DANGLING CURRENT REF: {} missing from store",
            r.object_key
        );
    }

    // 3. NoDeletedPinnedOrReplicaRun:
    //    (a) Every run in every pinned snapshot of the active writer still exists.
    for snap in pinned_owner_snaps {
        for r in &snap.live_runs {
            assert!(
                live_keys.contains(&r.object_key),
                "[seed={seed} step={step}] PINNED RUN DELETED: gen={} key={}",
                snap.generation,
                r.object_key
            );
        }
    }
    //    (b) Every run in CURRENT.retired_runs whose grace window has NOT elapsed still exists.
    let now_ms = clock.now_ms();
    for entry in &cur_manifest.retired_runs {
        if now_ms.saturating_sub(entry.retired_at_ms) < GRACE_MS {
            assert!(
                live_keys.contains(&entry.object_key),
                "[seed={seed} step={step}] IN-GRACE RETIRED RUN DELETED: id={} key={}",
                entry.id,
                entry.object_key
            );
        }
    }
    //    (c) When the replica is within the bounded-grace window, every live run in the replica's
    //        snapshot exists in storage and succeeds on `read_run_range`.
    if replica_within_grace {
        let rep_snap = replica.pin_manifest();
        for r in &rep_snap.live_runs {
            assert!(
                live_keys.contains(&r.object_key),
                "[seed={seed} step={step}] REPLICA RUN DELETED DURING GRACE: gen={} key={}",
                rep_snap.generation,
                r.object_key
            );
            let range_len = r.parquet_http_len().min(16);
            let range = replica
                .read_run_range(&r.id, 0, range_len)
                .await
                .unwrap_or_else(|e| {
                    panic!("[seed={seed} step={step}] replica read_run_range failed: {e}")
                });
            assert!(
                range.is_some(),
                "[seed={seed} step={step}] replica read_run_range returned None for {}",
                r.id
            );
        }
    }

    // 4. NoLostCommittedWrites: every acknowledged trace not yet eligible for retention expiry
    //    is readable via `query_trace` on the active writer.
    let cutoff_ms = retention_days.map(|d| now_ms - i64::from(d) * 86_400_000);
    for (&tid, &(arrival_ms, expected_count)) in acked_traces {
        if let Some(cut) = cutoff_ms {
            if arrival_ms < cut {
                continue;
            }
        }
        let found = active_writer
            .query_trace(TraceId(tid))
            .await
            .unwrap_or_else(|e| {
                panic!("[seed={seed} step={step}] query_trace({tid}) failed: {e}")
            });
        assert_eq!(
            found.len(),
            expected_count,
            "[seed={seed} step={step}] LOST COMMITTED WRITE for trace {tid}: expected {expected_count} spans, got {}",
            found.len()
        );
    }
}

async fn run_seeded_simulation(seed: u64) {
    let mut rng = DetRng::new(seed);
    let store = FaultyCasStore::new(seed ^ 0x9e37_79b9_7f4a_7c15);
    let base_now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
        + 2_000;
    let clock = Arc::new(FakeClock::new(base_now_ms));
    let retention_days = Some(1u32);

    // Start Writer A and a lagging read-only replica.
    let writer_a = Kura::open_with_store_and_clock(
        dst_config(false, retention_days),
        store.for_actor("A"),
        clock.clone(),
    )
    .await
    .unwrap();
    store.mark_actor_read_only("replica");
    let replica = Kura::open_with_store_and_clock(
        dst_config(true, None),
        store.for_actor("replica"),
        clock.clone(),
    )
    .await
    .unwrap();

    let mut writers: Vec<(String, Kura)> = vec![("A".to_string(), writer_a)];
    let mut active_idx: usize = 0;
    let mut pinned_owner_snaps: Vec<Arc<Manifest>> = Vec::new();
    let mut acked_traces: BTreeMap<u128, (i64, usize)> = BTreeMap::new();
    let mut next_trace_id: u128 = 10_000 + (seed as u128) * 1_000;
    let mut next_span_id: u128 = 100_000 + (seed as u128) * 10_000;

    // Enable hostile faults on CURRENT (drop-after-commit, delayed-PUT, 503) and run uploads.
    store.set_fault_rates(180, 120, 100, 80);

    for step in 0..40usize {
        let op = rng.u8_below(100);
        match op {
            // 0..32: Ingest a new WAL batch on the active writer (may hit faults & reconcile!)
            0..=32 => {
                let tid = next_trace_id;
                next_trace_id += 1;
                let sid = next_span_id;
                next_span_id += 1;
                let ts = clock.now_ms();
                let batch = SpanBatch {
                    batch_id: Some(format!("dst-s{seed}-step{step}")),
                    spans: vec![make_dst_span(tid, sid, ts, &format!("s{seed}-{step}"))],
                };
                if let Ok(receipt) = writers[active_idx].1.ingest(batch).await {
                    if receipt.spans_accepted > 0 {
                        acked_traces.insert(tid, (ts, 1));
                    }
                }
            }
            // 33..45: Deliver one delayed in-flight conditional PUT (if queued)
            33..=45 => {
                let _ = store.deliver_one_delayed_put().await;
            }
            // 46..56: Compact runs on the active writer
            46..=56 => {
                let _ = writers[active_idx].1.compact_all().await;
            }
            // 57..66: Run orphan GC + retention on the active writer
            57..=66 => {
                let _ = writers[active_idx].1.gc_and_retention().await;
            }
            // 67..74: Pin or unpin a local reader snapshot on the active writer
            67..=74 => {
                if pinned_owner_snaps.len() < 3 && rng.next_bool() {
                    pinned_owner_snaps.push(writers[active_idx].1.pin_manifest());
                } else if !pinned_owner_snaps.is_empty() {
                    let idx = rng.usize_below(pinned_owner_snaps.len());
                    pinned_owner_snaps.remove(idx);
                }
            }
            // 75..82: Refresh lagging read-only replica
            75..=82 => {
                let _ = replica.refresh_replica().await;
            }
            // 83..89: Advance clock safely: either small step inside grace (<10s), or refresh
            //         replica first then jump past deletion_grace (35s) or past retention (2d)
            83..=89 => {
                if rng.next_bool() {
                    clock.advance_ms(5_000);
                } else {
                    // Respect bounded-grace contract: replica polls before >30s jump.
                    store.clear_faults();
                    let _ = replica.refresh_replica().await;
                    let jump_ms = if rng.u8_below(4) == 0 {
                        2 * 86_400_000 // jump 2 days to exercise retention expiry!
                    } else {
                        GRACE_MS + 5_000
                    };
                    clock.advance_ms(jump_ms);
                    writers[active_idx].1.reclaim_retired_now().await;
                    store.set_fault_rates(180, 120, 100, 80);
                }
            }
            // 90..95: Failover / writer crash-restart (spawn Writer B or Writer C)
            90..=95 if writers.len() < 3 => {
                let new_name = if writers.len() == 1 { "B" } else { "C" };
                // Pause fault injection briefly during open so takeover completes cleanly,
                // then immediately re-enable faults and attack with the stale writer!
                store.clear_faults();
                let new_writer = Kura::open_with_store_and_clock(
                    dst_config(false, retention_days),
                    store.for_actor(new_name),
                    clock.clone(),
                )
                .await
                .unwrap();
                let old_name = writers[active_idx].0.clone();
                store.mark_actor_fenced(&old_name);
                // Active reader pins belong to the previous process (protected by grace).
                pinned_owner_snaps.clear();
                writers.push((new_name.to_string(), new_writer));
                active_idx = writers.len() - 1;
                store.set_fault_rates(180, 120, 100, 80);
            }
            // 96..100: Hostile fenced-writer attack (attempt ingest, compaction, GC, reclaim on stale writer!)
            _ if writers.len() > 1 => {
                let stale_idx = rng.usize_below(active_idx);
                let tid = next_trace_id;
                next_trace_id += 1;
                let sid = next_span_id;
                next_span_id += 1;
                let batch = SpanBatch {
                    batch_id: Some(format!("stale-{seed}-{step}")),
                    spans: vec![make_dst_span(tid, sid, clock.now_ms(), "stale")],
                };
                let _ = writers[stale_idx].1.ingest(batch).await;
                let _ = writers[stale_idx].1.compact_all().await;
                let _ = writers[stale_idx].1.gc_and_retention().await;
                writers[stale_idx].1.reclaim_retired_now().await;
            }
            _ => {
                writers[active_idx].1.reclaim_retired_now().await;
            }
        }

        // Before asserting `query_trace` on active writer, let any stale same-owner ETag catch up
        // via a clean read if needed (note: `query_trace` reads local `view`, whereas S3 `CURRENT`
        // may have a committed write from a prior dropped response before the next write reconciles it).
        // Therefore check `query_trace` when `active_writer`'s generation matches `s3_current.generation`,
        // AND always verify every single S3 invariant + pinned/replica invariants on EVERY step!
        let cur_gen = store
            .read_current_manifest()
            .await
            .map(|(m, _)| m.generation)
            .unwrap_or(0);
        let writer_gen = writers[active_idx].1.pin_manifest().generation;
        let check_traces = if writer_gen == cur_gen {
            &acked_traces
        } else {
            // Still verify all S3/pin/replica invariants immediately!
            &BTreeMap::new()
        };
        assert_all_invariants(
            seed,
            step,
            &store,
            &clock,
            &writers[active_idx].1,
            &pinned_owner_snaps,
            &replica,
            true,
            check_traces,
            retention_days,
        )
        .await;
    }

    // Final quiescent check: clear faults, drain any delayed PUTs, ensure active writer heals any
    // dropped-response lag via one clean write, and verify 100% of acked non-expired traces!
    store.clear_faults();
    while store.delayed_count() > 0 {
        let _ = store.deliver_one_delayed_put().await;
    }
    let tid = next_trace_id;
    let sid = next_span_id;
    let ts = clock.now_ms();
    let final_batch = SpanBatch {
        batch_id: Some(format!("dst-final-{seed}")),
        spans: vec![make_dst_span(tid, sid, ts, "final")],
    };
    let receipt = writers[active_idx]
        .1
        .ingest(final_batch)
        .await
        .unwrap_or_else(|e| panic!("[seed={seed}] active writer wedged at end of simulation: {e}"));
    assert_eq!(receipt.spans_accepted, 1);
    acked_traces.insert(tid, (ts, 1));

    assert_all_invariants(
        seed,
        999,
        &store,
        &clock,
        &writers[active_idx].1,
        &pinned_owner_snaps,
        &replica,
        true,
        &acked_traces,
        retention_days,
    )
    .await;

    replica.shutdown().await;
    for (_, w) in writers {
        w.shutdown().await;
    }
}

#[tokio::test]
async fn dst_manifest_protocol_simulation() {
    let seeds: Vec<u64> = match std::env::var("KURA_DST_SEED") {
        Ok(val) => vec![val
            .trim()
            .parse::<u64>()
            .expect("KURA_DST_SEED must be a u64")],
        Err(_) => vec![1, 7, 42, 99, 1337, 2026, 9001, 31415],
    };
    for seed in seeds {
        run_seeded_simulation(seed).await;
    }
}

/// Symbolic mapper translating real ULID run IDs and fence nonces into the finite domain of
/// `formal/KuraManifestProtocol.tla` (`w1..w4`, `c1..c2`, `"A"`, `"B"`) for `everystate conform`.
struct ConformTracer {
    run_sym: HashMap<String, String>,
    nonce_sym: HashMap<String, String>,
    next_wal: usize,
    next_compact: usize,
    lines: Vec<String>,
}

impl ConformTracer {
    fn new() -> Self {
        Self {
            run_sym: HashMap::new(),
            nonce_sym: HashMap::new(),
            next_wal: 1,
            next_compact: 1,
            lines: Vec::new(),
        }
    }

    fn map_nonce(&mut self, nonce: &str, writer: &str) {
        self.nonce_sym
            .insert(nonce.to_string(), writer.to_string());
    }

    fn sym_for_run(&mut self, id: &str, kind: RunKind) -> String {
        if let Some(s) = self.run_sym.get(id) {
            return s.clone();
        }
        let sym = match kind {
            RunKind::Wal => {
                let s = format!("w{}", self.next_wal);
                self.next_wal += 1;
                s
            }
            RunKind::Compacted => {
                let s = format!("c{}", self.next_compact);
                self.next_compact += 1;
                s
            }
        };
        self.run_sym.insert(id.to_string(), sym.clone());
        sym
    }

    fn sym_from_key(&self, key: &str) -> Option<String> {
        let fname = key.rsplit('/').next()?;
        let stem = fname.strip_suffix(".krun")?;
        self.run_sym.get(stem).cloned()
    }

    async fn record(
        &mut self,
        action: Option<&str>,
        store: &FaultyCasStore,
        writer_a: &Kura,
        writer_b: Option<&Kura>,
        replica: &Kura,
        acked: &BTreeSet<String>,
        expired: &BTreeSet<String>,
    ) {
        let (cur, _) = store.read_current_manifest().await.unwrap();
        for r in &cur.live_runs {
            self.sym_for_run(&r.id, r.kind);
        }
        for e in &cur.retired_runs {
            if !self.run_sym.contains_key(&e.id) {
                self.sym_for_run(&e.id, RunKind::Wal);
            }
        }
        let s3_keys = store.live_run_keys_in_store().await;
        // Assign symbolic names to any uploaded-but-unreferenced WALs too (e.g. delayed PUTs!).
        for k in &s3_keys {
            if self.sym_from_key(k).is_none() {
                if let Some(stem) = k.rsplit('/').next().and_then(|f| f.strip_suffix(".krun")) {
                    self.sym_for_run(stem, RunKind::Wal);
                }
            }
        }
        let mut s3_runs: Vec<String> = s3_keys
            .iter()
            .filter_map(|k| self.sym_from_key(k))
            .collect();
        s3_runs.sort();
        let mut cur_live: Vec<String> = cur
            .live_runs
            .iter()
            .filter_map(|r| self.run_sym.get(&r.id).cloned())
            .collect();
        cur_live.sort();
        let cur_nonce = self
            .nonce_sym
            .get(&cur.fence_nonce)
            .cloned()
            .unwrap_or_else(|| "A".to_string());

        let rep_snap = replica.pin_manifest();
        let mut rep_live: Vec<String> = rep_snap
            .live_runs
            .iter()
            .filter_map(|r| self.run_sym.get(&r.id).cloned())
            .collect();
        rep_live.sort();

        let state_a = if writer_a.is_fenced_out() {
            "fenced"
        } else {
            "active"
        };
        let state_b = match writer_b {
            None => "unstarted",
            Some(b) if b.is_fenced_out() => "fenced",
            Some(_) => "active",
        };
        let snap_a = writer_a.pin_manifest();
        let mut live_a: Vec<String> = snap_a
            .live_runs
            .iter()
            .filter_map(|r| self.run_sym.get(&r.id).cloned())
            .collect();
        live_a.sort();
        let (gen_b, live_b): (i64, Vec<String>) = match writer_b {
            None => (-1, Vec::new()),
            Some(b) => {
                let sb = b.pin_manifest();
                let mut lb: Vec<String> = sb
                    .live_runs
                    .iter()
                    .filter_map(|r| self.run_sym.get(&r.id).cloned())
                    .collect();
                lb.sort();
                (sb.generation as i64, lb)
            }
        };

        let acked_vec: Vec<String> = acked.iter().cloned().collect();
        let expired_vec: Vec<String> = expired.iter().cloned().collect();

        let mut obj = serde_json::Map::new();
        if let Some(act) = action {
            obj.insert("action".into(), serde_json::Value::String(act.to_string()));
        }
        obj.insert(
            "state".into(),
            serde_json::json!({
                "s3_runs": s3_runs,
                "s3_current": {
                    "gen": cur.generation,
                    "nonce": cur_nonce,
                    "live": cur_live,
                    "...": 0
                },
                "w_state": {
                    "A": state_a,
                    "B": state_b
                },
                "w_pc": {
                    "A": "idle",
                    "B": "idle"
                },
                "w_gen": {
                    "A": snap_a.generation as i64,
                    "B": gen_b
                },
                "w_live": {
                    "A": live_a,
                    "B": live_b
                },
                "replica_gen": rep_snap.generation,
                "replica_live": rep_live,
                "acked_payloads": acked_vec,
                "expired_payloads": expired_vec
            }),
        );
        self.lines
            .push(serde_json::Value::Object(obj).to_string());
    }
}

/// Runs a deterministic end-to-end protocol scenario on real `Kura` + `FaultyCasStore` + `FakeClock`
/// covering: WAL ingest, lost PUT response + self-heal reconciliation, local reader pin, compaction,
/// read-only replica refresh, Writer B takeover fencing Writer A, orphan GC, grace expiry, and
/// reclamation. Optionally writes JSONL observations to `$KURA_DST_TRACE` for `everystate conform`.
#[tokio::test]
async fn dst_export_conform_trace() {
    let store = FaultyCasStore::new(2026);
    let base_now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
        + 2_000;
    let clock = Arc::new(FakeClock::new(base_now_ms));

    let writer_a = Kura::open_with_store_and_clock(
        dst_config(false, Some(1)),
        store.for_actor("A"),
        clock.clone(),
    )
    .await
    .unwrap();
    store.mark_actor_read_only("replica");
    let replica = Kura::open_with_store_and_clock(
        dst_config(true, None),
        store.for_actor("replica"),
        clock.clone(),
    )
    .await
    .unwrap();

    let mut tracer = ConformTracer::new();
    let (cur0, _) = store.read_current_manifest().await.unwrap();
    tracer.map_nonce(&cur0.fence_nonce, "A");

    let mut acked = BTreeSet::new();
    let expired = BTreeSet::new();

    // State 0 (Init): Writer A active at gen 0, Writer B unstarted, replica at gen 0.
    tracer
        .record(None, &store, &writer_a, None, &replica, &acked, &expired)
        .await;

    // Step 1: Writer A ingests w1 with a DROPPED PUT response after S3 commits!
    //         Catalog reconciles via GET, adopts new ETag, and acknowledges w1 cleanly.
    store.force_next_current_fault(FaultAction::DropResponseAfterCommit);
    let r1 = writer_a
        .ingest(SpanBatch {
            batch_id: Some("conform-b1".into()),
            spans: vec![make_dst_span(1, 101, clock.now_ms(), "w1")],
        })
        .await
        .unwrap();
    let sym1 = tracer.sym_for_run(&r1.run_id, RunKind::Wal);
    acked.insert(sym1);
    tracer
        .record(None, &store, &writer_a, None, &replica, &acked, &expired)
        .await;

    // Step 2: Replica refreshes to gen 1 (sees w1).
    assert!(replica.refresh_replica().await.unwrap());
    tracer
        .record(
            Some("ReplicaRefresh"),
            &store,
            &writer_a,
            None,
            &replica,
            &acked,
            &expired,
        )
        .await;

    // Step 3: Writer A ingests w2 cleanly (proving single lost response never wedged A!).
    let r2 = writer_a
        .ingest(SpanBatch {
            batch_id: Some("conform-b2".into()),
            spans: vec![make_dst_span(2, 102, clock.now_ms(), "w2")],
        })
        .await
        .unwrap();
    let sym2 = tracer.sym_for_run(&r2.run_id, RunKind::Wal);
    acked.insert(sym2);
    tracer
        .record(None, &store, &writer_a, None, &replica, &acked, &expired)
        .await;

    // Step 4: Reader pins gen 2 on Writer A; Writer A compacts {w1, w2} -> c1 (gen 3).
    let pin_a = writer_a.pin_manifest();
    tracer
        .record(
            Some("ReaderPin"),
            &store,
            &writer_a,
            None,
            &replica,
            &acked,
            &expired,
        )
        .await;
    let rep = writer_a.compact_all().await.unwrap();
    assert_eq!(rep.output_runs, 1);
    tracer
        .record(None, &store, &writer_a, None, &replica, &acked, &expired)
        .await;

    // Step 5: Writer B takes over CURRENT (fencing A, inheriting persisted retired {w1, w2}).
    let writer_b = Kura::open_with_store_and_clock(
        dst_config(false, Some(1)),
        store.for_actor("B"),
        clock.clone(),
    )
    .await
    .unwrap();
    let (cur_b, _) = store.read_current_manifest().await.unwrap();
    tracer.map_nonce(&cur_b.fence_nonce, "B");
    store.mark_actor_fenced("A");
    tracer
        .record(
            Some("WriterBOpen"),
            &store,
            &writer_a,
            Some(&writer_b),
            &replica,
            &acked,
            &expired,
        )
        .await;

    // Step 6: Writer A attempts an ingest (w3) -> gets fenced out, MUST NOT delete anything!
    let err = writer_a
        .ingest(SpanBatch {
            batch_id: Some("conform-b3-fenced".into()),
            spans: vec![make_dst_span(3, 103, clock.now_ms(), "w3")],
        })
        .await;
    assert!(err.is_err());
    assert!(writer_a.is_fenced_out());
    tracer
        .record(
            None,
            &store,
            &writer_a,
            Some(&writer_b),
            &replica,
            &acked,
            &expired,
        )
        .await;

    // Step 7: Writer B runs orphan GC immediately (inside 30s grace window!):
    //         - Sweeps unreferenced w3 (created by fenced A) via fencing CAS
    //         - MUST preserve persisted in-grace retired runs w1 & w2!
    clock.advance_ms(2_000);
    let gc = writer_b.gc_and_retention().await.unwrap();
    assert_eq!(gc.orphans_deleted, 1);
    tracer
        .record(
            None,
            &store,
            &writer_a,
            Some(&writer_b),
            &replica,
            &acked,
            &expired,
        )
        .await;

    // Step 8: Replica catches up to gen 4 (sees c1), pin_a drops, grace elapses, Writer B reclaims w1 & w2!
    drop(pin_a);
    tracer
        .record(
            Some("ReaderUnpin"),
            &store,
            &writer_a,
            Some(&writer_b),
            &replica,
            &acked,
            &expired,
        )
        .await;
    assert!(replica.refresh_replica().await.unwrap());
    tracer
        .record(
            Some("ReplicaRefresh"),
            &store,
            &writer_a,
            Some(&writer_b),
            &replica,
            &acked,
            &expired,
        )
        .await;

    clock.advance_ms(GRACE_MS + 5_000);
    writer_b.reclaim_retired_now().await;
    tracer
        .record(
            None,
            &store,
            &writer_a,
            Some(&writer_b),
            &replica,
            &acked,
            &expired,
        )
        .await;

    // Verify both traces remain readable on Writer B and zero audit violations occurred.
    assert_eq!(writer_b.query_trace(TraceId(1)).await.unwrap().len(), 1);
    assert_eq!(writer_b.query_trace(TraceId(2)).await.unwrap().len(), 1);
    let (bad_puts, bad_dels) = store.audit_violations();
    assert!(bad_puts.is_empty() && bad_dels.is_empty());

    if let Ok(trace_path) = std::env::var("KURA_DST_TRACE") {
        let body = tracer.lines.join("\n") + "\n";
        std::fs::write(&trace_path, body).expect("write KURA_DST_TRACE");
    }
    assert!(tracer.lines.len() >= 9);

    replica.shutdown().await;
    writer_b.shutdown().await;
    writer_a.shutdown().await;
}
