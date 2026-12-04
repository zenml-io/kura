//! Sole owner of the authoritative `CURRENT` S3 manifest.
//!
//! All WAL commits and compactions update `CURRENT` via `If-Match` ETag CAS and atomically
//! swap the in-process `ArcSwap<Manifest>` BEFORE returning to callers.
//! - Ambiguous CAS outcomes (e.g. lost S3 response) are reconciled under `publish_gate` via
//!   strong `GET` before ever declaring failure or deleting an uploaded WAL object.
//! - Retired S3 run keys are tracked alongside `Weak<Manifest>` and deleted only once every
//!   pinned reader of the superseded snapshot has dropped (`strong_count() == 0`).

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arc_swap::ArcSwap;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;
use ulid::Ulid;

pub(crate) use crate::annotation_order::{
    effective_annotations, encode_annotations_zstd, load_all_annotations,
    stamped_annotation_batches,
};
use crate::feed::{stamp_floor, FeedTicket};
use crate::model::{Annotation, CommitReceipt, KuraError, Result};
use crate::run::RunRef;
use crate::store::{CasOutcome, RunIo};

const MANIFEST_FORMAT_VERSION: u16 = 2;
const MAX_RECENT_RECEIPTS: usize = 1_000;
const MAX_RECENT_OPS: usize = 256;
const MAX_REVOKED_RUN_IDS: usize = 4_096;

/// Wall-clock source for `retired_at_ms`, retention cutoffs, and deletion grace checks.
/// Production uses [`SystemClock`]; deterministic simulation tests inject a controllable fake clock.
pub(crate) trait Clock: Send + Sync {
    fn now_ms(&self) -> i64;
}

pub(crate) struct SystemClock;

impl Clock for SystemClock {
    fn now_ms(&self) -> i64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64
    }
}

/// Local grace start for a persisted `CURRENT.retired_runs` entry a handle has not tracked yet.
/// When `floor_at_now` is true, grace starts no earlier than `now_ms`: entries are stamped before
/// their `CURRENT` PUT is sent, so a PUT delayed past `deletion_grace` would otherwise land already
/// expired and either be deleted immediately by a writer or evicted immediately from a replica's
/// HTTP Range metadata. Revoked GDPR runs are never floored so pending physical purge finishes on
/// the next reclaim sweep without waiting an extra grace window.
fn local_retired_at_ms(floor_at_now: bool, persisted_ms: i64, now_ms: i64) -> i64 {
    if floor_at_now { persisted_ms.max(now_ms) } else { persisted_ms }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct BatchReceipt {
    pub batch_id: String,
    pub digest_hex: String,
    pub receipt: CommitReceipt,
}

/// Durable grace-period record persisted inside `CURRENT` whenever a run is removed from
/// `live_runs` (compaction or retention). Ensures a failover or restarted writer's orphan GC
/// never deletes a recently retired run out from under active replicas or draining readers.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct RetiredRunEntry {
    pub id: String,
    pub object_key: String,
    pub parquet_http_len: u64,
    pub retired_at_gen: u64,
    pub retired_at_ms: i64,
}

/// Immutable late-attached annotation batch object (`annotations/{ulid}.kannot`) referenced in `CURRENT`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct AnnotationRunRef {
    pub id: String,
    pub object_key: String,
    pub object_bytes: u64,
    pub count: u32,
    pub created_at_ms: i64,
    /// `CURRENT` generation whose CAS published this raw batch; every record in it gets this as
    /// its `commit_gen`. `None` for compaction/GDPR rewrites (v3 records carry their own
    /// positions) and for refs written before commit positions existed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commit_gen: Option<u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Manifest {
    pub version: u16,
    pub generation: u64,
    pub fence_nonce: String,
    pub live_runs: Vec<RunRef>,
    pub recent_receipts: VecDeque<BatchReceipt>,
    #[serde(default)]
    pub retired_runs: Vec<RetiredRunEntry>,
    #[serde(default)]
    pub annotation_runs: Vec<AnnotationRunRef>,
    /// Bounded operation receipts (`op_id` / caller `idempotency_key`) used for unambiguous
    /// lost-response reconciliation even across drop-only deletes and subsequent compactions.
    #[serde(default)]
    pub recent_ops: VecDeque<String>,
    /// Run IDs revoked immediately by GDPR/PII erasure; refused by `/v1/runs/{id}.parquet`
    /// even before physical object deletion completes.
    #[serde(default)]
    pub revoked_run_ids: Vec<String>,
    /// Change-feed horizon (`feed.rs`): every row with a stamp <= this has committed. Only rises.
    #[serde(default)]
    pub feed_safe_ms: Option<i64>,
}

impl Manifest {
    fn empty() -> Self {
        Self {
            version: MANIFEST_FORMAT_VERSION,
            generation: 0,
            fence_nonce: Ulid::new().to_string(),
            live_runs: Vec::new(),
            recent_receipts: VecDeque::new(),
            retired_runs: Vec::new(),
            annotation_runs: Vec::new(),
            recent_ops: VecDeque::new(),
            revoked_run_ids: Vec::new(),
            feed_safe_ms: None,
        }
    }

    fn record_op(&mut self, op_id: String) {
        if !self.recent_ops.iter().any(|x| x == &op_id) {
            self.recent_ops.push_back(op_id);
            while self.recent_ops.len() > MAX_RECENT_OPS {
                self.recent_ops.pop_front();
            }
        }
    }
}

struct PublisherState {
    etag: String,
    manifest: Manifest,
}

struct RetiredRunMeta {
    id: String,
    object_key: String,
    parquet_http_len: u64,
}

struct RetiredBatch {
    /// Generation of the manifest that removed these run keys. Any reader pinning
    /// a snapshot with `generation < retired_at_gen` may still need these objects.
    retired_at_gen: u64,
    retired_at_ms: i64,
    keys: Vec<String>,
    runs: Vec<RetiredRunMeta>,
}

#[derive(Default)]
struct RetirementState {
    active_snapshots: Vec<(u64, Weak<Manifest>)>,
    retired: Vec<RetiredBatch>,
    /// Explicit per-object pin counts for async HTTP Range reads targeting already-retired runs.
    retired_object_pins: HashMap<String, usize>,
    /// Keys currently being physically deleted; `pin_run_for_range` refuses these so a new reader
    /// cannot race with an in-flight S3 DELETE.
    deleting_keys: HashSet<String>,
}

/// RAII pin holding a `Manifest` snapshot and (for already-retired objects) an explicit per-key
/// pin so reclamation cannot delete the underlying object while an HTTP Range read is in flight.
pub(crate) struct RangePinGuard {
    _snap: Arc<Manifest>,
    retired_pin: Option<(Arc<std::sync::Mutex<RetirementState>>, String)>,
}

impl Drop for RangePinGuard {
    fn drop(&mut self) {
        if let Some((retirement, key)) = self.retired_pin.take() {
            let mut state = retirement.lock().unwrap();
            if let Some(cnt) = state.retired_object_pins.get_mut(&key) {
                if *cnt <= 1 {
                    state.retired_object_pins.remove(&key);
                } else {
                    *cnt -= 1;
                }
            }
        }
    }
}

enum ReconcileState {
    /// Another writer now owns `CURRENT`, but our write landed before the takeover.
    /// We MUST fence ourselves (never adopt the new writer's ETag/nonce), while optionally
    /// acknowledging the durable commit.
    CommittedThenFenced { live_generation: u64 },
    /// Another writer took over `CURRENT` and our write did NOT land.
    /// The ETag changed away from `expected_etag`, so any timed-out PUT can no longer apply.
    FencedOut,
    /// We still own `CURRENT` (`fence_nonce` matches) and our write IS present on S3.
    Committed { etag: String, manifest: Manifest },
    /// We still own `CURRENT`, our write is NOT present, and S3 has a newer ETag from
    /// an earlier lost response by this same writer. Safe to adopt and retry CAS.
    SameOwnerAdvanced { etag: String, manifest: Manifest },
    /// We still own `CURRENT`, our write is NOT present, and S3 STILL holds `expected_etag`.
    /// On an ambiguous transport error, the delayed PUT could still land against `expected_etag`,
    /// so the caller MUST NOT delete newly uploaded objects.
    UnchangedAtExpectedEtag,
}

pub(crate) struct WalPublishResult {
    pub receipt: CommitReceipt,
    /// False if an identical `batch_id` had already been committed concurrently,
    /// meaning the caller's newly uploaded WAL object is definitely unreferenced.
    pub used_uploaded_run: bool,
}

pub(crate) enum WalPublishError {
    /// Confirmed via S3 re-read that `run_id` is NOT in `CURRENT` and `expected_etag` is
    /// no longer eligible; safe to delete the uploaded WAL object.
    ConfirmedNotPublished(KuraError),
    /// Could not confirm state on S3, or `expected_etag` is still live so a delayed PUT
    /// might still apply; caller MUST NOT delete the uploaded WAL object.
    Uncertain(KuraError),
}

pub(crate) struct Catalog {
    io: Arc<RunIo>,
    current_key: String,
    read_only: bool,
    deletion_grace: Duration,
    clock: Arc<dyn Clock>,
    view: ArcSwap<Manifest>,
    publish_gate: Mutex<PublisherState>,
    /// Single mutex protecting BOTH superseded snapshot pins AND retired batches so publication
    /// and reclamation are strictly atomic with respect to each other.
    retirement: Arc<std::sync::Mutex<RetirementState>>,
    fenced_out: AtomicBool,
}

impl Catalog {
    /// Recover `CURRENT` from S3 and fence any stale writer via an atomic CAS before serving.
    /// Reconciles ambiguous startup transport errors so a lost response never fences the incumbent
    /// without starting the replacement.
    pub(crate) async fn open(io: Arc<RunIo>, deletion_grace: Duration) -> Result<Self> {
        Self::open_with_clock(io, deletion_grace, Arc::new(SystemClock)).await
    }

    pub(crate) async fn open_with_clock(
        io: Arc<RunIo>,
        deletion_grace: Duration,
        clock: Arc<dyn Clock>,
    ) -> Result<Self> {
        let current_key = io.prefixed_key("CURRENT");
        for _attempt in 0..4 {
            match io.get_with_etag(&current_key).await? {
                None => {
                    let initial = Manifest::empty();
                    let new_nonce = initial.fence_nonce.clone();
                    let body = encode_manifest(&initial)?;
                    match io.put_if_absent(&current_key, body).await {
                        Ok(CasOutcome::Stored { etag }) => {
                            return Ok(Self::from_initial(
                                io,
                                current_key,
                                false,
                                deletion_grace,
                                clock,
                                etag,
                                initial,
                            ));
                        }
                        Ok(CasOutcome::PreconditionFailed) => continue,
                        Err(orig_err) => {
                            if let Ok(Some((raw, live_etag))) = io.get_with_etag(&current_key).await {
                                if let Ok(live) = decode_manifest(&raw) {
                                    if live.fence_nonce == new_nonce {
                                        return Ok(Self::from_initial(
                                            io,
                                            current_key,
                                            false,
                                            deletion_grace,
                                            clock,
                                            live_etag,
                                            live,
                                        ));
                                    }
                                }
                            }
                            return Err(orig_err);
                        }
                    }
                }
                Some((raw, etag)) => {
                    let mut manifest = decode_manifest(&raw)?;
                    let new_nonce = Ulid::new().to_string();
                    manifest.version = MANIFEST_FORMAT_VERSION;
                    manifest.fence_nonce = new_nonce.clone();
                    // The fenced writer can commit nothing more, so every stamp it issued is settled.
                    if !manifest.live_runs.is_empty() || manifest.feed_safe_ms.is_some() {
                        manifest.feed_safe_ms = Some(stamp_floor(&manifest));
                    }
                    let body = encode_manifest(&manifest)?;
                    match io.put_if_match(&current_key, &etag, body).await {
                        Ok(CasOutcome::Stored { etag: new_etag }) => {
                            return Ok(Self::from_initial(
                                io,
                                current_key,
                                false,
                                deletion_grace,
                                clock,
                                new_etag,
                                manifest,
                            ));
                        }
                        Ok(CasOutcome::PreconditionFailed) => continue,
                        Err(orig_err) => {
                            if let Ok(Some((raw2, live_etag))) = io.get_with_etag(&current_key).await {
                                if let Ok(live) = decode_manifest(&raw2) {
                                    if live.fence_nonce == new_nonce {
                                        return Ok(Self::from_initial(
                                            io,
                                            current_key,
                                            false,
                                            deletion_grace,
                                            clock,
                                            live_etag,
                                            live,
                                        ));
                                    }
                                }
                            }
                            return Err(orig_err);
                        }
                    }
                }
            }
        }
        Err(KuraError::ManifestConflict(
            "failed to fence CURRENT manifest after retries".into(),
        ))
    }

    fn from_initial(
        io: Arc<RunIo>,
        current_key: String,
        read_only: bool,
        deletion_grace: Duration,
        clock: Arc<dyn Clock>,
        etag: String,
        manifest: Manifest,
    ) -> Self {
        // Seed local retirement tracking from persisted `CURRENT.retired_runs` so a failover or
        // restarted writer protects in-grace retired objects from orphan GC and finishes reclaiming
        // them cleanly once grace elapses.
        let now_ms = clock.now_ms();
        let revoked: HashSet<&str> = manifest.revoked_run_ids.iter().map(String::as_str).collect();
        io.set_revoked_runs(&manifest.revoked_run_ids);
        let mut initial_retired = Vec::with_capacity(manifest.retired_runs.len());
        for entry in &manifest.retired_runs {
            let floor = !read_only && !revoked.contains(entry.id.as_str());
            let runs = if entry.parquet_http_len > 0 {
                vec![RetiredRunMeta {
                    id: entry.id.clone(),
                    object_key: entry.object_key.clone(),
                    parquet_http_len: entry.parquet_http_len,
                }]
            } else {
                Vec::new()
            };
            initial_retired.push(RetiredBatch {
                retired_at_gen: entry.retired_at_gen,
                retired_at_ms: local_retired_at_ms(floor, entry.retired_at_ms, now_ms),
                keys: vec![entry.object_key.clone()],
                runs,
            });
        }
        Self {
            io,
            current_key,
            read_only,
            deletion_grace,
            clock,
            view: ArcSwap::from_pointee(manifest.clone()),
            publish_gate: Mutex::new(PublisherState { etag, manifest }),
            retirement: Arc::new(std::sync::Mutex::new(RetirementState {
                active_snapshots: Vec::new(),
                retired: initial_retired,
                retired_object_pins: HashMap::new(),
                deleting_keys: HashSet::new(),
            })),
            fenced_out: AtomicBool::new(false),
        }
    }

    /// Open `CURRENT` in stateless read-only replica mode: NEVER writes or fences `CURRENT`.
    /// Retains removed run metadata for `deletion_grace` across refreshes so in-flight HTTP Range
    /// / DuckDB queries against replicas do not 404 immediately after compaction.
    pub(crate) async fn open_read_only(io: Arc<RunIo>, deletion_grace: Duration) -> Result<Self> {
        Self::open_read_only_with_clock(io, deletion_grace, Arc::new(SystemClock)).await
    }

    pub(crate) async fn open_read_only_with_clock(
        io: Arc<RunIo>,
        deletion_grace: Duration,
        clock: Arc<dyn Clock>,
    ) -> Result<Self> {
        let current_key = io.prefixed_key("CURRENT");
        let (manifest, etag) = match io.get_with_etag(&current_key).await? {
            Some((raw, etag)) => (decode_manifest(&raw)?, etag),
            None => (Manifest::empty(), String::new()),
        };
        Ok(Self::from_initial(
            io,
            current_key,
            true,
            deletion_grace,
            clock,
            etag,
            manifest,
        ))
    }

    /// Prune already-reclaimed entries from `manifest.retired_runs` whose grace has elapsed,
    /// keeping `CURRENT` small while always preserving every run still inside grace or pinned.
    fn prune_manifest_retired(&self, manifest: &mut Manifest) {
        let now_ms = self.clock.now_ms();
        let grace_ms = self.deletion_grace.as_millis() as i64;
        let still_tracked = self.retired_keys_set();
        manifest.retired_runs.retain(|e| {
            let in_grace = now_ms.saturating_sub(e.retired_at_ms) < grace_ms;
            in_grace || still_tracked.contains(&e.object_key)
        });
        let still_retired_ids: HashSet<&str> = manifest
            .retired_runs
            .iter()
            .map(|e| e.id.as_str())
            .collect();
        manifest
            .revoked_run_ids
            .retain(|id| still_retired_ids.contains(id.as_str()));
        if manifest.revoked_run_ids.len() > MAX_REVOKED_RUN_IDS {
            let drop_n = manifest.revoked_run_ids.len() - MAX_REVOKED_RUN_IDS;
            manifest.revoked_run_ids.drain(0..drop_n);
        }
    }

    /// Install a new authoritative view atomically while recording both the superseded snapshot's
    /// weak pointer AND every run removed between `prev` and `next` (plus any persisted or
    /// explicit retired keys).
    fn install_view(&self, next: Manifest, explicit_retired_keys: Vec<String>) {
        let now_ms = self.clock.now_ms();
        let next_gen = next.generation;
        let next_live_ids: HashSet<String> = next.live_runs.iter().map(|r| r.id.clone()).collect();
        let next_ann_ids: HashSet<String> =
            next.annotation_runs.iter().map(|a| a.id.clone()).collect();
        let persisted_retired = next.retired_runs.clone();
        let revoked_ids: HashSet<String> = next.revoked_run_ids.iter().cloned().collect();
        // Before the swap, so `RunIo` refuses a revoked run's cache fills from the moment any
        // reader can see the new view (`RunIo::get_decoded_shared`).
        self.io.set_revoked_runs(&next.revoked_run_ids);
        let prev = self.view.swap(Arc::new(next));
        let prev_gen = prev.generation;

        // Automatically derive any runs or annotation batches dropped between `prev` and `next`
        // (covers adopted manifests after delayed compaction/retention/delete CAS AND replica refreshes!).
        let mut retired_keys: Vec<String> = explicit_retired_keys;
        let mut seen_keys: HashSet<String> = retired_keys.iter().cloned().collect();
        let mut retired_runs: Vec<RetiredRunMeta> = Vec::new();
        for r in &prev.live_runs {
            let removed = !next_live_ids.contains(&r.id) || seen_keys.contains(&r.object_key);
            if removed {
                if seen_keys.insert(r.object_key.clone()) {
                    retired_keys.push(r.object_key.clone());
                }
                retired_runs.push(RetiredRunMeta {
                    id: r.id.clone(),
                    object_key: r.object_key.clone(),
                    parquet_http_len: r.parquet_http_len(),
                });
            }
        }
        for a in &prev.annotation_runs {
            if !next_ann_ids.contains(&a.id) && seen_keys.insert(a.object_key.clone()) {
                retired_keys.push(a.object_key.clone());
            }
        }

        let weak = Arc::downgrade(&prev);
        drop(prev);

        // Single-mutex update ensures `reclaim_drained_retired` can NEVER observe a retired batch
        // without also observing the active snapshot weak pointer that references it.
        let mut state = self.retirement.lock().unwrap();
        state.active_snapshots.retain(|(_, w)| w.strong_count() > 0);
        if weak.strong_count() > 0 {
            state.active_snapshots.push((prev_gen, weak));
        }
        let mut already_tracked: HashSet<String> = state
            .retired
            .iter()
            .flat_map(|b| b.keys.iter().cloned())
            .collect();
        // Merge any persisted `CURRENT.retired_runs` we hadn't recorded locally yet.
        for entry in persisted_retired {
            if already_tracked.insert(entry.object_key.clone()) {
                let floor = !revoked_ids.contains(&entry.id)
                    && (!self.read_only || seen_keys.contains(&entry.object_key));
                let runs = if entry.parquet_http_len > 0 {
                    vec![RetiredRunMeta {
                        id: entry.id,
                        object_key: entry.object_key.clone(),
                        parquet_http_len: entry.parquet_http_len,
                    }]
                } else {
                    Vec::new()
                };
                state.retired.push(RetiredBatch {
                    retired_at_gen: entry.retired_at_gen,
                    retired_at_ms: local_retired_at_ms(floor, entry.retired_at_ms, now_ms),
                    keys: vec![entry.object_key],
                    runs,
                });
            }
        }
        let fresh_keys: Vec<String> = retired_keys
            .into_iter()
            .filter(|k| already_tracked.insert(k.clone()))
            .collect();
        let fresh_runs: Vec<RetiredRunMeta> = retired_runs
            .into_iter()
            .filter(|r| fresh_keys.contains(&r.object_key))
            .collect();
        if !fresh_keys.is_empty() || !fresh_runs.is_empty() {
            state.retired.push(RetiredBatch {
                retired_at_gen: next_gen,
                retired_at_ms: now_ms,
                keys: fresh_keys,
                runs: fresh_runs,
            });
        }
        // On read-only replicas, keep memory bounded by pruning grace-expired metadata entries
        // (replicas never issue S3 DELETEs).
        if self.read_only {
            let min_live_gen = state.active_snapshots.iter().map(|(g, _)| *g).min();
            let grace_ms = self.deletion_grace.as_millis() as i64;
            state.retired.retain(|b| {
                let readers_drained = min_live_gen.map_or(true, |mg| mg >= b.retired_at_gen);
                let grace_elapsed = now_ms.saturating_sub(b.retired_at_ms) >= grace_ms;
                !(readers_drained && grace_elapsed)
            });
        }
    }

    /// Look up `(object_key, parquet_http_len)` for a live run (or a recently retired run still
    /// protected inside its deletion grace window) for HTTP HEAD checks.
    pub(crate) fn lookup_run_for_range(&self, run_id: &str) -> Option<(String, u64)> {
        self.pin_run_for_range(run_id)
            .map(|(_, key, len)| (key, len))
    }

    /// Pin ONLY a currently live (non-retired, non-revoked) run in `CURRENT`.
    /// Used by `GET /v1/tail` so tail evaluation never falls back to retired runs that may
    /// predate a GDPR erasure of their compacted successor.
    pub(crate) fn pin_live_run(&self, run_id: &str) -> Option<Arc<Manifest>> {
        let snap = self.pin();
        if snap.revoked_run_ids.iter().any(|id| id == run_id) {
            return None;
        }
        if snap.live_runs.iter().any(|r| r.id == run_id) {
            Some(snap)
        } else {
            None
        }
    }

    /// True if `run_id` has been revoked by GDPR/PII erasure or is no longer live.
    pub(crate) fn is_run_revoked(&self, run_id: &str) -> bool {
        let snap = self.pin();
        snap.revoked_run_ids.iter().any(|id| id == run_id)
    }

    /// Pin the current `Manifest` snapshot alongside `(object_key, parquet_http_len)` so callers
    /// can hold the pin across async HTTP Range reads (preventing reclamation mid-read).
    /// Immediately refuses any run ID revoked by GDPR/PII erasure or reserved for physical delete.
    pub(crate) fn pin_run_for_range(&self, run_id: &str) -> Option<(RangePinGuard, String, u64)> {
        let snap = self.pin();
        if snap.revoked_run_ids.iter().any(|id| id == run_id) {
            return None;
        }
        if let Some(r) = snap.live_runs.iter().find(|r| r.id == run_id) {
            let guard = RangePinGuard {
                _snap: snap.clone(),
                retired_pin: None,
            };
            return Some((guard, r.object_key.clone(), r.parquet_http_len()));
        }
        let mut state = self.retirement.lock().unwrap();
        let mut found: Option<(String, u64)> = None;
        for batch in &state.retired {
            if let Some(m) = batch.runs.iter().find(|r| r.id == run_id && r.parquet_http_len > 0) {
                if !state.deleting_keys.contains(&m.object_key) {
                    found = Some((m.object_key.clone(), m.parquet_http_len));
                }
                break;
            }
        }
        let (key, len) = found?;
        *state.retired_object_pins.entry(key.clone()).or_insert(0) += 1;
        let guard = RangePinGuard {
            _snap: snap,
            retired_pin: Some((Arc::clone(&self.retirement), key.clone())),
        };
        Some((guard, key, len))
    }

    fn retired_keys_set(&self) -> HashSet<String> {
        let state = self.retirement.lock().unwrap();
        let mut out = HashSet::new();
        for batch in &state.retired {
            for k in &batch.keys {
                out.insert(k.clone());
            }
        }
        out
    }

    fn protected_keys_for_manifest(&self, manifest: &Manifest) -> HashSet<String> {
        let mut out = self.retired_keys_set();
        for run in &manifest.live_runs {
            out.insert(run.object_key.clone());
        }
        for entry in &manifest.retired_runs {
            out.insert(entry.object_key.clone());
        }
        for ann in &manifest.annotation_runs {
            out.insert(ann.object_key.clone());
        }
        out
    }

    /// Atomic replica refresh returning `Some((prev_manifest, next_manifest))` captured under
    /// `publish_gate` so concurrent callers never diff overlapping snapshots or emit duplicate events.
    /// Uses a lightweight `HEAD` check first so quiet periods transfer 0 manifest body bytes.
    /// Strictly restricted to `--read-only` instances so writers can never adopt another writer's fence.
    #[cfg(test)]
    pub(crate) async fn refresh_from_s3(&self) -> Result<bool> {
        Ok(self.refresh_from_s3_diff().await?.is_some())
    }

    pub(crate) async fn refresh_from_s3_diff(
        &self,
    ) -> Result<Option<(Arc<Manifest>, Arc<Manifest>)>> {
        if !self.read_only {
            return Err(KuraError::InvalidInput(
                "refresh_replica is only permitted on read-only instances".into(),
            ));
        }
        let mut gate = self.publish_gate.lock().await;
        let Some(live_etag) = self.io.head_etag(&self.current_key).await? else {
            return Ok(None);
        };
        if !gate.etag.is_empty() && gate.etag == live_etag {
            return Ok(None);
        }
        let Some((raw, fetched_etag)) = self.io.get_with_etag(&self.current_key).await? else {
            return Ok(None);
        };
        let manifest = decode_manifest(&raw)?;
        let prev = self.view.load_full();
        gate.etag = fetched_etag;
        gate.manifest = manifest.clone();
        self.install_view(manifest, Vec::new());
        let next = self.view.load_full();
        Ok(Some((prev, next)))
    }

    /// Strong-GET `CURRENT` under `publish_gate`, verify our `fence_nonce` still owns the prefix
    /// (fencing ourselves immediately if another writer took over), adopt any newer same-owner
    /// state, and return all live + locally-retired object keys that orphan GC must preserve.
    pub(crate) async fn verify_ownership_for_gc(&self) -> Result<HashSet<String>> {
        if self.read_only {
            return Err(KuraError::ReadOnly(
                "read-only replica cannot run GC".into(),
            ));
        }
        let mut gate = self.publish_gate.lock().await;
        if self.is_fenced_out() {
            return Err(KuraError::ManifestConflict(
                "writer fenced out by another owner".into(),
            ));
        }
        let Some((raw, live_etag)) = self.io.get_with_etag(&self.current_key).await? else {
            return Err(KuraError::ManifestConflict(
                "CURRENT manifest missing during GC ownership check".into(),
            ));
        };
        let live_manifest = decode_manifest(&raw)?;
        if live_manifest.fence_nonce != gate.manifest.fence_nonce {
            self.fenced_out.store(true, Ordering::Release);
            return Err(KuraError::ManifestConflict(
                "writer fenced out by another owner".into(),
            ));
        }
        if live_etag != gate.etag {
            gate.etag = live_etag;
            gate.manifest = live_manifest.clone();
            self.install_view(live_manifest, Vec::new());
        }
        Ok(self.protected_keys_for_manifest(&gate.manifest))
    }

    /// Orphan GC's fencing CAS, run after listing candidate orphans and BEFORE deleting any S3
    /// object. Returns the refreshed set of protected keys after the CAS commits so GC re-filters.
    pub(crate) async fn confirm_gc_ownership_cas(&self) -> Result<HashSet<String>> {
        let fenced = self.fencing_cas(None).await?;
        fenced.map(|(_, keys)| keys).ok_or_else(|| KuraError::Internal("GC fence skipped".into()))
    }

    /// Zero-match GDPR delete's fencing CAS. A bare GET of `CURRENT` would leave its ETag
    /// unchanged, so a delayed WAL/annotation PUT (still holding that ETag in `If-Match`) could
    /// land AFTER the delete was acknowledged and resurrect the erased trace. Returns
    /// `Some(new_generation)` once `CURRENT` advanced while still holding exactly the runs and
    /// annotations scanned at `scanned_gen`, or `None` when same-owner state moved (rescan).
    pub(crate) async fn fence_zero_match_delete(&self, scanned_gen: u64) -> Result<Option<u64>> {
        Ok(self.fencing_cas(Some(scanned_gen)).await?.map(|(generation, _)| generation))
    }

    /// Fencing no-op CAS on `CURRENT` (advancing `generation` & ETag). Guarantees:
    /// 1. We STILL own `fence_nonce` when it commits (no stale-writer takeover).
    /// 2. Any earlier delayed conditional PUT against an older ETag is now permanently invalidated.
    /// With `expected_gen`, returns `Ok(None)` instead of committing unless our view is still at
    /// that generation, and only accepts a reconciled commit whose runs/annotations match ours.
    async fn fencing_cas(&self, expected_gen: Option<u64>) -> Result<Option<(u64, HashSet<String>)>> {
        if self.read_only {
            return Err(KuraError::ReadOnly("read-only replica cannot fence CURRENT".into()));
        }
        let fenced_err = || KuraError::ManifestConflict("writer fenced out by another owner".into());
        let ids = |m: &Manifest| {
            let runs: Vec<String> = m.live_runs.iter().map(|r| r.id.clone()).collect();
            (runs, m.annotation_runs.iter().map(|a| a.id.clone()).collect::<Vec<_>>())
        };
        let mut gate = self.publish_gate.lock().await;
        for _attempt in 0..2 {
            if self.is_fenced_out() {
                return Err(fenced_err());
            }
            if expected_gen.is_some_and(|g| g != gate.manifest.generation) {
                return Ok(None);
            }
            let expected_etag = gate.etag.clone();
            let our_nonce = gate.manifest.fence_nonce.clone();
            let target_gen = gate.manifest.generation + 1;
            let mut next = gate.manifest.clone();
            next.generation = target_gen;
            // Zero-match delete advances only the generation so it never prunes or caps
            // `revoked_run_ids` while an earlier revoked run is still pinned on disk.
            if expected_gen.is_none() {
                self.prune_manifest_retired(&mut next);
            }
            let body = encode_manifest(&next)?;
            let ours = expected_gen.map(|_| ids(&next));
            let landed = |m: &Manifest| {
                m.generation >= target_gen && ours.as_ref().is_none_or(|o| ids(m) == *o)
            };

            let reconciled = match self.io.put_if_match(&self.current_key, &expected_etag, body).await {
                Ok(CasOutcome::Stored { etag: new_etag }) => {
                    gate.etag = new_etag;
                    gate.manifest = next.clone();
                    self.install_view(next, Vec::new());
                    return Ok(Some((target_gen, self.protected_keys_for_manifest(&gate.manifest))));
                }
                Ok(CasOutcome::PreconditionFailed) => {
                    match self.reconcile_current(&our_nonce, &expected_etag, landed).await? {
                        ReconcileState::UnchangedAtExpectedEtag => {
                            return Err(KuraError::ManifestConflict(
                                "CURRENT unchanged after 412 during fencing CAS".into(),
                            ));
                        }
                        state => state,
                    }
                }
                // Ambiguous transport error: if `CURRENT` still holds `expected_etag`, a delayed
                // PUT may still land against it, so NEVER report the fence as done.
                Err(orig_err) => match self.reconcile_current(&our_nonce, &expected_etag, landed).await {
                    Ok(ReconcileState::UnchangedAtExpectedEtag) | Err(_) => return Err(orig_err),
                    Ok(state) => state,
                },
            };
            match reconciled {
                ReconcileState::Committed { etag, manifest } => {
                    let generation = manifest.generation;
                    gate.etag = etag;
                    gate.manifest = manifest.clone();
                    self.install_view(manifest, Vec::new());
                    return Ok(Some((generation, self.protected_keys_for_manifest(&gate.manifest))));
                }
                ReconcileState::SameOwnerAdvanced { etag, manifest } => {
                    gate.etag = etag;
                    gate.manifest = manifest.clone();
                    self.install_view(manifest, Vec::new());
                    if expected_gen.is_some_and(|g| g != gate.manifest.generation) {
                        return Ok(None);
                    }
                }
                ReconcileState::CommittedThenFenced { .. } | ReconcileState::FencedOut => {
                    return Err(fenced_err());
                }
                ReconcileState::UnchangedAtExpectedEtag => unreachable!("handled above"),
            }
        }
        Err(KuraError::ManifestConflict("failed to commit fencing CAS on CURRENT after retry".into()))
    }

    /// Atomically expire any live runs whose `max_start_ms < cutoff_ms` via `CURRENT` CAS,
    /// reconciling lost responses and deferring S3 object deletion until all pinned readers
    /// (across all generations) AND the replica grace window finish.
    pub(crate) async fn expire_runs_older_than(&self, cutoff_ms: i64) -> Result<usize> {
        if self.read_only {
            return Err(KuraError::ReadOnly(
                "read-only replica cannot expire runs".into(),
            ));
        }
        let mut gate = self.publish_gate.lock().await;
        for _attempt in 0..2 {
            if self.is_fenced_out() {
                return Err(KuraError::ManifestConflict(
                    "writer fenced out by another owner".into(),
                ));
            }
            let mut keep = Vec::with_capacity(gate.manifest.live_runs.len());
            let mut retired_keys = Vec::new();
            let mut new_retired_entries = Vec::new();
            let prev_gen = gate.manifest.generation;
            let next_gen = prev_gen + 1;
            let now_ms = self.clock.now_ms();
            for run in &gate.manifest.live_runs {
                if run.retention_timestamp_ms() < cutoff_ms {
                    retired_keys.push(run.object_key.clone());
                    new_retired_entries.push(RetiredRunEntry {
                        id: run.id.clone(),
                        object_key: run.object_key.clone(),
                        parquet_http_len: run.parquet_http_len(),
                        retired_at_gen: next_gen,
                        retired_at_ms: now_ms,
                    });
                } else {
                    keep.push(run.clone());
                }
            }
            if retired_keys.is_empty() {
                return Ok(0);
            }
            let expired_count = retired_keys.len();
            let expected_etag = gate.etag.clone();
            let our_nonce = gate.manifest.fence_nonce.clone();
            let op_id = format!("expire:{}", Ulid::new());
            let mut next = gate.manifest.clone();
            next.version = MANIFEST_FORMAT_VERSION;
            next.generation = next_gen;
            next.live_runs = keep;
            next.record_op(op_id.clone());
            self.prune_manifest_retired(&mut next);
            next.retired_runs.extend(new_retired_entries);
            let body = encode_manifest(&next)?;

            let change_present = |m: &Manifest| -> bool {
                m.recent_ops.iter().any(|x| x == &op_id)
            };

            match self.io.put_if_match(&self.current_key, &expected_etag, body).await {
                Ok(CasOutcome::Stored { etag: new_etag }) => {
                    gate.etag = new_etag;
                    gate.manifest = next.clone();
                    self.install_view(next, retired_keys);
                    return Ok(expired_count);
                }
                Ok(CasOutcome::PreconditionFailed) => {
                    match self
                        .reconcile_current(&our_nonce, &expected_etag, change_present)
                        .await?
                    {
                        ReconcileState::Committed { etag, manifest } => {
                            gate.etag = etag;
                            gate.manifest = manifest.clone();
                            self.install_view(manifest, retired_keys);
                            return Ok(expired_count);
                        }
                        ReconcileState::CommittedThenFenced { .. } => {
                            return Ok(expired_count);
                        }
                        ReconcileState::SameOwnerAdvanced { etag, manifest } => {
                            gate.etag = etag;
                            gate.manifest = manifest.clone();
                            self.install_view(manifest, Vec::new());
                            continue;
                        }
                        ReconcileState::FencedOut => {
                            return Err(KuraError::ManifestConflict(
                                "writer fenced out during retention expiry".into(),
                            ));
                        }
                        ReconcileState::UnchangedAtExpectedEtag => {
                            return Err(KuraError::ManifestConflict(
                                "CURRENT modified concurrently during retention expiry".into(),
                            ));
                        }
                    }
                }
                Err(orig_err) => {
                    match self
                        .reconcile_current(&our_nonce, &expected_etag, change_present)
                        .await
                    {
                        Ok(ReconcileState::Committed { etag, manifest }) => {
                            gate.etag = etag;
                            gate.manifest = manifest.clone();
                            self.install_view(manifest, retired_keys);
                            return Ok(expired_count);
                        }
                        Ok(ReconcileState::CommittedThenFenced { .. }) => {
                            return Ok(expired_count);
                        }
                        Ok(ReconcileState::SameOwnerAdvanced { etag, manifest }) => {
                            gate.etag = etag;
                            gate.manifest = manifest.clone();
                            self.install_view(manifest, Vec::new());
                            continue;
                        }
                        Ok(ReconcileState::FencedOut) => {
                            return Err(KuraError::ManifestConflict(
                                "writer fenced out during retention expiry".into(),
                            ));
                        }
                        Ok(ReconcileState::UnchangedAtExpectedEtag) | Err(_) => {
                            return Err(orig_err);
                        }
                    }
                }
            }
        }
        Err(KuraError::ManifestConflict(
            "failed to expire runs via CURRENT CAS after retry".into(),
        ))
    }

    pub(crate) fn is_fenced_out(&self) -> bool {
        self.fenced_out.load(Ordering::Acquire)
    }

    pub(crate) fn now_ms(&self) -> i64 {
        self.clock.now_ms()
    }

    /// Pin the current immutable snapshot (lock-free, O(1)).
    pub(crate) fn pin(&self) -> Arc<Manifest> {
        self.view.load_full()
    }

    pub(crate) fn check_receipt(
        &self,
        batch_id: &str,
        digest_hex: &str,
    ) -> Result<Option<CommitReceipt>> {
        let snap = self.pin();
        for rec in &snap.recent_receipts {
            if rec.batch_id == batch_id {
                if rec.digest_hex == digest_hex {
                    return Ok(Some(rec.receipt.clone()));
                }
                return Err(KuraError::InvalidInput(format!(
                    "batch_id '{batch_id}' reused with different payload digest"
                )));
            }
        }
        Ok(None)
    }

    /// Reconcile an ambiguous or conflicted CAS outcome against live S3 `CURRENT`.
    /// ALWAYS checks `fence_nonce` FIRST so a fenced writer can never adopt the new writer's ETag.
    async fn reconcile_current<F>(
        &self,
        our_fence_nonce: &str,
        expected_etag: &str,
        change_present: F,
    ) -> Result<ReconcileState>
    where
        F: Fn(&Manifest) -> bool,
    {
        let Some((raw, live_etag)) = self.io.get_with_etag(&self.current_key).await? else {
            return Err(KuraError::CorruptData(
                "CURRENT manifest disappeared during reconciliation".into(),
            ));
        };
        let live_manifest = decode_manifest(&raw)?;
        let present = change_present(&live_manifest);

        if live_manifest.fence_nonce != our_fence_nonce {
            self.fenced_out.store(true, Ordering::Release);
            return if present {
                Ok(ReconcileState::CommittedThenFenced {
                    live_generation: live_manifest.generation,
                })
            } else {
                Ok(ReconcileState::FencedOut)
            };
        }

        if present {
            Ok(ReconcileState::Committed {
                etag: live_etag,
                manifest: live_manifest,
            })
        } else if live_etag != expected_etag {
            Ok(ReconcileState::SameOwnerAdvanced {
                etag: live_etag,
                manifest: live_manifest,
            })
        } else {
            Ok(ReconcileState::UnchangedAtExpectedEtag)
        }
    }

    /// Atomically publish one newly uploaded WAL run into `CURRENT` and install the new `ArcSwap` view.
    /// Automatically recovers from a stale local ETag when S3 still bears our `fence_nonce`,
    /// never un-fences a fenced writer, and never signals safe WAL deletion while `expected_etag`
    /// remains eligible for a delayed conditional PUT.
    /// `feed` is settled while `publish_gate` is still held, so the next publish sees it done.
    pub(crate) async fn publish_wal(&self, run_ref: RunRef, batch_id: Option<String>, digest_hex: String, feed: Option<&mut FeedTicket>) -> std::result::Result<WalPublishResult, WalPublishError> {
        let mut gate = self.publish_gate.lock().await;
        let res = self.publish_wal_locked(&mut gate, run_ref, batch_id, digest_hex, feed.as_deref()).await;
        if let Some(f) = feed { f.settle(&res); }
        res
    }

    async fn publish_wal_locked(
        &self,
        gate: &mut tokio::sync::MutexGuard<'_, PublisherState>,
        run_ref: RunRef,
        batch_id: Option<String>,
        digest_hex: String,
        feed: Option<&FeedTicket>,
    ) -> std::result::Result<WalPublishResult, WalPublishError> {
        for _attempt in 0..2 {
            if self.is_fenced_out() {
                // A fenced writer must never issue S3 DELETEs (leave any unreferenced WAL to the
                // new active writer's orphan GC).
                return Err(WalPublishError::Uncertain(
                    KuraError::ManifestConflict("writer fenced out by another owner".into()),
                ));
            }

            if let Some(ref bid) = batch_id {
                for rec in &gate.manifest.recent_receipts {
                    if rec.batch_id == *bid {
                        if rec.digest_hex == digest_hex {
                            return Ok(WalPublishResult {
                                receipt: rec.receipt.clone(),
                                used_uploaded_run: false,
                            });
                        }
                        return Err(WalPublishError::ConfirmedNotPublished(
                            KuraError::InvalidInput(format!(
                                "batch_id '{bid}' reused with different payload digest"
                            )),
                        ));
                    }
                }
            }

            let expected_etag = gate.etag.clone();
            let our_nonce = gate.manifest.fence_nonce.clone();
            let mut next = gate.manifest.clone();
            next.generation += 1;
            if let Some(safe) = feed.map(FeedTicket::safe_point) {
                next.feed_safe_ms = Some(next.feed_safe_ms.map_or(safe, |p| p.max(safe)));
            }
            let run_id = run_ref.id.clone();
            let receipt = CommitReceipt {
                run_id: run_id.clone(),
                generation: next.generation,
                spans_accepted: run_ref.row_count as usize,
                object_bytes: run_ref.object_bytes,
            };
            // Commit-order tie-break key for span dedup: the generation this CAS writes (recomputed
            // on every SameOwnerAdvanced retry, like `AnnotationRunRef.commit_gen`).
            next.live_runs.push(RunRef { commit_gen: next.generation, ..run_ref.clone() });
            self.prune_manifest_retired(&mut next);
            if let Some(ref bid) = batch_id {
                next.recent_receipts.push_back(BatchReceipt {
                    batch_id: bid.clone(),
                    digest_hex: digest_hex.clone(),
                    receipt: receipt.clone(),
                });
                while next.recent_receipts.len() > MAX_RECENT_RECEIPTS {
                    next.recent_receipts.pop_front();
                }
            }

            let body =
                encode_manifest(&next).map_err(WalPublishError::ConfirmedNotPublished)?;
            let run_present = |m: &Manifest| m.live_runs.iter().any(|r| r.id == run_id);

            match self.io.put_if_match(&self.current_key, &expected_etag, body).await {
                Ok(CasOutcome::Stored { etag: new_etag }) => {
                    gate.etag = new_etag;
                    gate.manifest = next.clone();
                    self.install_view(next, Vec::new());
                    return Ok(WalPublishResult {
                        receipt,
                        used_uploaded_run: true,
                    });
                }
                Ok(CasOutcome::PreconditionFailed) => {
                    match self
                        .reconcile_current(&our_nonce, &expected_etag, run_present)
                        .await
                    {
                        Ok(ReconcileState::Committed { etag, manifest }) => {
                            let committed_gen = manifest.generation;
                            gate.etag = etag;
                            gate.manifest = manifest.clone();
                            self.install_view(manifest, Vec::new());
                            return Ok(WalPublishResult {
                                receipt: CommitReceipt {
                                    generation: committed_gen,
                                    ..receipt
                                },
                                used_uploaded_run: true,
                            });
                        }
                        Ok(ReconcileState::CommittedThenFenced { live_generation }) => {
                            return Ok(WalPublishResult {
                                receipt: CommitReceipt {
                                    generation: live_generation,
                                    ..receipt
                                },
                                used_uploaded_run: true,
                            });
                        }
                        Ok(ReconcileState::SameOwnerAdvanced { etag, manifest }) => {
                            gate.etag = etag;
                            gate.manifest = manifest.clone();
                            self.install_view(manifest, Vec::new());
                            continue;
                        }
                        Ok(ReconcileState::FencedOut) => {
                            // CRITICAL: Never delete on FencedOut! Our PUT may have landed before
                            // takeover and been compacted/expired into the new writer's grace queue.
                            return Err(WalPublishError::Uncertain(
                                KuraError::ManifestConflict(
                                    "CURRENT modified concurrently by another writer".into(),
                                ),
                            ));
                        }
                        Ok(ReconcileState::UnchangedAtExpectedEtag) => {
                            return Err(WalPublishError::Uncertain(KuraError::ManifestConflict(
                                "CURRENT returned 412 while expected ETag stayed unchanged".into(),
                            )));
                        }
                        Err(e) => return Err(WalPublishError::Uncertain(e)),
                    }
                }
                Err(orig_err) => {
                    // Ambiguous transport/timeout error: reconcile against live CURRENT.
                    match self
                        .reconcile_current(&our_nonce, &expected_etag, run_present)
                        .await
                    {
                        Ok(ReconcileState::Committed { etag, manifest }) => {
                            let committed_gen = manifest.generation;
                            gate.etag = etag;
                            gate.manifest = manifest.clone();
                            self.install_view(manifest, Vec::new());
                            return Ok(WalPublishResult {
                                receipt: CommitReceipt {
                                    generation: committed_gen,
                                    ..receipt
                                },
                                used_uploaded_run: true,
                            });
                        }
                        Ok(ReconcileState::CommittedThenFenced { live_generation }) => {
                            return Ok(WalPublishResult {
                                receipt: CommitReceipt {
                                    generation: live_generation,
                                    ..receipt
                                },
                                used_uploaded_run: true,
                            });
                        }
                        Ok(ReconcileState::SameOwnerAdvanced { etag, manifest }) => {
                            // Our previous lost response moved the ETag forward; adopt live state
                            // so this writer never wedges, and retry once!
                            gate.etag = etag;
                            gate.manifest = manifest.clone();
                            self.install_view(manifest, Vec::new());
                            continue;
                        }
                        Ok(ReconcileState::FencedOut) => {
                            // CRITICAL: Never delete on FencedOut! Our PUT may have landed before
                            // takeover and been compacted/expired into the new writer's grace queue.
                            return Err(WalPublishError::Uncertain(orig_err));
                        }
                        Ok(ReconcileState::UnchangedAtExpectedEtag) | Err(_) => {
                            // CRITICAL: `expected_etag` is still live on S3 (or S3 is unreachable).
                            // The timed-out PUT may still arrive and succeed against `expected_etag`.
                            // Caller MUST keep the WAL object intact!
                            return Err(WalPublishError::Uncertain(orig_err));
                        }
                    }
                }
            }
        }
        Err(WalPublishError::Uncertain(KuraError::ManifestConflict(
            "failed to publish WAL into CURRENT after retry".into(),
        )))
    }

    /// Release a stamped batch (`feed.rs`). When it did not publish and was the last batch in
    /// flight, raise `CURRENT.feed_safe_ms` to the newest stamp with one data-only CAS (no run,
    /// receipt or retirement changes), so rows a concurrent batch committed above the old horizon
    /// do not wait for the next ingest. Best effort: a lost response, a fence or a 412 from
    /// another owner leaves the horizon to the next WAL publish.
    pub(crate) async fn finish_feed(&self, mut ticket: FeedTicket) {
        let mut gate = self.publish_gate.lock().await;
        let Some(target) = ticket.release() else { return };
        for _attempt in 0..2 {
            if self.is_fenced_out() || gate.manifest.feed_safe_ms.is_some_and(|p| p >= target) {
                return;
            }
            let (expected_etag, our_nonce) = (gate.etag.clone(), gate.manifest.fence_nonce.clone());
            let mut next = gate.manifest.clone();
            next.generation += 1;
            next.feed_safe_ms = Some(target);
            let Ok(body) = encode_manifest(&next) else { return };
            match self.io.put_if_match(&self.current_key, &expected_etag, body).await {
                Ok(CasOutcome::Stored { etag }) => {
                    gate.etag = etag;
                    gate.manifest = next.clone();
                    self.install_view(next, Vec::new());
                    return;
                }
                Ok(CasOutcome::PreconditionFailed) => {
                    let raised = |m: &Manifest| m.feed_safe_ms.is_some_and(|p| p >= target);
                    match self.reconcile_current(&our_nonce, &expected_etag, raised).await {
                        Ok(ReconcileState::Committed { etag, manifest } | ReconcileState::SameOwnerAdvanced { etag, manifest }) => {
                            gate.etag = etag;
                            gate.manifest = manifest.clone();
                            self.install_view(manifest, Vec::new());
                        }
                        _ => return,
                    }
                }
                Err(_) => return,
            }
        }
    }

    /// Atomically replace exactly `replaced_ids` with `new_runs` while carrying forward any
    /// WAL runs appended concurrently during compaction. Defers deletion of retired S3 keys
    /// until every pinned reader across all prior generations AND the replica grace window finish.
    pub(crate) async fn publish_compaction(
        &self,
        replaced_ids: &[String],
        new_runs: Vec<RunRef>,
    ) -> Result<u64> {
        // When span dedup dropped every input row, `new_runs` is empty and no output id can prove a
        // lost / 412 CAS landed, so the CAS records this unique op id in `CURRENT.recent_ops`.
        // Compactions with outputs skip it so they never shorten the annotation idempotency window.
        let op_id = format!("compact:{}", Ulid::new());
        let mut gate = self.publish_gate.lock().await;
        for _attempt in 0..2 {
            if self.is_fenced_out() {
                return Err(KuraError::ManifestConflict(
                    "writer fenced out by another owner".into(),
                ));
            }

            let replace_set: HashSet<&str> = replaced_ids.iter().map(String::as_str).collect();
            let present: HashSet<&str> = gate
                .manifest
                .live_runs
                .iter()
                .map(|r| r.id.as_str())
                .collect();
            for id in &replace_set {
                if !present.contains(id) {
                    return Err(KuraError::ManifestConflict(format!(
                        "compaction input run '{id}' no longer live"
                    )));
                }
            }

            let new_ids: Vec<String> = new_runs.iter().map(|r| r.id.clone()).collect();
            let mut retired_keys = Vec::new();
            let mut new_retired_entries = Vec::new();
            let next_gen = gate.manifest.generation + 1;
            let now_ms = self.clock.now_ms();
            let mut next_live = Vec::with_capacity(
                gate.manifest
                    .live_runs
                    .len()
                    .saturating_sub(replace_set.len())
                    + new_runs.len(),
            );
            next_live.extend(new_runs.iter().cloned());
            for run in &gate.manifest.live_runs {
                if replace_set.contains(run.id.as_str()) {
                    retired_keys.push(run.object_key.clone());
                    new_retired_entries.push(RetiredRunEntry {
                        id: run.id.clone(),
                        object_key: run.object_key.clone(),
                        parquet_http_len: run.parquet_http_len(),
                        retired_at_gen: next_gen,
                        retired_at_ms: now_ms,
                    });
                } else {
                    next_live.push(run.clone());
                }
            }

            let expected_etag = gate.etag.clone();
            let our_nonce = gate.manifest.fence_nonce.clone();
            let mut next = gate.manifest.clone();
            next.generation = next_gen;
            next.live_runs = next_live;
            if new_ids.is_empty() {
                next.version = MANIFEST_FORMAT_VERSION;
                next.record_op(op_id.clone());
            }
            self.prune_manifest_retired(&mut next);
            next.retired_runs.extend(new_retired_entries);
            let body = encode_manifest(&next)?;

            // Never vacuous: with no outputs, only our op id (and every input gone) proves the CAS
            // landed. Treating an empty output list as present would install retired keys for
            // inputs that are still live in `CURRENT`, and reclaim would then delete them.
            let all_new_present = |m: &Manifest| -> bool {
                if new_ids.is_empty() {
                    m.recent_ops.iter().any(|x| x == &op_id)
                        && replaced_ids.iter().all(|id| m.live_runs.iter().all(|r| r.id != *id))
                } else {
                    new_ids.iter().all(|id| m.live_runs.iter().any(|r| r.id == *id))
                }
            };

            match self.io.put_if_match(&self.current_key, &expected_etag, body).await {
                Ok(CasOutcome::Stored { etag: new_etag }) => {
                    let generation = next.generation;
                    gate.etag = new_etag;
                    gate.manifest = next.clone();
                    self.install_view(next, retired_keys);
                    return Ok(generation);
                }
                Ok(CasOutcome::PreconditionFailed) => {
                    match self
                        .reconcile_current(&our_nonce, &expected_etag, all_new_present)
                        .await?
                    {
                        ReconcileState::Committed { etag, manifest } => {
                            let generation = manifest.generation;
                            gate.etag = etag;
                            gate.manifest = manifest.clone();
                            self.install_view(manifest, retired_keys);
                            return Ok(generation);
                        }
                        ReconcileState::CommittedThenFenced { live_generation } => {
                            return Ok(live_generation);
                        }
                        ReconcileState::SameOwnerAdvanced { etag, manifest } => {
                            gate.etag = etag;
                            gate.manifest = manifest.clone();
                            self.install_view(manifest, Vec::new());
                            continue;
                        }
                        ReconcileState::FencedOut | ReconcileState::UnchangedAtExpectedEtag => {
                            return Err(KuraError::ManifestConflict(
                                "CURRENT modified concurrently during compaction CAS".into(),
                            ));
                        }
                    }
                }
                Err(orig_err) => {
                    match self
                        .reconcile_current(&our_nonce, &expected_etag, all_new_present)
                        .await
                    {
                        Ok(ReconcileState::Committed { etag, manifest }) => {
                            let generation = manifest.generation;
                            gate.etag = etag;
                            gate.manifest = manifest.clone();
                            self.install_view(manifest, retired_keys);
                            return Ok(generation);
                        }
                        Ok(ReconcileState::CommittedThenFenced { live_generation }) => {
                            return Ok(live_generation);
                        }
                        Ok(ReconcileState::SameOwnerAdvanced { etag, manifest }) => {
                            gate.etag = etag;
                            gate.manifest = manifest.clone();
                            self.install_view(manifest, Vec::new());
                            continue;
                        }
                        Ok(ReconcileState::FencedOut) => {
                            return Err(KuraError::ManifestConflict(
                                "writer fenced out during compaction CAS".into(),
                            ));
                        }
                        Ok(ReconcileState::UnchangedAtExpectedEtag) | Err(_) => {
                            return Err(orig_err);
                        }
                    }
                }
            }
        }
        Err(KuraError::ManifestConflict(
            "failed to publish compaction into CURRENT after retry".into(),
        ))
    }

    /// Atomically append one immutable annotation batch (`annotations/{ulid}.kannot`) to `CURRENT`.
    /// When `idempotency_key` is supplied and already present in `recent_ops`, returns `(gen, false)`
    /// without publishing a duplicate batch. (Tests; the engine calls `publish_annotations_at`.)
    #[cfg(test)]
    pub(crate) async fn publish_annotations(&self, ann_ref: AnnotationRunRef, idempotency_key: Option<&str>) -> Result<(u64, bool)> {
        self.publish_annotations_at(ann_ref, idempotency_key, None).await
    }

    /// `publish_annotations` that, with `strict_expected_gen: Some(g)` (`?skip_missing=true`, whose
    /// targets were checked on generation `g`), publishes only onto `g`: if the writer's manifest is
    /// at any other generation, before the PUT or after a 412 / lost response reconciled as
    /// `SameOwnerAdvanced` (installed as usual), it answers `ManifestConflict` without writing, so
    /// the caller re-checks its targets on the newer manifest. An already-committed key still wins.
    pub(crate) async fn publish_annotations_at(
        &self,
        ann_ref: AnnotationRunRef,
        idempotency_key: Option<&str>,
        strict_expected_gen: Option<u64>,
    ) -> Result<(u64, bool)> {
        if self.read_only {
            return Err(KuraError::ReadOnly(
                "read-only replica cannot publish annotations".into(),
            ));
        }
        let op_id = match idempotency_key {
            Some(k) if !k.trim().is_empty() => format!("ann-idem:{}", k.trim()),
            _ => format!("ann:{}", ann_ref.id),
        };
        let mut gate = self.publish_gate.lock().await;
        for _attempt in 0..2 {
            if self.is_fenced_out() {
                return Err(KuraError::ManifestConflict(
                    "writer fenced out by another owner".into(),
                ));
            }
            if gate.manifest.recent_ops.iter().any(|x| x == &op_id) {
                return Ok((gate.manifest.generation, false));
            }
            if let Some(g) = strict_expected_gen.filter(|g| *g != gate.manifest.generation) {
                return Err(KuraError::ManifestConflict(format!(
                    "annotation targets were checked on gen {g}, CURRENT is now gen {}; re-check required",
                    gate.manifest.generation
                )));
            }
            let expected_etag = gate.etag.clone();
            let our_nonce = gate.manifest.fence_nonce.clone();
            let ann_id = ann_ref.id.clone();
            let mut next = gate.manifest.clone();
            next.version = MANIFEST_FORMAT_VERSION;
            next.generation += 1;
            next.record_op(op_id.clone());
            self.prune_manifest_retired(&mut next);
            next.annotation_runs.push(AnnotationRunRef { commit_gen: Some(next.generation), ..ann_ref.clone() });
            let body = encode_manifest(&next)?;
            let present = |m: &Manifest| {
                m.recent_ops.iter().any(|x| x == &op_id)
                    || m.annotation_runs.iter().any(|a| a.id == ann_id)
            };

            match self.io.put_if_match(&self.current_key, &expected_etag, body).await {
                Ok(CasOutcome::Stored { etag: new_etag }) => {
                    let generation = next.generation;
                    gate.etag = new_etag;
                    gate.manifest = next.clone();
                    self.install_view(next, Vec::new());
                    return Ok((generation, true));
                }
                Ok(CasOutcome::PreconditionFailed) => {
                    match self.reconcile_current(&our_nonce, &expected_etag, present).await? {
                        ReconcileState::Committed { etag, manifest } => {
                            let generation = manifest.generation;
                            let used = manifest.annotation_runs.iter().any(|a| a.id == ann_id);
                            gate.etag = etag;
                            gate.manifest = manifest.clone();
                            self.install_view(manifest, Vec::new());
                            return Ok((generation, used));
                        }
                        ReconcileState::CommittedThenFenced { live_generation } => {
                            return Ok((live_generation, true));
                        }
                        ReconcileState::SameOwnerAdvanced { etag, manifest } => {
                            gate.etag = etag;
                            gate.manifest = manifest.clone();
                            self.install_view(manifest, Vec::new());
                            continue;
                        }
                        ReconcileState::FencedOut | ReconcileState::UnchangedAtExpectedEtag => {
                            return Err(KuraError::ManifestConflict(
                                "CURRENT modified concurrently during annotation CAS".into(),
                            ));
                        }
                    }
                }
                Err(orig_err) => {
                    match self.reconcile_current(&our_nonce, &expected_etag, present).await {
                        Ok(ReconcileState::Committed { etag, manifest }) => {
                            let generation = manifest.generation;
                            let used = manifest.annotation_runs.iter().any(|a| a.id == ann_id);
                            gate.etag = etag;
                            gate.manifest = manifest.clone();
                            self.install_view(manifest, Vec::new());
                            return Ok((generation, used));
                        }
                        Ok(ReconcileState::CommittedThenFenced { live_generation }) => {
                            return Ok((live_generation, true));
                        }
                        Ok(ReconcileState::SameOwnerAdvanced { etag, manifest }) => {
                            gate.etag = etag;
                            gate.manifest = manifest.clone();
                            self.install_view(manifest, Vec::new());
                            continue;
                        }
                        Ok(ReconcileState::FencedOut) => {
                            return Err(KuraError::ManifestConflict(
                                "writer fenced out during annotation CAS".into(),
                            ));
                        }
                        Ok(ReconcileState::UnchangedAtExpectedEtag) | Err(_) => {
                            return Err(orig_err);
                        }
                    }
                }
            }
        }
        Err(KuraError::ManifestConflict(
            "failed to publish annotations into CURRENT after retry".into(),
        ))
    }

    /// Atomically replace subsets of `live_runs` and `annotation_runs` in ONE `CURRENT` CAS
    /// (used by GDPR deletion, content-aware retention rewrites, and annotation compaction).
    /// Returns `(new_generation, retired_object_keys)`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn replace_runs_and_annotations(
        &self,
        replaced_run_ids: &[String],
        new_runs: Vec<RunRef>,
        replaced_ann_ids: &[String],
        new_anns: Vec<AnnotationRunRef>,
        strict_expected_gen: Option<u64>,
        revoke_replaced_runs: bool,
    ) -> Result<(u64, Vec<String>)> {
        if self.read_only {
            return Err(KuraError::ReadOnly(
                "read-only replica cannot rewrite runs or annotations".into(),
            ));
        }
        let op_id = format!("rewrite:{}", Ulid::new());
        let mut gate = self.publish_gate.lock().await;
        for _attempt in 0..2 {
            if self.is_fenced_out() {
                return Err(KuraError::ManifestConflict(
                    "writer fenced out by another owner".into(),
                ));
            }
            if let Some(exp_gen) = strict_expected_gen {
                if gate.manifest.generation != exp_gen {
                    return Err(KuraError::ManifestConflict(format!(
                        "manifest advanced from gen {exp_gen} to {} during scan; rescan required",
                        gate.manifest.generation
                    )));
                }
            }
            let replace_runs: HashSet<&str> = replaced_run_ids.iter().map(String::as_str).collect();
            let replace_anns: HashSet<&str> = replaced_ann_ids.iter().map(String::as_str).collect();
            for id in &replace_runs {
                if !gate.manifest.live_runs.iter().any(|r| r.id == *id) {
                    return Err(KuraError::ManifestConflict(format!(
                        "rewrite target run '{id}' no longer live"
                    )));
                }
            }
            for id in &replace_anns {
                if !gate.manifest.annotation_runs.iter().any(|a| a.id == *id) {
                    return Err(KuraError::ManifestConflict(format!(
                        "rewrite target annotation batch '{id}' no longer live"
                    )));
                }
            }

            let prev_gen = gate.manifest.generation;
            let next_gen = prev_gen + 1;
            let now_ms = self.clock.now_ms();
            let mut retired_keys = Vec::new();
            let mut new_retired_entries = Vec::new();
            let mut revoked_ids = Vec::new();
            let mut next_live = Vec::new();
            next_live.extend(new_runs.iter().cloned());
            for run in &gate.manifest.live_runs {
                if replace_runs.contains(run.id.as_str()) {
                    retired_keys.push(run.object_key.clone());
                    if revoke_replaced_runs {
                        revoked_ids.push(run.id.clone());
                    }
                    new_retired_entries.push(RetiredRunEntry {
                        id: run.id.clone(),
                        object_key: run.object_key.clone(),
                        parquet_http_len: run.parquet_http_len(),
                        retired_at_gen: next_gen,
                        retired_at_ms: now_ms,
                    });
                } else {
                    next_live.push(run.clone());
                }
            }
            let mut next_anns = Vec::new();
            let mut inserted_new_anns = false;
            for ann in &gate.manifest.annotation_runs {
                if replace_anns.contains(ann.id.as_str()) {
                    if !inserted_new_anns {
                        // Preserve original manifest order so compacted older annotations stay
                        // BEFORE any concurrent newer batches appended later (same-ms tie-break).
                        next_anns.extend(new_anns.iter().cloned());
                        inserted_new_anns = true;
                    }
                    retired_keys.push(ann.object_key.clone());
                    // Persist retired `.kannot` objects in `CURRENT.retired_runs` so restarts
                    // and failovers never leak deleted/compacted annotation files!
                    new_retired_entries.push(RetiredRunEntry {
                        id: ann.id.clone(),
                        object_key: ann.object_key.clone(),
                        parquet_http_len: 0,
                        retired_at_gen: next_gen,
                        retired_at_ms: now_ms,
                    });
                } else {
                    next_anns.push(ann.clone());
                }
            }
            if !inserted_new_anns {
                next_anns.extend(new_anns.iter().cloned());
            }

            let expected_etag = gate.etag.clone();
            let our_nonce = gate.manifest.fence_nonce.clone();
            let mut next = gate.manifest.clone();
            next.version = MANIFEST_FORMAT_VERSION;
            next.generation = next_gen;
            next.live_runs = next_live;
            next.annotation_runs = next_anns;
            next.record_op(op_id.clone());
            self.prune_manifest_retired(&mut next);
            next.retired_runs.extend(new_retired_entries);
            next.revoked_run_ids.extend(revoked_ids);
            let body = encode_manifest(&next)?;

            let change_present = |m: &Manifest| -> bool {
                m.recent_ops.iter().any(|x| x == &op_id)
            };

            match self.io.put_if_match(&self.current_key, &expected_etag, body).await {
                Ok(CasOutcome::Stored { etag: new_etag }) => {
                    gate.etag = new_etag;
                    gate.manifest = next.clone();
                    self.install_view(next, retired_keys.clone());
                    return Ok((next_gen, retired_keys));
                }
                Ok(CasOutcome::PreconditionFailed) => {
                    match self
                        .reconcile_current(&our_nonce, &expected_etag, change_present)
                        .await?
                    {
                        ReconcileState::Committed { etag, manifest } => {
                            let generation = manifest.generation;
                            gate.etag = etag;
                            gate.manifest = manifest.clone();
                            self.install_view(manifest, retired_keys.clone());
                            return Ok((generation, retired_keys));
                        }
                        ReconcileState::CommittedThenFenced { live_generation } => {
                            return Ok((live_generation, retired_keys));
                        }
                        ReconcileState::SameOwnerAdvanced { etag, manifest } => {
                            gate.etag = etag;
                            gate.manifest = manifest.clone();
                            self.install_view(manifest, Vec::new());
                            continue;
                        }
                        ReconcileState::FencedOut | ReconcileState::UnchangedAtExpectedEtag => {
                            return Err(KuraError::ManifestConflict(
                                "CURRENT modified concurrently during rewrite CAS".into(),
                            ));
                        }
                    }
                }
                Err(orig_err) => {
                    match self
                        .reconcile_current(&our_nonce, &expected_etag, change_present)
                        .await
                    {
                        Ok(ReconcileState::Committed { etag, manifest }) => {
                            let generation = manifest.generation;
                            gate.etag = etag;
                            gate.manifest = manifest.clone();
                            self.install_view(manifest, retired_keys.clone());
                            return Ok((generation, retired_keys));
                        }
                        Ok(ReconcileState::CommittedThenFenced { live_generation }) => {
                            return Ok((live_generation, retired_keys));
                        }
                        Ok(ReconcileState::SameOwnerAdvanced { etag, manifest }) => {
                            gate.etag = etag;
                            gate.manifest = manifest.clone();
                            self.install_view(manifest, Vec::new());
                            continue;
                        }
                        Ok(ReconcileState::FencedOut) => {
                            return Err(KuraError::ManifestConflict(
                                "writer fenced out during rewrite CAS".into(),
                            ));
                        }
                        Ok(ReconcileState::UnchangedAtExpectedEtag) | Err(_) => {
                            return Err(orig_err);
                        }
                    }
                }
            }
        }
        Err(KuraError::ManifestConflict(
            "failed to rewrite CURRENT after retry".into(),
        ))
    }

    /// Immediately invalidate local RAM/NVMe caches for revoked object keys (plus any still-unreclaimed
    /// retired copies from earlier compactions) and physically delete every key that has no active local
    /// reader or range pins. Returns `(purged_now, still_pending)`.
    pub(crate) async fn reclaim_revoked_immediately(&self, keys: &[String]) -> (usize, usize) {
        let target_set: HashSet<String> = {
            let mut s: HashSet<String> = keys.iter().cloned().collect();
            let state = self.retirement.lock().unwrap();
            for batch in &state.retired {
                for k in &batch.keys {
                    s.insert(k.clone());
                }
            }
            s
        };
        for key in &target_set {
            self.io.invalidate_key(key);
        }
        if self.read_only || self.is_fenced_out() || target_set.is_empty() {
            return (0, target_set.len());
        }
        let deletable: Vec<String> = {
            let mut state = self.retirement.lock().unwrap();
            state.active_snapshots.retain(|(_, w)| w.strong_count() > 0);
            let min_live_gen = state.active_snapshots.iter().map(|(g, _)| *g).min();
            let mut ok = Vec::new();
            for batch in &state.retired {
                let readers_drained =
                    min_live_gen.map_or(true, |min_g| min_g >= batch.retired_at_gen);
                if !readers_drained {
                    continue;
                }
                for k in &batch.keys {
                    if target_set.contains(k)
                        && state.retired_object_pins.get(k).copied().unwrap_or(0) == 0
                        && !state.deleting_keys.contains(k)
                    {
                        ok.push(k.clone());
                    }
                }
            }
            for k in &ok {
                state.deleting_keys.insert(k.clone());
            }
            ok
        };
        let mut confirmed = HashSet::new();
        for key in &deletable {
            match self.io.delete_object(key).await {
                Ok(_) => {
                    confirmed.insert(key.clone());
                }
                Err(e) => {
                    tracing::warn!(key = %key, error = %e, "immediate revoked object delete failed; retaining for GC");
                }
            }
        }
        if !deletable.is_empty() {
            let mut state = self.retirement.lock().unwrap();
            for k in &deletable {
                state.deleting_keys.remove(k);
            }
            if !confirmed.is_empty() {
                for batch in &mut state.retired {
                    batch.keys.retain(|k| !confirmed.contains(k));
                    batch.runs.retain(|r| !confirmed.contains(&r.object_key));
                }
                state.retired.retain(|b| !b.keys.is_empty() || !b.runs.is_empty());
            }
        }
        let purged = confirmed.len();
        let pending = target_set.len().saturating_sub(purged);
        (purged, pending)
    }

    /// Delete any retired S3 objects whose superseded `Manifest` snapshots (across ALL prior
    /// generations) have zero remaining active readers, zero explicit range pins, AND whose replica
    /// deletion grace window has elapsed. Keys are reserved in `deleting_keys` under the mutex
    /// before deletion so new range pins cannot race; failed deletes are retained for next tick.
    pub(crate) async fn reclaim_drained_retired(&self) {
        if self.read_only || self.is_fenced_out() {
            return;
        }
        let now_ms = self.clock.now_ms();
        let grace_ms = self.deletion_grace.as_millis() as i64;
        let candidates: Vec<String> = {
            let mut state = self.retirement.lock().unwrap();
            state.active_snapshots.retain(|(_, w)| w.strong_count() > 0);
            let min_live_gen = state.active_snapshots.iter().map(|(g, _)| *g).min();
            let mut ready = Vec::new();
            for batch in &state.retired {
                let readers_drained =
                    min_live_gen.map_or(true, |min_g| min_g >= batch.retired_at_gen);
                let grace_elapsed = now_ms.saturating_sub(batch.retired_at_ms) >= grace_ms;
                if readers_drained && grace_elapsed {
                    for k in &batch.keys {
                        if state.retired_object_pins.get(k).copied().unwrap_or(0) == 0
                            && !state.deleting_keys.contains(k)
                        {
                            ready.push(k.clone());
                        }
                    }
                }
            }
            for k in &ready {
                state.deleting_keys.insert(k.clone());
            }
            ready
        };
        let mut confirmed = HashSet::new();
        for key in &candidates {
            self.io.invalidate_key(key);
            match self.io.delete_object(key).await {
                Ok(_) => {
                    confirmed.insert(key.clone());
                }
                Err(e) => {
                    tracing::warn!(key = %key, error = %e, "retired object delete failed; will retry on next GC tick");
                }
            }
        }
        if !candidates.is_empty() {
            let mut state = self.retirement.lock().unwrap();
            for k in &candidates {
                state.deleting_keys.remove(k);
            }
            if !confirmed.is_empty() {
                for batch in &mut state.retired {
                    batch.keys.retain(|k| !confirmed.contains(k));
                    batch.runs.retain(|r| !confirmed.contains(&r.object_key));
                }
                state.retired.retain(|b| !b.keys.is_empty() || !b.runs.is_empty());
            }
        }
    }
}

/// Encode effective live annotations into a standard Zstd Parquet buffer for DuckDB's
/// `kura_annotations` view (`GET /v1/annotations.parquet`).
pub(crate) fn encode_annotations_parquet(anns: &[Annotation], zstd_level: i32) -> Result<Vec<u8>> {
    use arrow::array::{ArrayRef, Float64Builder, Int64Builder, StringBuilder};
    use arrow::datatypes::{DataType, Field, Schema};
    use arrow::record_batch::RecordBatch;
    use parquet::arrow::ArrowWriter;
    use parquet::basic::{Compression, ZstdLevel};
    use parquet::file::properties::WriterProperties;

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("trace_id", DataType::Utf8, true),
        Field::new("span_id", DataType::Utf8, true),
        Field::new("thread_id", DataType::Utf8, true),
        Field::new("key", DataType::Utf8, false),
        Field::new("score", DataType::Float64, true),
        Field::new("label", DataType::Utf8, true),
        Field::new("comment", DataType::Utf8, true),
        Field::new("source", DataType::Utf8, false),
        Field::new("created_at_ms", DataType::Int64, false),
    ]));

    let mut id_b = StringBuilder::with_capacity(anns.len(), anns.len() * 26);
    let mut trace_b = StringBuilder::with_capacity(anns.len(), anns.len() * 26);
    let mut span_b = StringBuilder::with_capacity(anns.len(), anns.len() * 26);
    let mut thread_b = StringBuilder::with_capacity(anns.len(), anns.len() * 16);
    let mut key_b = StringBuilder::with_capacity(anns.len(), anns.len() * 16);
    let mut score_b = Float64Builder::with_capacity(anns.len());
    let mut label_b = StringBuilder::with_capacity(anns.len(), anns.len() * 16);
    let mut comment_b = StringBuilder::with_capacity(anns.len(), anns.len() * 32);
    let mut source_b = StringBuilder::with_capacity(anns.len(), anns.len() * 16);
    let mut ts_b = Int64Builder::with_capacity(anns.len());

    for a in anns {
        id_b.append_value(&a.id);
        trace_b.append_option(a.trace_id.as_deref());
        span_b.append_option(a.span_id.as_deref());
        thread_b.append_option(a.thread_id.as_deref());
        key_b.append_value(&a.key);
        score_b.append_option(a.score);
        label_b.append_option(a.label.as_deref());
        comment_b.append_option(a.comment.as_deref());
        source_b.append_value(&a.source);
        ts_b.append_value(a.created_at_ms);
    }

    let cols: Vec<ArrayRef> = vec![
        Arc::new(id_b.finish()),
        Arc::new(trace_b.finish()),
        Arc::new(span_b.finish()),
        Arc::new(thread_b.finish()),
        Arc::new(key_b.finish()),
        Arc::new(score_b.finish()),
        Arc::new(label_b.finish()),
        Arc::new(comment_b.finish()),
        Arc::new(source_b.finish()),
        Arc::new(ts_b.finish()),
    ];
    let batch = RecordBatch::try_new(schema.clone(), cols)
        .map_err(|e| KuraError::Internal(format!("annotations arrow batch: {e}")))?;

    let level = ZstdLevel::try_new(zstd_level.clamp(1, 22)).unwrap_or_default();
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(level))
        .build();
    let mut buf = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buf, schema, Some(props))
        .map_err(|e| KuraError::Internal(format!("annotations parquet writer: {e}")))?;
    if !anns.is_empty() {
        writer
            .write(&batch)
            .map_err(|e| KuraError::Internal(format!("annotations parquet write: {e}")))?;
    }
    writer
        .close()
        .map_err(|e| KuraError::Internal(format!("annotations parquet close: {e}")))?;
    Ok(buf)
}

pub(crate) fn encode_manifest(manifest: &Manifest) -> Result<Bytes> {
    let json = serde_json::to_vec(manifest)
        .map_err(|e| KuraError::Internal(format!("manifest json encode: {e}")))?;
    Ok(Bytes::from(json))
}

pub(crate) fn decode_manifest(raw: &[u8]) -> Result<Manifest> {
    let m: Manifest = serde_json::from_slice(raw)
        .map_err(|e| KuraError::CorruptData(format!("manifest json decode: {e}")))?;
    if m.version == 0 || m.version > MANIFEST_FORMAT_VERSION {
        return Err(KuraError::CorruptData(format!(
            "unsupported manifest version {}",
            m.version
        )));
    }
    Ok(m)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::run::{Extent, RunKind};

    fn dummy_run(id: &str) -> RunRef {
        RunRef {
            id: id.into(),
            kind: RunKind::Wal,
            object_key: format!("test/runs/{id}.krun"),
            object_bytes: 100,
            row_count: 1,
            min_start_ms: 1,
            max_start_ms: 2,
            max_arrival_ms: 2,
            min_trace_id: crate::model::TraceId(1),
            max_trace_id: crate::model::TraceId(1),
            min_thread_id: "t1".into(),
            max_thread_id: "t1".into(),
            trace_bloom: None,
            thread_bloom: None,
            routes_bloom_len: 0,
            parquet: Extent { offset: 0, len: 25 },
            routes: Extent { offset: 25, len: 25 },
            filter: Extent { offset: 50, len: 25 },
            fts: Extent { offset: 75, len: 25 },
            fts_dict_len: 0,
            cols: None,
            commit_gen: 0,
            deduped: true,
            max_feed_ms: 0,
        }
    }

    #[tokio::test]
    async fn reconcile_recovers_after_lost_put_response_and_fences_real_takeover() {
        let io = Arc::new(
            RunIo::in_memory("test", 1024 * 1024, None, 0, Arc::new(crate::metrics::Metrics::default()))
                .unwrap(),
        );
        let catalog = Catalog::open(io.clone(), Duration::ZERO).await.unwrap();

        // Simulate S3 having already applied our CURRENT PUT for run-lost (response lost,
        // so local publish_gate still has the old ETag and next PUT hits 412).
        let run_lost = dummy_run("run-lost");
        let (raw, etag) = io.get_with_etag("test/CURRENT").await.unwrap().unwrap();
        let mut remote = decode_manifest(&raw).unwrap();
        remote.generation += 1;
        remote.live_runs.push(run_lost.clone());
        let body = encode_manifest(&remote).unwrap();
        io.put_if_match("test/CURRENT", &etag, body).await.unwrap();

        let res = catalog
            .publish_wal(run_lost, None, "d1".into(), None)
            .await
            .unwrap_or_else(|_| panic!("expected reconcile to recover committed run"));
        assert!(res.used_uploaded_run);
        assert!(!catalog.is_fenced_out());
        assert_eq!(catalog.pin().live_runs.len(), 1);

        // Next publish succeeds cleanly using the reconciled ETag.
        let res2 = catalog
            .publish_wal(dummy_run("run-next"), None, "d2".into(), None)
            .await
            .unwrap_or_else(|_| panic!("subsequent publish should succeed"));
        assert!(res2.used_uploaded_run);
        assert_eq!(catalog.pin().live_runs.len(), 2);

        // Now simulate another writer taking over CURRENT with a new fence_nonce.
        let (raw2, etag2) = io.get_with_etag("test/CURRENT").await.unwrap().unwrap();
        let mut takeover = decode_manifest(&raw2).unwrap();
        takeover.fence_nonce = "other-writer-nonce".into();
        let body2 = encode_manifest(&takeover).unwrap();
        io.put_if_match("test/CURRENT", &etag2, body2).await.unwrap();

        let err = catalog
            .publish_wal(dummy_run("run-blocked"), None, "d3".into(), None)
            .await;
        assert!(matches!(
            err,
            Err(WalPublishError::Uncertain(
                KuraError::ManifestConflict(_)
            ))
        ));
        assert!(catalog.is_fenced_out());
    }

    #[tokio::test]
    async fn reconcile_does_not_unfence_when_commit_landed_before_takeover() {
        let io = Arc::new(
            RunIo::in_memory(
                "test",
                1024 * 1024,
                None,
                0,
                Arc::new(crate::metrics::Metrics::default()),
            )
            .unwrap(),
        );
        let catalog = Catalog::open(io.clone(), Duration::ZERO).await.unwrap();

        // Writer A's PUT landed on S3, then Writer B immediately took over with a new fence_nonce.
        let run_a = dummy_run("run-a-landed");
        let (raw, etag) = io.get_with_etag("test/CURRENT").await.unwrap().unwrap();
        let mut remote = decode_manifest(&raw).unwrap();
        remote.generation += 1;
        remote.live_runs.push(run_a.clone());
        remote.fence_nonce = "writer-b-nonce".into();
        io.put_if_match("test/CURRENT", &etag, encode_manifest(&remote).unwrap())
            .await
            .unwrap();

        // Reconcile can acknowledge the proven durable commit, MUST fence A out, and MUST NOT
        // adopt Writer B's ETag/nonce so A's next write cannot succeed under B's fence!
        let res = catalog
            .publish_wal(run_a, None, "da".into(), None)
            .await
            .unwrap_or_else(|_| panic!("expected proven commit acknowledgment"));
        assert!(res.used_uploaded_run);
        assert!(
            catalog.is_fenced_out(),
            "writer MUST be fenced out when another writer's fence_nonce is live"
        );

        let err2 = catalog
            .publish_wal(dummy_run("run-a-illegal"), None, "db".into(), None)
            .await;
        assert!(matches!(
            err2,
            Err(WalPublishError::Uncertain(
                KuraError::ManifestConflict(_)
            ))
        ));
        // refresh_replica must also be rejected on a writer instance.
        assert!(catalog.refresh_from_s3().await.is_err());
    }

    #[tokio::test]
    async fn lost_response_advances_etag_without_wedging_subsequent_writes() {
        let io = Arc::new(
            RunIo::in_memory(
                "test",
                1024 * 1024,
                None,
                0,
                Arc::new(crate::metrics::Metrics::default()),
            )
            .unwrap(),
        );
        let catalog = Catalog::open(io.clone(), Duration::ZERO).await.unwrap();

        // Simulate an earlier lost response from THIS SAME writer (same fence_nonce, newer ETag).
        let (raw, etag) = io.get_with_etag("test/CURRENT").await.unwrap().unwrap();
        let mut remote = decode_manifest(&raw).unwrap();
        remote.generation += 1;
        remote.live_runs.push(dummy_run("run-prior-lost"));
        io.put_if_match("test/CURRENT", &etag, encode_manifest(&remote).unwrap())
            .await
            .unwrap();

        // Next publish gets 412 against our stale local ETag, sees OUR fence_nonce on live CURRENT,
        // adopts the authoritative live ETag, and retries cleanly instead of wedging forever!
        let res = catalog
            .publish_wal(dummy_run("run-fresh"), None, "df".into(), None)
            .await
            .unwrap_or_else(|_| panic!("writer should self-heal stale same-owner ETag"));
        assert!(res.used_uploaded_run);
        assert!(!catalog.is_fenced_out());
        assert_eq!(catalog.pin().live_runs.len(), 2);

        // Same recovery for retention expiry!
        let (raw2, etag2) = io.get_with_etag("test/CURRENT").await.unwrap().unwrap();
        let mut remote2 = decode_manifest(&raw2).unwrap();
        remote2.generation += 1;
        io.put_if_match("test/CURRENT", &etag2, encode_manifest(&remote2).unwrap())
            .await
            .unwrap();
        let expired = catalog.expire_runs_older_than(100).await.unwrap();
        assert_eq!(expired, 2);
        assert!(!catalog.is_fenced_out());
        assert_eq!(catalog.pin().live_runs.len(), 0);
    }

    #[tokio::test]
    async fn failover_inherits_persisted_retired_runs_for_gc_and_range_grace() {
        use std::sync::atomic::AtomicI64;

        struct FakeClock(AtomicI64);
        impl Clock for FakeClock {
            fn now_ms(&self) -> i64 {
                self.0.load(Ordering::Relaxed)
            }
        }

        let shared = Arc::new(object_store::memory::InMemory::new());
        let clock = Arc::new(FakeClock(AtomicI64::new(1_000_000)));
        let io_a = Arc::new(
            RunIo::with_shared_store(
                shared.clone(),
                "test",
                1024 * 1024,
                None,
                0,
                Arc::new(crate::metrics::Metrics::default()),
            )
            .unwrap(),
        );
        let cat_a = Catalog::open_with_clock(io_a.clone(), Duration::from_secs(30), clock.clone())
            .await
            .unwrap();

        let run_old = dummy_run("01ARZ3NDEKTSV4RRFFQ69G5FAV");
        io_a.put_if_absent(&run_old.object_key, Bytes::from_static(b"old-run-bytes"))
            .await
            .unwrap();
        cat_a
            .publish_wal(run_old.clone(), None, "d-old".into(), None)
            .await
            .unwrap_or_else(|_| panic!("wal publish failed"));

        // Writer A expires `run_old` at t=1_000_000ms (persisted into CURRENT.retired_runs).
        assert_eq!(cat_a.expire_runs_older_than(10_000).await.unwrap(), 1);

        // Writer B takes over 5 seconds later (still inside 30s grace window).
        clock.0.store(1_005_000, Ordering::Relaxed);
        let io_b = Arc::new(
            RunIo::with_shared_store(
                shared,
                "test",
                1024 * 1024,
                None,
                0,
                Arc::new(crate::metrics::Metrics::default()),
            )
            .unwrap(),
        );
        let cat_b = Catalog::open_with_clock(io_b.clone(), Duration::from_secs(30), clock.clone())
            .await
            .unwrap();

        // Finding #2 proof: Writer B's orphan GC protected set MUST include `run_old` AND
        // Writer B's HTTP Range lookup still serves `run_old` during grace!
        let protected = cat_b.verify_ownership_for_gc().await.unwrap();
        assert!(
            protected.contains(&run_old.object_key),
            "failover writer must protect persisted retired_runs from orphan GC"
        );
        assert!(
            cat_b.pin_run_for_range(&run_old.id).is_some(),
            "failover writer must keep serving retired run over HTTP Range during grace"
        );

        // Reclaiming before grace elapses must NOT delete `run_old`.
        cat_b.reclaim_drained_retired().await;
        assert!(io_b.get_with_etag(&run_old.object_key).await.unwrap().is_some());

        // Advance clock past 30s grace: Writer B reclaims and deletes `run_old` cleanly!
        clock.0.store(1_035_000, Ordering::Relaxed);
        cat_b.reclaim_drained_retired().await;
        assert!(io_b.get_with_etag(&run_old.object_key).await.unwrap().is_none());
    }
}
