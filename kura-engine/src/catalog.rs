//! Sole owner of the authoritative `CURRENT` S3 manifest.
//!
//! All WAL commits and compactions update `CURRENT` via `If-Match` ETag CAS and atomically
//! swap the in-process `ArcSwap<Manifest>` BEFORE returning to callers.
//! - Ambiguous CAS outcomes (e.g. lost S3 response) are reconciled under `publish_gate` via
//!   strong `GET` before ever declaring failure or deleting an uploaded WAL object.
//! - Retired S3 run keys are tracked alongside `Weak<Manifest>` and deleted only once every
//!   pinned reader of the superseded snapshot has dropped (`strong_count() == 0`).

use std::collections::{HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};

use arc_swap::ArcSwap;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;
use ulid::Ulid;

use crate::model::{CommitReceipt, KuraError, Result};
use crate::run::RunRef;
use crate::store::{PutOutcome, RunIo};

const MANIFEST_FORMAT_VERSION: u16 = 1;
const MAX_RECENT_RECEIPTS: usize = 1_000;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct BatchReceipt {
    pub batch_id: String,
    pub digest_hex: String,
    pub receipt: CommitReceipt,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Manifest {
    pub version: u16,
    pub generation: u64,
    pub fence_nonce: String,
    pub live_runs: Vec<RunRef>,
    pub recent_receipts: VecDeque<BatchReceipt>,
}

impl Manifest {
    fn empty() -> Self {
        Self {
            version: MANIFEST_FORMAT_VERSION,
            generation: 0,
            fence_nonce: Ulid::new().to_string(),
            live_runs: Vec::new(),
            recent_receipts: VecDeque::new(),
        }
    }
}

struct PublisherState {
    etag: String,
    manifest: Manifest,
}

pub(crate) struct WalPublishResult {
    pub receipt: CommitReceipt,
    /// False if an identical `batch_id` had already been committed concurrently,
    /// meaning the caller's newly uploaded WAL object is definitely unreferenced.
    pub used_uploaded_run: bool,
}

pub(crate) enum WalPublishError {
    /// Confirmed via S3 re-read that `run_id` is NOT in `CURRENT`; safe to delete WAL.
    ConfirmedNotPublished(KuraError),
    /// Could not confirm state on S3; caller MUST NOT delete the uploaded WAL object.
    Uncertain(KuraError),
}

pub(crate) struct Catalog {
    io: Arc<RunIo>,
    current_key: String,
    view: ArcSwap<Manifest>,
    publish_gate: Mutex<PublisherState>,
    retired: std::sync::Mutex<Vec<(Weak<Manifest>, Vec<String>)>>,
    fenced_out: AtomicBool,
}

impl Catalog {
    /// Recover `CURRENT` from S3 and fence any stale writer via an atomic CAS before serving.
    pub(crate) async fn open(io: Arc<RunIo>) -> Result<Self> {
        let current_key = io.prefixed_key("CURRENT");
        for _attempt in 0..4 {
            match io.get_with_etag(&current_key).await? {
                None => {
                    let initial = Manifest::empty();
                    let body = encode_manifest(&initial)?;
                    match io.put_if_absent(&current_key, body).await? {
                        PutOutcome::Stored { etag } => {
                            return Ok(Self {
                                io,
                                current_key,
                                view: ArcSwap::from_pointee(initial.clone()),
                                publish_gate: Mutex::new(PublisherState {
                                    etag,
                                    manifest: initial,
                                }),
                                retired: std::sync::Mutex::new(Vec::new()),
                                fenced_out: AtomicBool::new(false),
                            });
                        }
                        PutOutcome::PreconditionFailed => continue,
                    }
                }
                Some((raw, etag)) => {
                    let mut manifest = decode_manifest(&raw)?;
                    manifest.fence_nonce = Ulid::new().to_string();
                    let body = encode_manifest(&manifest)?;
                    match io.put_if_match(&current_key, &etag, body).await? {
                        PutOutcome::Stored { etag: new_etag } => {
                            return Ok(Self {
                                io,
                                current_key,
                                view: ArcSwap::from_pointee(manifest.clone()),
                                publish_gate: Mutex::new(PublisherState {
                                    etag: new_etag,
                                    manifest,
                                }),
                                retired: std::sync::Mutex::new(Vec::new()),
                                fenced_out: AtomicBool::new(false),
                            });
                        }
                        PutOutcome::PreconditionFailed => continue,
                    }
                }
            }
        }
        Err(KuraError::ManifestConflict(
            "failed to fence CURRENT manifest after retries".into(),
        ))
    }

    /// Open `CURRENT` in stateless read-only replica mode: NEVER writes or fences `CURRENT`.
    pub(crate) async fn open_read_only(io: Arc<RunIo>) -> Result<Self> {
        let current_key = io.prefixed_key("CURRENT");
        let (manifest, etag) = match io.get_with_etag(&current_key).await? {
            Some((raw, etag)) => (decode_manifest(&raw)?, etag),
            None => (Manifest::empty(), String::new()),
        };
        Ok(Self {
            io,
            current_key,
            view: ArcSwap::from_pointee(manifest.clone()),
            publish_gate: Mutex::new(PublisherState { etag, manifest }),
            retired: std::sync::Mutex::new(Vec::new()),
            fenced_out: AtomicBool::new(false),
        })
    }

    /// Refresh the read-only replica snapshot from S3 `CURRENT` only when the ETag has changed.
    /// Uses a lightweight `HEAD` check first so quiet periods transfer 0 manifest body bytes.
    pub(crate) async fn refresh_from_s3(&self) -> Result<bool> {
        let mut gate = self.publish_gate.lock().await;
        let Some(live_etag) = self.io.head_etag(&self.current_key).await? else {
            return Ok(false);
        };
        if !gate.etag.is_empty() && gate.etag == live_etag {
            return Ok(false);
        }
        let Some((raw, fetched_etag)) = self.io.get_with_etag(&self.current_key).await? else {
            return Ok(false);
        };
        let manifest = decode_manifest(&raw)?;
        gate.etag = fetched_etag;
        gate.manifest = manifest.clone();
        self.view.store(Arc::new(manifest));
        Ok(true)
    }

    /// Atomically expire any live runs whose `max_start_ms < cutoff_ms` via `CURRENT` CAS,
    /// deferring S3 object deletion until all pinned readers of the prior snapshot finish.
    pub(crate) async fn expire_runs_older_than(&self, cutoff_ms: i64) -> Result<usize> {
        let mut gate = self.publish_gate.lock().await;
        if self.is_fenced_out() {
            return Err(KuraError::ManifestConflict(
                "writer fenced out by another owner".into(),
            ));
        }
        let mut keep = Vec::with_capacity(gate.manifest.live_runs.len());
        let mut retired_keys = Vec::new();
        for run in &gate.manifest.live_runs {
            if run.max_start_ms < cutoff_ms {
                retired_keys.push(run.object_key.clone());
            } else {
                keep.push(run.clone());
            }
        }
        if retired_keys.is_empty() {
            return Ok(0);
        }
        let expired_count = retired_keys.len();
        let mut next = gate.manifest.clone();
        next.generation += 1;
        next.live_runs = keep;
        let body = encode_manifest(&next)?;
        match self.io.put_if_match(&self.current_key, &gate.etag, body).await? {
            PutOutcome::Stored { etag: new_etag } => {
                gate.etag = new_etag;
                gate.manifest = next.clone();
                let prev = self.view.swap(Arc::new(next));
                let weak = Arc::downgrade(&prev);
                drop(prev);
                self.retired.lock().unwrap().push((weak, retired_keys));
                Ok(expired_count)
            }
            PutOutcome::PreconditionFailed => Err(KuraError::ManifestConflict(
                "CURRENT modified concurrently during retention expiry".into(),
            )),
        }
    }

    pub(crate) fn is_fenced_out(&self) -> bool {
        self.fenced_out.load(Ordering::Acquire)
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

    /// Reconcile an ambiguous CAS outcome against live S3 `CURRENT`.
    /// Returns `Ok(Some((etag, manifest)))` if the live manifest contains all `expected_run_ids`
    /// (proving our write actually succeeded on S3!), `Ok(None)` if confirmed absent, or
    /// `Err` if S3 could not be reached to determine the truth.
    async fn reconcile_current(
        &self,
        our_fence_nonce: &str,
        expected_run_ids: &[&str],
    ) -> Result<Option<(String, Manifest)>> {
        let Some((raw, live_etag)) = self.io.get_with_etag(&self.current_key).await? else {
            return Ok(None);
        };
        let live_manifest = decode_manifest(&raw)?;
        let all_present = expected_run_ids
            .iter()
            .all(|id| live_manifest.live_runs.iter().any(|r| r.id == *id));
        if all_present {
            return Ok(Some((live_etag, live_manifest)));
        }
        if live_manifest.fence_nonce != our_fence_nonce {
            self.fenced_out.store(true, Ordering::Release);
        }
        Ok(None)
    }

    /// Atomically publish one newly uploaded WAL run into `CURRENT` and install the new `ArcSwap` view.
    pub(crate) async fn publish_wal(
        &self,
        run_ref: RunRef,
        batch_id: Option<String>,
        digest_hex: String,
    ) -> std::result::Result<WalPublishResult, WalPublishError> {
        let mut gate = self.publish_gate.lock().await;
        if self.is_fenced_out() {
            return Err(WalPublishError::ConfirmedNotPublished(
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

        let mut next = gate.manifest.clone();
        next.generation += 1;
        let run_id = run_ref.id.clone();
        let receipt = CommitReceipt {
            run_id: run_id.clone(),
            generation: next.generation,
            spans_accepted: run_ref.row_count as usize,
            object_bytes: run_ref.object_bytes,
        };
        next.live_runs.push(run_ref);
        if let Some(bid) = batch_id {
            next.recent_receipts.push_back(BatchReceipt {
                batch_id: bid,
                digest_hex,
                receipt: receipt.clone(),
            });
            while next.recent_receipts.len() > MAX_RECENT_RECEIPTS {
                next.recent_receipts.pop_front();
            }
        }

        let body = encode_manifest(&next).map_err(WalPublishError::ConfirmedNotPublished)?;
        let our_nonce = gate.manifest.fence_nonce.clone();
        match self.io.put_if_match(&self.current_key, &gate.etag, body).await {
            Ok(PutOutcome::Stored { etag: new_etag }) => {
                gate.etag = new_etag;
                gate.manifest = next.clone();
                self.view.store(Arc::new(next));
                Ok(WalPublishResult {
                    receipt,
                    used_uploaded_run: true,
                })
            }
            Ok(PutOutcome::PreconditionFailed) => {
                // Could be a retry after a lost response OR a concurrent writer takeover. Reconcile!
                match self.reconcile_current(&our_nonce, &[run_id.as_str()]).await {
                    Ok(Some((live_etag, live_manifest))) => {
                        gate.etag = live_etag;
                        gate.manifest = live_manifest.clone();
                        self.view.store(Arc::new(live_manifest));
                        Ok(WalPublishResult {
                            receipt,
                            used_uploaded_run: true,
                        })
                    }
                    Ok(None) => Err(WalPublishError::ConfirmedNotPublished(
                        KuraError::ManifestConflict(
                            "CURRENT modified concurrently by another writer".into(),
                        ),
                    )),
                    Err(e) => Err(WalPublishError::Uncertain(e)),
                }
            }
            Err(orig_err) => {
                // Lost response? Re-read CURRENT to check whether S3 actually applied our PUT!
                match self.reconcile_current(&our_nonce, &[run_id.as_str()]).await {
                    Ok(Some((live_etag, live_manifest))) => {
                        gate.etag = live_etag;
                        gate.manifest = live_manifest.clone();
                        self.view.store(Arc::new(live_manifest));
                        Ok(WalPublishResult {
                            receipt,
                            used_uploaded_run: true,
                        })
                    }
                    Ok(None) => Err(WalPublishError::ConfirmedNotPublished(orig_err)),
                    Err(_) => Err(WalPublishError::Uncertain(orig_err)),
                }
            }
        }
    }

    /// Atomically replace exactly `replaced_ids` with `new_runs` while carrying forward any
    /// WAL runs appended concurrently during compaction. Defers deletion of retired S3 keys
    /// until every pinned reader holding the previous `Arc<Manifest>` has finished.
    pub(crate) async fn publish_compaction(
        &self,
        replaced_ids: &[String],
        new_runs: Vec<RunRef>,
    ) -> Result<u64> {
        let mut gate = self.publish_gate.lock().await;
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
        let mut next_live = Vec::with_capacity(
            gate.manifest.live_runs.len().saturating_sub(replace_set.len()) + new_runs.len(),
        );
        next_live.extend(new_runs);
        for run in &gate.manifest.live_runs {
            if replace_set.contains(run.id.as_str()) {
                retired_keys.push(run.object_key.clone());
            } else {
                next_live.push(run.clone());
            }
        }

        let mut next = gate.manifest.clone();
        next.generation += 1;
        next.live_runs = next_live;
        let our_nonce = gate.manifest.fence_nonce.clone();
        let body = encode_manifest(&next)?;

        let install_and_defer = |gate: &mut PublisherState, new_etag: String, installed: Manifest| {
            let generation = installed.generation;
            gate.etag = new_etag;
            gate.manifest = installed.clone();
            let prev: Arc<Manifest> = self.view.swap(Arc::new(installed));
            if !retired_keys.is_empty() {
                let weak = Arc::downgrade(&prev);
                drop(prev);
                self.retired.lock().unwrap().push((weak, retired_keys));
            }
            generation
        };

        match self.io.put_if_match(&self.current_key, &gate.etag, body).await {
            Ok(PutOutcome::Stored { etag: new_etag }) => Ok(install_and_defer(&mut gate, new_etag, next)),
            Ok(PutOutcome::PreconditionFailed) => {
                let id_refs: Vec<&str> = new_ids.iter().map(String::as_str).collect();
                match self.reconcile_current(&our_nonce, &id_refs).await? {
                    Some((live_etag, live_manifest)) => {
                        Ok(install_and_defer(&mut gate, live_etag, live_manifest))
                    }
                    None => Err(KuraError::ManifestConflict(
                        "CURRENT modified concurrently during compaction CAS".into(),
                    )),
                }
            }
            Err(orig_err) => {
                let id_refs: Vec<&str> = new_ids.iter().map(String::as_str).collect();
                match self.reconcile_current(&our_nonce, &id_refs).await {
                    Ok(Some((live_etag, live_manifest))) => {
                        Ok(install_and_defer(&mut gate, live_etag, live_manifest))
                    }
                    _ => Err(orig_err),
                }
            }
        }
    }

    /// Delete any retired S3 objects whose superseded `Manifest` snapshots have zero remaining
    /// active readers (`Weak::strong_count() == 0`).
    pub(crate) async fn reclaim_drained_retired(&self) {
        let ready_keys: Vec<String> = {
            let mut guard = self.retired.lock().unwrap();
            let mut ready = Vec::new();
            let mut keep = Vec::with_capacity(guard.len());
            for (weak, keys) in guard.drain(..) {
                if weak.strong_count() == 0 {
                    ready.extend(keys);
                } else {
                    keep.push((weak, keys));
                }
            }
            *guard = keep;
            ready
        };
        for key in ready_keys {
            self.io.delete_best_effort(&key).await;
        }
    }
}

fn encode_manifest(manifest: &Manifest) -> Result<Bytes> {
    let json = serde_json::to_vec(manifest)
        .map_err(|e| KuraError::Internal(format!("manifest json encode: {e}")))?;
    Ok(Bytes::from(json))
}

fn decode_manifest(raw: &[u8]) -> Result<Manifest> {
    let m: Manifest = serde_json::from_slice(raw)
        .map_err(|e| KuraError::CorruptData(format!("manifest json decode: {e}")))?;
    if m.version != MANIFEST_FORMAT_VERSION {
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
            min_trace_id: crate::model::TraceId(1),
            max_trace_id: crate::model::TraceId(1),
            min_thread_id: "t1".into(),
            max_thread_id: "t1".into(),
            trace_bloom: None,
            thread_bloom: None,
            parquet: Extent { offset: 0, len: 25 },
            routes: Extent { offset: 25, len: 25 },
            filter: Extent { offset: 50, len: 25 },
            fts: Extent { offset: 75, len: 25 },
        }
    }

    #[tokio::test]
    async fn reconcile_recovers_after_lost_put_response_and_fences_real_takeover() {
        let io = Arc::new(
            RunIo::in_memory("test", 1024 * 1024, None, 0, Arc::new(crate::metrics::Metrics::default()))
                .unwrap(),
        );
        let catalog = Catalog::open(io.clone()).await.unwrap();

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
            .publish_wal(run_lost, None, "d1".into())
            .await
            .unwrap_or_else(|_| panic!("expected reconcile to recover committed run"));
        assert!(res.used_uploaded_run);
        assert!(!catalog.is_fenced_out());
        assert_eq!(catalog.pin().live_runs.len(), 1);

        // Next publish succeeds cleanly using the reconciled ETag.
        let res2 = catalog
            .publish_wal(dummy_run("run-next"), None, "d2".into())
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
            .publish_wal(dummy_run("run-blocked"), None, "d3".into())
            .await;
        assert!(matches!(
            err,
            Err(WalPublishError::ConfirmedNotPublished(
                KuraError::ManifestConflict(_)
            ))
        ));
        assert!(catalog.is_fenced_out());
    }
}
