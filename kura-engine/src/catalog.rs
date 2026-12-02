//! Sole owner of the authoritative `CURRENT` S3 manifest.
//!
//! All WAL commits and compactions update `CURRENT` via `If-Match` ETag CAS and atomically
//! swap the in-process `ArcSwap<Manifest>` BEFORE returning to callers. Queries pin one
//! `Arc<Manifest>` for their entire duration — structurally eliminating Zenith's 1-second
//! post-compaction silent-empty-read bug and requiring zero Postgres.

use std::collections::{HashSet, VecDeque};
use std::sync::Arc;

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

pub(crate) struct Catalog {
    io: Arc<RunIo>,
    current_key: String,
    /// Lock-free read view pinned by queries (`ArcSwap`).
    view: ArcSwap<Manifest>,
    /// Serializes `CURRENT` CAS mutations so WAL appends and compactions never race.
    publish_gate: Mutex<PublisherState>,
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
                            });
                        }
                        PutOutcome::PreconditionFailed => continue,
                    }
                }
                Some((raw, etag)) => {
                    let mut manifest = decode_manifest(&raw)?;
                    // Fence previous writers by bumping nonce via If-Match CAS without altering live_runs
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

    /// Pin the current immutable snapshot (lock-free, O(1)).
    pub(crate) fn pin(&self) -> Arc<Manifest> {
        self.view.load_full()
    }

    /// Look up an existing idempotent receipt before uploading a duplicate batch.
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

    /// Atomically publish one newly uploaded WAL run into `CURRENT` and install the new `ArcSwap` view.
    pub(crate) async fn publish_wal(
        &self,
        run_ref: RunRef,
        batch_id: Option<String>,
        digest_hex: String,
    ) -> Result<CommitReceipt> {
        let mut gate = self.publish_gate.lock().await;

        if let Some(ref bid) = batch_id {
            for rec in &gate.manifest.recent_receipts {
                if rec.batch_id == *bid {
                    if rec.digest_hex == digest_hex {
                        return Ok(rec.receipt.clone());
                    }
                    return Err(KuraError::InvalidInput(format!(
                        "batch_id '{bid}' reused with different payload digest"
                    )));
                }
            }
        }

        let mut next = gate.manifest.clone();
        next.generation += 1;
        let receipt = CommitReceipt {
            run_id: run_ref.id.clone(),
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

        let body = encode_manifest(&next)?;
        match self.io.put_if_match(&self.current_key, &gate.etag, body).await? {
            PutOutcome::Stored { etag: new_etag } => {
                gate.etag = new_etag;
                gate.manifest = next.clone();
                self.view.store(Arc::new(next));
                Ok(receipt)
            }
            PutOutcome::PreconditionFailed => Err(KuraError::ManifestConflict(
                "CURRENT modified concurrently by another writer".into(),
            )),
        }
    }

    /// Atomically replace exactly `replaced_ids` with `new_runs` while carrying forward any
    /// WAL runs appended concurrently during compaction. Returns retired S3 object keys for GC.
    pub(crate) async fn publish_compaction(
        &self,
        replaced_ids: &[String],
        new_runs: Vec<RunRef>,
    ) -> Result<(u64, Vec<String>)> {
        let mut gate = self.publish_gate.lock().await;
        let replace_set: HashSet<&str> = replaced_ids.iter().map(String::as_str).collect();

        // Verify every input run is still live before swapping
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

        let mut retired_keys = Vec::new();
        let mut next_live = Vec::with_capacity(
            gate.manifest.live_runs.len().saturating_sub(replace_set.len()) + new_runs.len(),
        );
        next_live.extend(new_runs);
        for run in &gate.manifest.live_runs {
            if replace_set.contains(run.id.as_str()) {
                retired_keys.push(run.object_key.clone());
            } else {
                // Carry forward any WAL runs committed while compaction was running!
                next_live.push(run.clone());
            }
        }

        let mut next = gate.manifest.clone();
        next.generation += 1;
        next.live_runs = next_live;

        let body = encode_manifest(&next)?;
        match self.io.put_if_match(&self.current_key, &gate.etag, body).await? {
            PutOutcome::Stored { etag: new_etag } => {
                let generation = next.generation;
                gate.etag = new_etag;
                gate.manifest = next.clone();
                // Atomic swap BEFORE returning so next query immediately sees the new snapshot!
                self.view.store(Arc::new(next));
                Ok((generation, retired_keys))
            }
            PutOutcome::PreconditionFailed => Err(KuraError::ManifestConflict(
                "CURRENT modified concurrently during compaction CAS".into(),
            )),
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
