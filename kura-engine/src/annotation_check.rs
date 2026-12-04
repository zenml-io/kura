//! `POST /v1/annotations?skip_missing=true` (`Kura::add_annotations_skip_missing`): which items of
//! an annotation batch still have a live target. The caller holds `compact_lock` from before it
//! pins the snapshot until the batch is published, and `Kura::delete_data` holds the same lock, so
//! a GDPR delete runs either wholly before the check (its subject is skipped here) or wholly after
//! the publish (it erases the new annotation with the spans).
//!
//! The pinned view can be stale, so the batch is published only onto the generation it was
//! checked on (`Catalog::publish_annotations_at`). Concretely: a GDPR delete's `CURRENT` PUT lands
//! on S3 but its answer and the reconcile GET both fail, so this writer's view still shows the
//! erased trace at generation G. The check passes on G, the publish's PUT gets 412, the reconcile
//! installs G+1 (`SameOwnerAdvanced`, trace erased), and instead of publishing onto G+1 the
//! publish answers `ManifestConflict`; the unused upload is deleted and the batch is checked again
//! on G+1, where the trace's item is skipped. Any other publish in between (ingest, compaction)
//! costs one more round the same way, bounded by `CHECK_ROUNDS`.
//!
//! A target is live when the pinned snapshot holds at least one visible span for it (superseded
//! copies are not counted, `trace_load.rs`): the exact `(trace_id, span_id)` for a span target,
//! any span of the trace for a trace target, any span of the thread for a thread-only target.
//! Ids are already normalised to ULID text by `add_annotations`' validation.

use std::collections::{HashMap, HashSet};

use crate::catalog::Manifest;
use crate::engine::Kura;
use crate::model::{Annotation, AnnotationInput, AnnotationReceipt, KuraError, Result, ThreadId, TraceId};
use crate::store::RunIo;
use crate::trace_load::{execute_thread_query, execute_trace_query};

/// Check-and-publish rounds before `skip_missing` gives up with `ManifestConflict` (HTTP 409).
const CHECK_ROUNDS: usize = 4;

/// Ingest keeps `"case "` and `"case"` as two threads, but plain `add_annotations` trims a
/// `thread_id`, so a padded id would be checked against (and attached to) the wrong thread.
/// `skip_missing` refuses any `thread_id` with leading or trailing whitespace (including `"  "`).
/// An empty `""` still means "none", as in the default path.
pub(crate) fn reject_padded_thread_ids(inputs: &[AnnotationInput]) -> Result<()> {
    let padded = |th: &str| th.trim() != th;
    if inputs.iter().filter_map(|i| i.thread_id.as_deref()).any(padded) {
        return Err(KuraError::InvalidInput("thread_id must not have leading or trailing whitespace".into()));
    }
    Ok(())
}

impl Kura {
    /// The `skip_missing` tail of `add_annotations_with`: validated `anns` are checked against the
    /// pinned view and published onto that view's generation, all under `compact_lock`.
    pub(crate) async fn add_live_annotations(&self, anns: Vec<Annotation>, key: Option<&str>, now_ms: i64) -> Result<AnnotationReceipt> {
        let _check_guard = self.compact_lock.lock().await;
        let mut conflict = KuraError::ManifestConflict("annotation targets kept changing; retry".into());
        for _ in 0..CHECK_ROUNDS {
            // A fenced-out writer's view is stale for good: never answer from it, not even
            // "everything skipped".
            if self.catalog.is_fenced_out() {
                return Err(KuraError::ManifestConflict("writer fenced out by another owner".into()));
            }
            let snap = self.catalog.pin();
            let LiveTargets { kept, skipped } = live_targets_only(&self.io, &snap, key, anns.clone()).await?;
            if kept.is_empty() {
                // Re-check after awaiting target reads: a concurrent publish may have discovered a takeover.
                if self.catalog.is_fenced_out() {
                    return Err(KuraError::ManifestConflict("writer fenced out by another owner".into()));
                }
                let receipt = AnnotationReceipt { annotation_run_id: String::new(), generation: snap.generation, annotations_added: 0, annotations_skipped: skipped };
                return Ok(receipt);
            }
            match self.publish_annotation_batch(&kept, key, now_ms, Some(snap.generation)).await {
                // `annotations_added == 0`: the key was committed meanwhile; a retry skips nothing.
                Ok(r) => return Ok(AnnotationReceipt { annotations_skipped: if r.annotations_added > 0 { skipped } else { 0 }, ..r }),
                // Not published: re-check on the newer view (a fenced writer stops at the top).
                Err(e @ KuraError::ManifestConflict(_)) => conflict = e,
                Err(e) => return Err(e),
            }
        }
        Err(conflict)
    }
}

/// The items of a batch to publish, and how many were dropped.
pub(crate) struct LiveTargets {
    pub(crate) kept: Vec<Annotation>,
    pub(crate) skipped: usize,
}

/// Keep the items of `anns` whose target is live in `snap`, renumbering `batch_index` so the kept
/// items keep their order. A batch whose `idempotency_key` `snap` already committed keeps nothing
/// and skips nothing: it is a retry, answered like `publish_annotations` answers one.
pub(crate) async fn live_targets_only(io: &RunIo, snap: &Manifest, idempotency_key: Option<&str>, anns: Vec<Annotation>) -> Result<LiveTargets> {
    // Same op id as `Catalog::publish_annotations` records for a keyed batch.
    if idempotency_key.is_some_and(|k| snap.recent_ops.iter().any(|op| *op == format!("ann-idem:{k}"))) {
        return Ok(LiveTargets { kept: Vec::new(), skipped: 0 });
    }
    let mut trace_spans: HashMap<String, HashSet<String>> = HashMap::new();
    let mut live_threads: HashMap<String, bool> = HashMap::new();
    let mut kept = Vec::with_capacity(anns.len());
    let mut skipped = 0;
    for mut a in anns {
        let live = match (&a.trace_id, &a.thread_id) {
            (Some(t), _) => {
                if !trace_spans.contains_key(t) {
                    let spans = execute_trace_query(io, snap, TraceId::parse(t)?).await?;
                    trace_spans.insert(t.clone(), spans.iter().map(|s| s.span_id.to_ulid_string()).collect());
                }
                let spans = &trace_spans[t];
                a.span_id.as_ref().map_or(!spans.is_empty(), |s| spans.contains(s))
            }
            (None, Some(th)) => {
                if !live_threads.contains_key(th) {
                    let spans = execute_thread_query(io, snap, &ThreadId(th.clone())).await?;
                    live_threads.insert(th.clone(), !spans.is_empty());
                }
                live_threads[th]
            }
            (None, None) => false,
        };
        if live {
            a.batch_index = kept.len() as u32;
            kept.push(a);
        } else {
            skipped += 1;
        }
    }
    Ok(LiveTargets { kept, skipped })
}
