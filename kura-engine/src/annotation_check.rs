//! `POST /v1/annotations?skip_missing=true` (`Kura::add_annotations_skip_missing`): which items of
//! an annotation batch still have a live target. The caller holds `compact_lock` from before it
//! pins the snapshot until the batch is published, and `Kura::delete_data` holds the same lock, so
//! a GDPR delete runs either wholly before the check (its subject is skipped here) or wholly after
//! the publish (it erases the new annotation with the spans).
//!
//! A target is live when the pinned snapshot holds at least one visible span for it (superseded
//! copies are not counted, `trace_load.rs`): the exact `(trace_id, span_id)` for a span target,
//! any span of the trace for a trace target, any span of the thread for a thread-only target.
//! Ids are already normalised to ULID text by `add_annotations`' validation.

use std::collections::{HashMap, HashSet};

use crate::catalog::Manifest;
use crate::model::{Annotation, Result, ThreadId, TraceId};
use crate::store::RunIo;
use crate::trace_load::{execute_thread_query, execute_trace_query};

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
