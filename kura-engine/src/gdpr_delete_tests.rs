//! Regression tests for the zero-match GDPR delete path (`Kura::delete_data` finding no spans
//! and no annotations).
//!
//! The bug: the zero-match path used to only GET `CURRENT`, which left its ETag unchanged. A
//! conditional `CURRENT` PUT that writer A had sent earlier (and given up on after a timeout)
//! still carried that ETag in `If-Match`, so it could reach S3 AFTER the delete was acknowledged
//! and make the "erased" trace live again. The fix is a fencing CAS that advances the ETag.
//!
//! `HoldingStore` wraps `InMemory` and lets each test decide what happens to the next `CURRENT`
//! PUT: hold it "in flight" (the client sees a timeout, S3 has not applied it yet), drop the
//! response after applying it, or deliver every held PUT just before applying it.
//! `grace_timer_tests` reuses it to delay compaction PUTs past the deletion grace window.

use std::collections::VecDeque;
use std::fmt;
use std::ops::Range;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path as ObjPath;
use object_store::{
    Error as OsError, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result as OsResult,
};

use crate::catalog::SystemClock;
use crate::engine::{Config, Kura};
use crate::model::{
    AnnotationInput, DeleteRequest, KuraError, Span, SpanBatch, SpanId, ThreadId, TraceId,
};

pub(crate) const PREFIX: &str = "gdpr";
const CURRENT_KEY: &str = "gdpr/CURRENT";

/// What the wrapper does with the next `CURRENT` PUT it sees.
#[derive(Clone, Copy, Debug)]
pub(crate) enum CurrentPut {
    /// Keep the PUT in flight (not applied) and return a timeout error to the caller.
    Hold,
    /// Apply the PUT, then return an error as if the response was lost.
    DropResponse,
    /// Deliver every held PUT to S3 first, then apply this PUT normally.
    ReleaseHeldFirst,
}

#[derive(Default)]
struct HoldState {
    next_current: VecDeque<CurrentPut>,
    held: Vec<(ObjPath, Bytes, PutOptions)>,
}

#[derive(Default)]
pub(crate) struct HoldingStore {
    pub(crate) inner: InMemory,
    state: Mutex<HoldState>,
}

impl HoldingStore {
    pub(crate) fn queue(&self, action: CurrentPut) {
        self.state.lock().unwrap().next_current.push_back(action);
    }

    pub(crate) fn held_count(&self) -> usize {
        self.state.lock().unwrap().held.len()
    }

    /// Deliver every held PUT to S3 in send order, returning each S3 outcome.
    pub(crate) async fn release_held(&self) -> Vec<OsResult<PutResult>> {
        let held = std::mem::take(&mut self.state.lock().unwrap().held);
        let mut out = Vec::with_capacity(held.len());
        for (loc, bytes, opts) in held {
            out.push(self.inner.put_opts(&loc, PutPayload::from(bytes), opts).await);
        }
        out
    }
}

impl fmt::Debug for HoldingStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "HoldingStore")
    }
}

impl fmt::Display for HoldingStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "HoldingStore")
    }
}

#[async_trait]
impl ObjectStore for HoldingStore {
    async fn put_opts(
        &self,
        location: &ObjPath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> OsResult<PutResult> {
        let action = if location.as_ref() == CURRENT_KEY {
            self.state.lock().unwrap().next_current.pop_front()
        } else {
            None
        };
        let bytes = Bytes::from(payload);
        let injected = |msg: &'static str| OsError::Generic {
            store: "HoldingStore",
            source: msg.into(),
        };
        match action {
            Some(CurrentPut::Hold) => {
                self.state.lock().unwrap().held.push((location.clone(), bytes, opts));
                Err(injected("injected timeout; conditional PUT still in flight"))
            }
            Some(CurrentPut::DropResponse) => {
                self.inner.put_opts(location, PutPayload::from(bytes), opts).await?;
                Err(injected("injected dropped response after commit"))
            }
            Some(CurrentPut::ReleaseHeldFirst) => {
                for res in self.release_held().await {
                    assert!(res.is_ok(), "held PUT should land before the fencing CAS: {res:?}");
                }
                self.inner.put_opts(location, PutPayload::from(bytes), opts).await
            }
            None => self.inner.put_opts(location, PutPayload::from(bytes), opts).await,
        }
    }

    async fn put_multipart_opts(
        &self,
        location: &ObjPath,
        opts: PutMultipartOptions,
    ) -> OsResult<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &ObjPath, options: GetOptions) -> OsResult<GetResult> {
        self.inner.get_opts(location, options).await
    }

    async fn get_range(&self, location: &ObjPath, range: Range<u64>) -> OsResult<Bytes> {
        self.inner.get_range(location, range).await
    }

    async fn delete(&self, location: &ObjPath) -> OsResult<()> {
        self.inner.delete(location).await
    }

    fn list(&self, prefix: Option<&ObjPath>) -> BoxStream<'static, OsResult<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&ObjPath>) -> OsResult<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy(&self, from: &ObjPath, to: &ObjPath) -> OsResult<()> {
        self.inner.copy(from, to).await
    }

    async fn copy_if_not_exists(&self, from: &ObjPath, to: &ObjPath) -> OsResult<()> {
        self.inner.copy_if_not_exists(from, to).await
    }
}

fn config(read_only: bool) -> Config {
    let mut cfg = Config::default();
    cfg.s3.prefix = PREFIX.into();
    cfg.cache_max_bytes = 8 * 1024 * 1024;
    cfg.auto_compact_wal_runs = 0;
    cfg.read_only = read_only;
    cfg.replica_poll_ms = 60_000;
    cfg
}

async fn open(store: &Arc<HoldingStore>, read_only: bool) -> Kura {
    Kura::open_with_store_and_clock(config(read_only), store.clone(), Arc::new(SystemClock))
        .await
        .unwrap()
}

pub(crate) fn span(trace: u128, span_num: u128) -> Span {
    let now_ms = now_ms();
    Span {
        trace_id: TraceId(trace),
        span_id: SpanId(span_num),
        parent_span_id: None,
        thread_id: ThreadId(format!("gdpr-thread-{trace}")),
        turn_index: 0,
        agent: "gdpr-agent".into(),
        name: "llm.chat".into(),
        span_type: "llm".into(),
        status: "ok".into(),
        model: None,
        provider: None,
        tool_name: None,
        start_time_ms: now_ms,
        end_time_ms: now_ms + 10,
        arrival_time_ms: now_ms,
        input_tokens: 1,
        output_tokens: 1,
        cost_usd: 0.0,
        prompt: Some(format!("personal data of trace {trace}")),
        completion: None,
        tool_io_text: None,
        attributes_json: "{}".into(),
        feed_ms: None,
    }
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

fn delete_trace(trace: u128) -> DeleteRequest {
    DeleteRequest {
        trace_id: Some(TraceId(trace).to_ulid_string()),
        ..Default::default()
    }
}

fn annotation(trace: u128) -> AnnotationInput {
    AnnotationInput {
        trace_id: Some(TraceId(trace).to_ulid_string()),
        span_id: None,
        thread_id: None,
        key: "pii_review".into(),
        score: Some(1.0),
        label: Some("contains-email".into()),
        comment: None,
        source: "evaluator".into(),
        idempotency_key: None,
    }
}

/// Writer A ingests trace `X` (a live baseline trace keeps `CURRENT` non-empty), but the
/// `CURRENT` PUT for `X` is held in flight, so A's ingest fails without knowing the outcome.
async fn writer_with_in_flight_trace(store: &Arc<HoldingStore>, x: u128) -> Kura {
    let a = open(store, false).await;
    a.ingest(SpanBatch { batch_id: Some("baseline".into()), spans: vec![span(1, 1)] })
        .await
        .unwrap();
    store.queue(CurrentPut::Hold);
    let err = a
        .ingest(SpanBatch { batch_id: Some("x".into()), spans: vec![span(x, 100), span(x, 101)] })
        .await;
    assert!(err.is_err(), "held CURRENT PUT must surface as an ingest error");
    assert_eq!(store.held_count(), 1);
    a
}

fn assert_precondition_failed(results: &[OsResult<PutResult>]) {
    assert!(!results.is_empty());
    for res in results {
        assert!(
            matches!(res, Err(OsError::Precondition { .. })),
            "delayed CURRENT PUT must be rejected with 412 after the delete ack, got {res:?}"
        );
    }
}

/// A fresh read-only replica reads `CURRENT` straight from S3: what any reader would see now.
async fn live_spans_and_annotations(store: &Arc<HoldingStore>, x: u128) -> (usize, usize) {
    let replica = open(store, true).await;
    let spans = replica.query_trace_detail(TraceId(x)).await.unwrap().len();
    let x_str = TraceId(x).to_ulid_string();
    let anns = replica.list_annotations(Some(&x_str), None, None).await.unwrap().len();
    (spans, anns)
}

#[tokio::test]
async fn zero_match_delete_fences_delayed_wal_put() {
    let store = Arc::new(HoldingStore::default());
    let x = 42;
    let a = writer_with_in_flight_trace(&store, x).await;

    let before_gen = a.stats().await.generation;
    let report = a.delete_data(&delete_trace(x)).await.unwrap();
    assert_eq!(report.spans_deleted, 0);
    assert!(report.purged_immediately);
    assert!(report.generation > before_gen, "zero-match fence must advance generation");

    // The delayed PUT finally reaches S3 after the GDPR ack: it MUST NOT resurrect trace X.
    assert_precondition_failed(&store.release_held().await);
    assert_eq!(live_spans_and_annotations(&store, x).await, (0, 0));
    // The baseline trace is untouched by the fencing CAS.
    assert_eq!(a.query_trace_detail(TraceId(1)).await.unwrap().len(), 1);
}

#[tokio::test]
async fn zero_match_delete_fences_delayed_annotation_put() {
    let store = Arc::new(HoldingStore::default());
    let x = 43;
    let a = open(&store, false).await;
    a.ingest(SpanBatch { batch_id: Some("baseline".into()), spans: vec![span(1, 1)] })
        .await
        .unwrap();
    store.queue(CurrentPut::Hold);
    assert!(a.add_annotations(vec![annotation(x)]).await.is_err());
    assert_eq!(store.held_count(), 1);

    let report = a.delete_data(&delete_trace(x)).await.unwrap();
    assert_eq!((report.spans_deleted, report.annotations_deleted), (0, 0));

    assert_precondition_failed(&store.release_held().await);
    assert_eq!(live_spans_and_annotations(&store, x).await, (0, 0));
}

#[tokio::test]
async fn delayed_put_landing_before_fence_is_found_and_deleted() {
    let store = Arc::new(HoldingStore::default());
    let x = 44;
    let a = writer_with_in_flight_trace(&store, x).await;

    // The held WAL PUT lands on S3 right before the zero-match fencing CAS, so the CAS gets 412,
    // `delete_data` adopts the newer `CURRENT`, rescans, and erases trace X for real.
    store.queue(CurrentPut::ReleaseHeldFirst);
    let report = a.delete_data(&delete_trace(x)).await.unwrap();
    assert_eq!(report.spans_deleted, 2);
    assert_eq!(store.held_count(), 0);
    assert_eq!(live_spans_and_annotations(&store, x).await, (0, 0));
}

#[tokio::test]
async fn fenced_writer_zero_match_delete_returns_fenced_error() {
    let store = Arc::new(HoldingStore::default());
    let x = 45;
    let a = open(&store, false).await;
    a.ingest(SpanBatch { batch_id: Some("baseline".into()), spans: vec![span(1, 1)] })
        .await
        .unwrap();
    let b = open(&store, false).await;

    let err = a.delete_data(&delete_trace(x)).await.unwrap_err();
    assert!(matches!(err, KuraError::ManifestConflict(_)), "expected fenced error, got {err:?}");
    assert!(a.is_fenced_out());
    assert!(!b.is_fenced_out());
}

#[tokio::test]
async fn zero_match_fence_with_lost_response_still_fences_delayed_put() {
    let store = Arc::new(HoldingStore::default());
    let x = 46;
    let a = writer_with_in_flight_trace(&store, x).await;

    // Our fencing CAS lands but its response is lost: reconciliation sees CURRENT advanced
    // with exactly the runs/annotations we scanned, so the ack is safe.
    store.queue(CurrentPut::DropResponse);
    let report = a.delete_data(&delete_trace(x)).await.unwrap();
    assert_eq!(report.spans_deleted, 0);

    assert_precondition_failed(&store.release_held().await);
    assert_eq!(live_spans_and_annotations(&store, x).await, (0, 0));
}

#[tokio::test]
async fn zero_match_fence_timeout_never_falsely_acknowledges() {
    let store = Arc::new(HoldingStore::default());
    let x = 47;
    let a = writer_with_in_flight_trace(&store, x).await;

    // Our fencing CAS also times out without landing: CURRENT still holds the old ETag, so the
    // earlier WAL PUT could still land. `delete_data` MUST return an error, not "0 deleted".
    store.queue(CurrentPut::Hold);
    assert!(a.delete_data(&delete_trace(x)).await.is_err());

    // Both held PUTs target the same ETag: the WAL PUT lands (X goes live), our stale fence 412s.
    let results = store.release_held().await;
    assert!(results[0].is_ok());
    assert_precondition_failed(&results[1..]);
    assert_eq!(live_spans_and_annotations(&store, x).await.0, 2);

    // The client retries the delete: the fence 412s, A adopts CURRENT, rescans and erases X.
    let report = a.delete_data(&delete_trace(x)).await.unwrap();
    assert_eq!(report.spans_deleted, 2);
    assert_eq!(live_spans_and_annotations(&store, x).await, (0, 0));
}

#[tokio::test]
async fn read_only_replica_rejects_delete_before_any_cas() {
    let store = Arc::new(HoldingStore::default());
    let _writer = open(&store, false).await;
    let replica = open(&store, true).await;
    store.queue(CurrentPut::Hold);
    let err = replica.delete_data(&delete_trace(48)).await.unwrap_err();
    assert!(matches!(err, KuraError::ReadOnly(_)), "got {err:?}");
    assert_eq!(store.held_count(), 0, "read-only replica must not attempt a CURRENT PUT");
}

#[tokio::test]
async fn zero_match_delete_preserves_revoked_run_ids_above_cap() {
    let store = Arc::new(HoldingStore::default());
    let a = open(&store, false).await;
    a.ingest(SpanBatch { batch_id: Some("erased".into()), spans: vec![span(50, 50)] })
        .await
        .unwrap();
    let revoked_id = a.pin_manifest().live_runs[0].id.clone();

    // Hold a reader pin so the deleted run stays in `retired_runs` and on disk while revoked.
    let _pin_a = a.pin_manifest();
    let del = a.delete_data(&delete_trace(50)).await.unwrap();
    assert_eq!(del.spans_deleted, 1);
    assert!(!del.purged_immediately);

    // Pad `revoked_run_ids` (and matching `retired_runs` entries so pruning cannot drop them as
    // already-purged) to 4,097 entries with `revoked_id` oldest at index 0, simulating a bulk
    // delete that exceeded the 4,096 prune cap while a reader pin kept the retired runs alive.
    let path = ObjPath::from(CURRENT_KEY);
    let raw = store.inner.get(&path).await.unwrap().bytes().await.unwrap();
    let mut manifest: crate::catalog::Manifest = serde_json::from_slice(&raw).unwrap();
    assert_eq!(manifest.revoked_run_ids.first().map(String::as_str), Some(revoked_id.as_str()));
    let retired_template = manifest.retired_runs[0].clone();
    for i in 0..4_096 {
        let extra_id = format!("01ZZZEXTRA{i:016}");
        manifest.retired_runs.push(crate::catalog::RetiredRunEntry {
            id: extra_id.clone(),
            object_key: format!("{PREFIX}/runs/{extra_id}.krun"),
            ..retired_template.clone()
        });
        manifest.revoked_run_ids.push(extra_id);
    }
    let body = serde_json::to_vec(&manifest).unwrap();
    store.inner.put(&path, PutPayload::from_bytes(Bytes::from(body))).await.unwrap();

    // Writer B inherits the retired runs and all 4,097 revocations, then runs a zero-match delete.
    let b = open(&store, false).await;
    let _pin_b = b.pin_manifest();
    assert!(
        b.read_run_range(&revoked_id, 0, 8).await.unwrap().is_none(),
        "revoked run must be refused before zero-match delete"
    );

    let before_gen = b.stats().await.generation;
    let zero = b.delete_data(&delete_trace(999)).await.unwrap();
    assert_eq!(zero.spans_deleted, 0);
    assert!(zero.generation > before_gen);

    // Zero-match fence must NOT prune `revoked_run_ids`: all 4,097 survive and the pinned run stays unreadable.
    let after = b.pin_manifest();
    assert_eq!(after.revoked_run_ids.len(), 4_097);
    assert!(
        after.revoked_run_ids.contains(&revoked_id),
        "zero-match fence dropped an active revocation"
    );
    assert!(
        b.read_run_range(&revoked_id, 0, 8).await.unwrap().is_none(),
        "pinned revoked run became readable again after zero-match delete"
    );
}
