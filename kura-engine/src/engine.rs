//! `Kura` engine handle coordinating ingest, compaction, recovery, and pinned queries.

use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::stream::{self, StreamExt, TryStreamExt};
use serde::{Deserialize, Serialize};
use tokio::sync::{broadcast, watch, Mutex, Notify, OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinHandle;
use ulid::Ulid;

use crate::aggregate::execute_aggregate_query;
use crate::dedup::{batch_digest_hex, dedup_batch, read_live_run_spans, superseded};
use crate::catalog::{
    effective_annotations, encode_annotations_parquet, encode_annotations_zstd,
    load_all_annotations, stamped_annotation_batches, AnnotationRunRef, Catalog, WalPublishError,
    WalPublishResult,
};
use crate::metrics::Metrics;
use crate::model::{
    AgentCount, AggregateRequest, AggregateResponse, Annotation, AnnotationInput,
    AnnotationReceipt, CommitReceipt, DeleteReport, DeleteRequest, GcReport, KuraError,
    MetadataFilter, MetadataRow, Result, RetentionReport, RetentionRequest, SearchRequest,
    SearchResponse, SearchSpansResponse, Span, SpanBatch, TailGapEvent, TailSpanEvent, ThreadId,
    ThreadPatternQuery,
    ThreadPatternResponse, ThreadSummary, TraceDiffRequest, TraceDiffResponse, TraceId,
    TracePatternQuery, TracePatternResponse, TraceSpan,
};
use crate::query::{
    eval_tail_run, execute_complex_search_with_max_limit,
    execute_filter_query, execute_fts_count_by_agent, execute_fts_search_spans,
    execute_list_threads, execute_thread_detail_query, execute_thread_query,
    execute_trace_detail_query, execute_trace_query,
};
use crate::promoted_attrs::PromotedAttrs;
#[cfg(test)]
use crate::run::build_run;
use crate::run::{
    admit_bloom_frame, admit_built_run_to_cache, build_run_with, load_cols, load_routes,
    read_all_run_spans_uncached, RunKind, RunRef,
};
use crate::search::parse_query;
use crate::store::{CasOutcome, RunIo, S3Config};
use crate::trajectory::{
    execute_thread_pattern_query, execute_trace_diff, execute_trace_pattern_query,
};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Config {
    pub s3: S3Config,
    /// Optional local single-process data directory (`--data-dir`). When set, Kura stores
    /// `CURRENT` and `runs/*.krun` directly on local disk using atomic conditional writes and an
    /// exclusive writer lock file (`.kura.lock`), with zero S3 or Docker required.
    #[serde(default)]
    pub data_dir: Option<PathBuf>,
    /// Byte-weighted RAM cache ceiling for immutable object ranges (default 512 MiB).
    pub cache_max_bytes: u64,
    /// Optional local NVMe directory for persistent immutable range caching across restarts.
    pub disk_cache_dir: Option<PathBuf>,
    /// Byte ceiling for the local NVMe disk cache when enabled (default 2 GiB).
    pub disk_cache_max_bytes: u64,
    /// Zstd compression level for WAL runs (default 3 — fast ingest freshness).
    pub wal_zstd_level: i32,
    /// Zstd compression level for compacted runs (default 6 — tight S3 footprint).
    pub compact_zstd_level: i32,
    /// Max spans merged in one bounded-RAM compaction step (default 55,000 ~= 1.3 GB raw).
    pub compact_batch_max_rows: usize,
    /// Max spans per compacted output run before splitting on thread boundaries (default 60,000).
    pub max_spans_per_compacted_run: usize,
    /// Automatic background compaction WAL run count trigger (0 disables background task).
    pub auto_compact_wal_runs: usize,
    /// Automatic background compaction uncompacted WAL row count trigger.
    pub auto_compact_wal_rows: usize,
    /// Stateless read-only replica mode: polls `CURRENT` ETag, never writes or fences `CURRENT`.
    pub read_only: bool,
    /// Poll interval in milliseconds for read-only replicas checking `CURRENT` ETag (default 2,000 ms).
    pub replica_poll_ms: u64,
    /// Optional retention window in days: runs whose `max_start_ms` is older are expired automatically.
    pub retention_days: Option<u32>,
    /// Keep traces containing error/timeout spans forever when expiring runs via retention.
    #[serde(default)]
    pub retention_keep_errors: bool,
    /// Keep annotated/scored traces forever when expiring runs via retention.
    #[serde(default)]
    pub retention_keep_annotated: bool,
    /// Minimum age in seconds before an unreferenced `runs/{ulid}.krun` object is swept by orphan GC (default 3,600s).
    pub orphan_gc_grace_secs: u64,
    /// Minimum wall-clock grace delay in seconds before deleting retired runs (after local readers
    /// drain), protecting stateless `--read-only` replicas across polling intervals (default 30s).
    pub retired_deletion_grace_secs: u64,
    /// Maximum number of concurrent HTTP ingest requests admitted before backpressure (default 16).
    pub max_concurrent_ingests: usize,
    /// Maximum number of concurrent read queries admitted before returning `429 Too Many Requests` (default 8).
    #[serde(default = "default_max_concurrent_queries")]
    pub max_concurrent_queries: usize,
    /// Per-query execution timeout in seconds before returning `504 Gateway Timeout` (default 30s).
    #[serde(default = "default_query_timeout_secs")]
    pub query_timeout_secs: u64,
    /// Optional bearer token protecting admin endpoints (`/v1/compact`, `/v1/admin/gc`).
    #[serde(default)]
    pub admin_token: Option<String>,
    /// Attributes written as typed Parquet columns + `cols` sidecar numbers in every new run
    /// (`--promote-attr`, see `promoted_attrs.rs`). Empty (the default) writes the plain layout.
    #[serde(default)]
    pub promoted_attrs: PromotedAttrs,
    /// Memory ceiling in MiB for one `POST /v1/sql` / `kura_sql` query (`--features sql` builds).
    #[serde(default = "crate::sql_http::default_sql_memory_limit_mb")]
    pub sql_memory_limit_mb: u64,
}

fn default_max_concurrent_queries() -> usize {
    8
}

fn default_query_timeout_secs() -> u64 {
    30
}

impl Default for Config {
    fn default() -> Self {
        Self {
            s3: S3Config::default(),
            data_dir: None,
            cache_max_bytes: 512 * 1024 * 1024,
            disk_cache_dir: None,
            disk_cache_max_bytes: 2 * 1024 * 1024 * 1024,
            wal_zstd_level: 3,
            compact_zstd_level: 6,
            compact_batch_max_rows: 55_000,
            max_spans_per_compacted_run: 60_000,
            auto_compact_wal_runs: 32,
            auto_compact_wal_rows: 48_000,
            read_only: false,
            replica_poll_ms: 2_000,
            retention_days: None,
            retention_keep_errors: false,
            retention_keep_annotated: false,
            orphan_gc_grace_secs: 3_600,
            retired_deletion_grace_secs: 30,
            max_concurrent_ingests: 16,
            max_concurrent_queries: default_max_concurrent_queries(),
            query_timeout_secs: default_query_timeout_secs(),
            admin_token: None,
            promoted_attrs: PromotedAttrs::default(),
            sql_memory_limit_mb: crate::sql_http::default_sql_memory_limit_mb(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CompactReport {
    pub generation: u64,
    pub runs_compacted: usize,
    pub rows_compacted: usize,
    pub output_runs: usize,
    pub total_object_bytes: u64,
    pub parquet_bytes: u64,
    pub routes_bytes: u64,
    pub filter_bytes: u64,
    pub fts_bytes: u64,
    pub elapsed_ms: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct EngineStats {
    pub generation: u64,
    pub live_runs: usize,
    pub wal_runs: usize,
    pub compacted_runs: usize,
    pub total_rows: u64,
    pub total_object_bytes: u64,
    pub parquet_bytes: u64,
    pub routes_bytes: u64,
    pub filter_bytes: u64,
    pub fts_bytes: u64,
    pub cache_weighted_bytes: u64,
    pub cache_entries: u64,
    pub disk_cache_bytes: u64,
    pub disk_cache_entries: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LiveRunInfo {
    pub id: String,
    pub kind: String,
    pub row_count: u32,
    pub object_bytes: u64,
    pub min_start_ms: i64,
    pub max_start_ms: i64,
    pub object_key: String,
    pub http_path: String,
    pub s3_uri: Option<String>,
    pub local_path: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LiveRunsResponse {
    pub generation: u64,
    pub storage_mode: String,
    pub runs: Vec<LiveRunInfo>,
}

struct InFlightUploadGuard {
    set: Arc<std::sync::Mutex<HashSet<String>>>,
    keys: Vec<String>,
}

impl InFlightUploadGuard {
    fn register(set: Arc<std::sync::Mutex<HashSet<String>>>, key: String) -> Self {
        set.lock().unwrap().insert(key.clone());
        Self {
            set,
            keys: vec![key],
        }
    }

    fn register_many(set: Arc<std::sync::Mutex<HashSet<String>>>, keys: Vec<String>) -> Self {
        {
            let mut guard = set.lock().unwrap();
            for k in &keys {
                guard.insert(k.clone());
            }
        }
        Self { set, keys }
    }
}

impl Drop for InFlightUploadGuard {
    fn drop(&mut self) {
        let mut guard = self.set.lock().unwrap();
        for k in &self.keys {
            guard.remove(k);
        }
    }
}

struct WriteActivityGuard {
    active: Arc<AtomicUsize>,
    drained: Arc<Notify>,
}

impl WriteActivityGuard {
    fn enter(active: Arc<AtomicUsize>, drained: Arc<Notify>) -> Self {
        active.fetch_add(1, Ordering::SeqCst);
        Self { active, drained }
    }
}

impl Drop for WriteActivityGuard {
    fn drop(&mut self) {
        if self.active.fetch_sub(1, Ordering::SeqCst) == 1 {
            self.drained.notify_waiters();
        }
    }
}

async fn wait_shutdown(rx: &mut watch::Receiver<bool>) {
    if *rx.borrow() {
        return;
    }
    while rx.changed().await.is_ok() {
        if *rx.borrow() {
            return;
        }
    }
}

const TAIL_BROADCAST_CAPACITY: usize = 256;

#[derive(Clone, Debug)]
pub(crate) enum TailNotification {
    NewRun { run: RunRef, generation: u64 },
    Gap { reason: String, generation: u64 },
}

/// Items produced by a live SSE tail subscription (`GET /v1/tail`).
#[derive(Clone, Debug)]
pub enum TailItem {
    Spans {
        spans: Vec<TailSpanEvent>,
        truncated: bool,
    },
    Gap(TailGapEvent),
}

/// Live tail subscription that evaluates incoming committed WAL runs against one `/v1/search`
/// expression (re-evaluating relative `now` bounds on each batch), restricts evaluation to live
/// non-revoked runs, cancels promptly on shutdown, and never blocks in-flight HTTP ingests.
pub struct TailSubscription {
    io: Arc<RunIo>,
    catalog: Arc<Catalog>,
    heavy_sem: Arc<Semaphore>,
    query: String,
    rx: broadcast::Receiver<TailNotification>,
    tail_shutdown_rx: watch::Receiver<bool>,
}

impl TailSubscription {
    /// True once `begin_shutdown()` / `SIGTERM` has signaled live tail streams to close.
    pub fn is_shutting_down(&self) -> bool {
        *self.tail_shutdown_rx.borrow()
    }

    /// True if `run_id` has been revoked by GDPR/PII erasure since evaluation started.
    pub fn is_run_revoked(&self, run_id: &str) -> bool {
        self.catalog.is_run_revoked(run_id)
    }

    /// Wait for the next matching span batch or gap notification.
    /// Returns `None` cleanly on engine shutdown or channel close, cancelling in-flight evaluations.
    pub async fn next_item(&mut self) -> Option<TailItem> {
        loop {
            let notif = tokio::select! {
                biased;
                _ = wait_shutdown(&mut self.tail_shutdown_rx) => return None,
                recv = self.rx.recv() => recv,
            };
            match notif {
                Err(broadcast::error::RecvError::Closed) => return None,
                Err(broadcast::error::RecvError::Lagged(skipped)) => {
                    return Some(TailItem::Gap(TailGapEvent {
                        reason: "subscriber lagged behind live ingest; backfill via POST /v1/spans/filter"
                            .into(),
                        skipped_batches: Some(skipped),
                        generation: None,
                    }));
                }
                Ok(TailNotification::Gap { reason, generation }) => {
                    return Some(TailItem::Gap(TailGapEvent {
                        reason,
                        skipped_batches: None,
                        generation: Some(generation),
                    }));
                }
                Ok(TailNotification::NewRun { run, generation }) => {
                    // Restrict tail evaluation strictly to LIVE non-revoked runs so GDPR erasure
                    // of a compacted successor can never leak rows from a retired WAL ancestor.
                    let Some(snap) = self.catalog.pin_live_run(&run.id) else {
                        return Some(TailItem::Gap(TailGapEvent {
                            reason: format!(
                                "run '{}' is no longer live (compacted or revoked); backfill via POST /v1/spans/filter",
                                run.id
                            ),
                            skipped_batches: Some(1),
                            generation: Some(generation),
                        }));
                    };
                    // Re-parse relative `now` bounds (`start:>now-5m`, `start:<now`) against current clock!
                    let expr = match parse_query(&self.query, self.catalog.now_ms()) {
                        Ok(e) => e,
                        Err(e) => {
                            return Some(TailItem::Gap(TailGapEvent {
                                reason: format!("tail filter re-parse failed: {e}"),
                                skipped_batches: Some(1),
                                generation: Some(generation),
                            }));
                        }
                    };
                    let eval_res = tokio::select! {
                        biased;
                        _ = wait_shutdown(&mut self.tail_shutdown_rx) => return None,
                        res = eval_tail_run(&self.io, &snap, &run, generation, &expr, &self.heavy_sem) => res,
                    };
                    match eval_res {
                        Ok((spans, truncated)) if !spans.is_empty() || truncated => {
                            if self.catalog.is_run_revoked(&run.id) {
                                return Some(TailItem::Gap(TailGapEvent {
                                    reason: format!(
                                        "run '{}' was revoked during tail evaluation; omitted",
                                        run.id
                                    ),
                                    skipped_batches: Some(1),
                                    generation: Some(generation),
                                }));
                            }
                            return Some(TailItem::Spans { spans, truncated });
                        }
                        Ok(_) => continue,
                        Err(e) => {
                            tracing::warn!(run_id = %run.id, error = %e, "tail run evaluation failed; emitting gap");
                            return Some(TailItem::Gap(TailGapEvent {
                                reason: format!("failed to read run '{}': {e}", run.id),
                                skipped_batches: Some(1),
                                generation: Some(generation),
                            }));
                        }
                    }
                }
            }
        }
    }
}

async fn refresh_replica_and_notify(
    catalog: &Catalog,
    tail_tx: &broadcast::Sender<TailNotification>,
) -> Result<bool> {
    let Some((prev, next)) = catalog.refresh_from_s3_diff().await? else {
        return Ok(false);
    };
    if tail_tx.receiver_count() == 0 {
        return Ok(true);
    }
    let prev_ids: HashSet<&str> = prev.live_runs.iter().map(|r| r.id.as_str()).collect();
    let next_ids: HashSet<&str> = next.live_runs.iter().map(|r| r.id.as_str()).collect();
    let prev_receipt_runs: HashSet<&str> = prev
        .recent_receipts
        .iter()
        .map(|r| r.receipt.run_id.as_str())
        .collect();
    let receipt_gen_by_run: std::collections::HashMap<&str, u64> = next
        .recent_receipts
        .iter()
        .map(|r| (r.receipt.run_id.as_str(), r.receipt.generation))
        .collect();

    let mut new_wals: Vec<RunRef> = next
        .live_runs
        .iter()
        .filter(|r| r.kind == RunKind::Wal && !prev_ids.contains(r.id.as_str()))
        .cloned()
        .collect();
    new_wals.sort_by(|a, b| {
        let ga = receipt_gen_by_run
            .get(a.id.as_str())
            .copied()
            .unwrap_or(next.generation);
        let gb = receipt_gen_by_run
            .get(b.id.as_str())
            .copied()
            .unwrap_or(next.generation);
        ga.cmp(&gb)
            .then_with(|| a.min_start_ms.cmp(&b.min_start_ms))
            .then_with(|| a.id.cmp(&b.id))
    });

    // Exact gap detection via `recent_receipts` diff:
    // 1. Any newly committed ingest receipt whose `run_id` is already absent from `next.live_runs`
    //    was committed AND compacted/deleted between polls -> emit Gap.
    // 2. If `prev.recent_receipts` was non-empty and shares zero overlap with `next.recent_receipts`,
    //    > 1,000 ingests landed between polls (receipt ring overflowed) -> emit Gap.
    let missed_ingested_run = next.recent_receipts.iter().any(|r| {
        !prev_receipt_runs.contains(r.receipt.run_id.as_str())
            && !next_ids.contains(r.receipt.run_id.as_str())
    });
    let receipt_ring_overflowed = !prev_receipt_runs.is_empty()
        && !next
            .recent_receipts
            .iter()
            .any(|r| prev_receipt_runs.contains(r.receipt.run_id.as_str()));
    if missed_ingested_run || receipt_ring_overflowed {
        let _ = tail_tx.send(TailNotification::Gap {
            reason: "new spans were committed and compacted/expired between replica polls; backfill via POST /v1/spans/filter"
                .into(),
            generation: next.generation,
        });
    }
    for run in new_wals {
        let commit_gen = receipt_gen_by_run
            .get(run.id.as_str())
            .copied()
            .unwrap_or(next.generation);
        let _ = tail_tx.send(TailNotification::NewRun {
            run,
            generation: commit_gen,
        });
    }
    Ok(true)
}

pub struct Kura {
    pub(crate) io: Arc<RunIo>,
    pub(crate) catalog: Arc<Catalog>,
    pub(crate) metrics: Arc<Metrics>,
    in_flight_uploads: Arc<std::sync::Mutex<HashSet<String>>>,
    active_writes: Arc<AtomicUsize>,
    writes_drained: Arc<Notify>,
    bg_tasks: Mutex<Vec<JoinHandle<()>>>,
    pub(crate) compact_lock: Arc<Mutex<()>>,
    compact_notify: Arc<Notify>,
    query_sem: Arc<Semaphore>,
    tail_eval_sem: Arc<Semaphore>,
    ann_parquet_cache: Arc<Mutex<Option<(Vec<String>, bytes::Bytes, String)>>>,
    tail_tx: broadcast::Sender<TailNotification>,
    tail_shutdown_tx: watch::Sender<bool>,
    shutdown_tx: watch::Sender<bool>,
    shutdown: Arc<AtomicBool>,
    pub(crate) feed: Arc<crate::feed::FeedStamper>,
    /// Serialises saved-rule verdict compare-and-write (`rules_eval::write_verdicts`).
    pub(crate) rule_verdict_lock: Mutex<()>,
    pub(crate) cfg: Config,
}

impl Drop for Kura {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::SeqCst);
        let _ = self.tail_shutdown_tx.send(true);
        let _ = self.shutdown_tx.send(true);
        self.compact_notify.notify_waiters();
    }
}

impl Kura {
    /// Open Kura against S3 (default) or a local single-process `--data-dir`.
    /// Writers recover and fence `CURRENT`; `--read-only` replicas read `CURRENT` without fencing.
    pub async fn open(cfg: Config) -> Result<Self> {
        let metrics = Arc::new(Metrics::default());
        let io = if let Some(ref dir) = cfg.data_dir {
            Arc::new(RunIo::local_dir(
                dir.clone(),
                &cfg.s3.prefix,
                cfg.read_only,
                cfg.cache_max_bytes,
                metrics.clone(),
            )?)
        } else {
            Arc::new(RunIo::s3(
                &cfg.s3,
                cfg.cache_max_bytes,
                cfg.disk_cache_dir.clone(),
                cfg.disk_cache_max_bytes,
                metrics.clone(),
            )?)
        };
        let grace = Duration::from_secs(cfg.retired_deletion_grace_secs);
        let catalog = if cfg.read_only {
            Arc::new(Catalog::open_read_only(io.clone(), grace).await?)
        } else {
            Arc::new(Catalog::open(io.clone(), grace).await?)
        };
        Ok(Self::from_parts(io, catalog, metrics, cfg))
    }

    /// In-memory constructor for fast deterministic unit tests.
    pub async fn open_in_memory(cfg: Config) -> Result<Self> {
        let metrics = Arc::new(Metrics::default());
        let io = Arc::new(RunIo::in_memory(
            &cfg.s3.prefix,
            cfg.cache_max_bytes,
            cfg.disk_cache_dir.clone(),
            cfg.disk_cache_max_bytes,
            metrics.clone(),
        )?);
        let grace = Duration::from_secs(cfg.retired_deletion_grace_secs);
        let catalog = if cfg.read_only {
            Arc::new(Catalog::open_read_only(io.clone(), grace).await?)
        } else {
            Arc::new(Catalog::open(io.clone(), grace).await?)
        };
        Ok(Self::from_parts(io, catalog, metrics, cfg))
    }

    /// Test constructor injecting a shared `ObjectStore` (e.g. `FaultyCasStore`) and deterministic `Clock`.
    #[cfg(any(test, feature = "fuzzing"))]
    pub(crate) async fn open_with_store_and_clock(
        cfg: Config,
        store: Arc<dyn object_store::ObjectStore>,
        clock: Arc<dyn crate::catalog::Clock>,
    ) -> Result<Self> {
        let metrics = Arc::new(Metrics::default());
        let io = Arc::new(RunIo::with_shared_store(
            store,
            &cfg.s3.prefix,
            cfg.cache_max_bytes,
            cfg.disk_cache_dir.clone(),
            cfg.disk_cache_max_bytes,
            metrics.clone(),
        )?);
        let grace = Duration::from_secs(cfg.retired_deletion_grace_secs);
        let catalog = if cfg.read_only {
            Arc::new(Catalog::open_read_only_with_clock(io.clone(), grace, clock).await?)
        } else {
            Arc::new(Catalog::open_with_clock(io.clone(), grace, clock).await?)
        };
        Ok(Self::from_parts(io, catalog, metrics, cfg))
    }

    #[cfg(test)]
    pub(crate) fn pin_manifest(&self) -> Arc<crate::catalog::Manifest> {
        self.catalog.pin()
    }

    #[cfg(test)]
    pub(crate) async fn reclaim_retired_now(&self) {
        self.catalog.reclaim_drained_retired().await;
    }

    /// Upload and publish a hand-built run (e.g. a legacy `deduped: false` run holding repeats).
    #[cfg(test)]
    pub(crate) async fn publish_built_run_for_test(&self, built: crate::run::BuiltRun) {
        self.io.put_if_absent(&built.run_ref.object_key, built.object_bytes).await.unwrap();
        let res = self.catalog.publish_wal(built.run_ref, None, "test".into(), None).await;
        assert!(res.is_ok(), "test run publish failed");
    }

    fn from_parts(io: Arc<RunIo>, catalog: Arc<Catalog>, metrics: Arc<Metrics>, cfg: Config) -> Self {
        let in_flight_uploads = Arc::new(std::sync::Mutex::new(HashSet::new()));
        let active_writes = Arc::new(AtomicUsize::new(0));
        let writes_drained = Arc::new(Notify::new());
        let compact_lock = Arc::new(Mutex::new(()));
        let compact_notify = Arc::new(Notify::new());
        let (tail_tx, _) = broadcast::channel(TAIL_BROADCAST_CAPACITY);
        let (tail_shutdown_tx, _tail_shutdown_rx) = watch::channel(false);
        let (shutdown_tx, _shutdown_rx) = watch::channel(false);
        let shutdown = Arc::new(AtomicBool::new(false));
        let mut bg_tasks = Vec::new();

        if cfg.read_only {
            let poll_cat = catalog.clone();
            let poll_tail = tail_tx.clone();
            let poll_stop = shutdown.clone();
            let mut poll_stop_rx = shutdown_tx.subscribe();
            let poll_ms = cfg.replica_poll_ms.max(100);
            bg_tasks.push(tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = wait_shutdown(&mut poll_stop_rx) => break,
                        _ = tokio::time::sleep(Duration::from_millis(poll_ms)) => {}
                    }
                    if poll_stop.load(Ordering::SeqCst) {
                        break;
                    }
                    if let Err(e) = refresh_replica_and_notify(&poll_cat, &poll_tail).await {
                        tracing::warn!(error = %e, "read-only replica manifest refresh failed");
                    }
                }
            }));
        } else {
            if cfg.auto_compact_wal_runs > 0 {
                let bg_io = io.clone();
                let bg_cat = catalog.clone();
                let bg_metrics = metrics.clone();
                let bg_uploads = in_flight_uploads.clone();
                let bg_lock = compact_lock.clone();
                let bg_notify = compact_notify.clone();
                let mut bg_stop_rx = shutdown_tx.subscribe();
                let bg_stop = shutdown.clone();
                let bg_cfg = cfg.clone();
                bg_tasks.push(tokio::spawn(async move {
                    loop {
                        tokio::select! {
                            _ = wait_shutdown(&mut bg_stop_rx) => break,
                            _ = bg_notify.notified() => {}
                            _ = tokio::time::sleep(Duration::from_secs(5)) => {}
                        }
                        if bg_stop.load(Ordering::SeqCst) || bg_cat.is_fenced_out() {
                            break;
                        }
                        loop {
                            if bg_stop.load(Ordering::SeqCst) || bg_cat.is_fenced_out() {
                                break;
                            }
                            match compact_one_batch(
                                &bg_io,
                                &bg_cat,
                                &bg_metrics,
                                &bg_uploads,
                                &bg_lock,
                                &bg_cfg,
                                false,
                            )
                            .await
                            {
                                Ok(Some(_)) => continue,
                                Ok(None) => break,
                                Err(e) => {
                                    tracing::warn!(error = %e, "background compaction batch failed; will retry");
                                    break;
                                }
                            }
                        }
                        if let Err(e) = compact_annotations(
                            &bg_io,
                            &bg_cat,
                            &bg_uploads,
                            &bg_lock,
                            bg_cfg.compact_zstd_level,
                            8,
                        )
                        .await
                        {
                            tracing::warn!(error = %e, "background annotation compaction failed; will retry");
                        }
                    }
                }));
            }

            // Independent periodic retention + safe orphan GC + retired-reclaim loop.
            // Runs every 10 minutes even when `auto_compact_wal_runs == 0`, when `retention_days`
            // is unset (to sweep crash orphans), or under continuous WAL compaction backlog.
            let gc_io = io.clone();
            let gc_cat = catalog.clone();
            let gc_uploads = in_flight_uploads.clone();
            let gc_compact_lock = compact_lock.clone();
            let gc_stop = shutdown.clone();
            let mut gc_stop_rx = shutdown_tx.subscribe();
            let gc_cfg = cfg.clone();
            bg_tasks.push(tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = wait_shutdown(&mut gc_stop_rx) => break,
                        _ = tokio::time::sleep(Duration::from_secs(600)) => {}
                    }
                    if gc_stop.load(Ordering::SeqCst) || gc_cat.is_fenced_out() {
                        break;
                    }
                    if let Err(e) = run_gc_and_retention(
                        &gc_io,
                        &gc_cat,
                        &gc_uploads,
                        &gc_compact_lock,
                        &gc_cfg,
                    )
                    .await
                    {
                        tracing::warn!(error = %e, "background retention/GC sweep failed");
                    }
                }
            }));
        }

        let max_q = cfg.max_concurrent_queries.clamp(1, 1_024);
        Self {
            io,
            catalog,
            metrics,
            in_flight_uploads,
            active_writes,
            writes_drained,
            bg_tasks: Mutex::new(bg_tasks),
            compact_lock,
            compact_notify,
            query_sem: Arc::new(Semaphore::new(max_q)),
            tail_eval_sem: Arc::new(Semaphore::new(4)),
            ann_parquet_cache: Arc::new(Mutex::new(None)),
            tail_tx,
            tail_shutdown_tx,
            shutdown_tx,
            shutdown,
            feed: Arc::default(),
            rule_verdict_lock: Mutex::new(()),
            cfg,
        }
    }

    /// Generation of the pinned `CURRENT` snapshot (no I/O).
    pub fn generation(&self) -> u64 {
        self.catalog.pin().generation
    }

    /// True if another writer has fenced this process out on S3 `CURRENT`.
    pub fn is_fenced_out(&self) -> bool {
        self.catalog.is_fenced_out()
    }

    pub fn is_read_only(&self) -> bool {
        self.cfg.read_only
    }

    pub fn max_concurrent_ingests(&self) -> usize {
        self.cfg.max_concurrent_ingests.max(1)
    }

    pub fn admin_token(&self) -> Option<&str> {
        self.cfg.admin_token.as_deref()
    }

    /// Trigger an immediate manifest refresh on a read-only replica (and broadcast any new WAL runs to tail subscribers).
    pub async fn refresh_replica(&self) -> Result<bool> {
        refresh_replica_and_notify(&self.catalog, &self.tail_tx).await
    }

    /// Wave 6 (Category 8): Subscribe to live newly-committed spans matching a `/v1/search` filter `q`.
    /// Validates `q` upfront so malformed queries fail immediately before opening an SSE stream,
    /// and re-evaluates relative `now` bounds on each arriving batch.
    pub fn subscribe_tail(&self, q: &str) -> Result<TailSubscription> {
        let now_ms = self.catalog.now_ms();
        let _ = parse_query(q, now_ms)?;
        Ok(TailSubscription {
            io: self.io.clone(),
            catalog: self.catalog.clone(),
            heavy_sem: self.tail_eval_sem.clone(),
            query: q.to_string(),
            rx: self.tail_tx.subscribe(),
            tail_shutdown_rx: self.tail_shutdown_tx.subscribe(),
        })
    }

    /// Guard a read query with `query_sem` (`429 Too Many Requests` when saturated) and
    /// `query_timeout_secs` (`504 Gateway Timeout` on runaway scans).
    pub(crate) async fn run_guarded_query<T, F>(&self, fut: F) -> Result<T>
    where
        F: std::future::Future<Output = Result<T>>,
    {
        self.run_guarded_query_cancellable(|_| fut).await
    }

    /// One `--max-concurrent-queries` slot, or `429 Too Many Requests` when all are taken. Held
    /// for as long as the returned permit lives (the SQL path keeps it inside its worker task, so a
    /// query still winding down after its caller timed out keeps counting).
    pub(crate) fn try_query_permit(&self) -> Result<OwnedSemaphorePermit> {
        self.query_sem.clone().try_acquire_owned().map_err(|_| {
            self.metrics.query_rejected_429.fetch_add(1, Ordering::Relaxed);
            let max_q = self.cfg.max_concurrent_queries.clamp(1, 1_024);
            KuraError::RateLimited(format!(
                "concurrent query limit ({max_q}) reached; retry shortly or route analytics to a --read-only replica"
            ))
        })
    }

    /// Like `run_guarded_query`, but supplies an `Arc<AtomicBool>` cancellation flag that is
    /// flipped to `true` immediately if the query times out or the caller disconnects.
    async fn run_guarded_query_cancellable<T, F, Make>(&self, make_fut: Make) -> Result<T>
    where
        Make: FnOnce(Arc<AtomicBool>) -> F,
        F: std::future::Future<Output = Result<T>>,
    {
        struct CancelOnDrop(Arc<AtomicBool>);
        impl Drop for CancelOnDrop {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Relaxed);
            }
        }

        let _permit = self.try_query_permit()?;
        let cancelled = Arc::new(AtomicBool::new(false));
        let _cancel_guard = CancelOnDrop(cancelled.clone());
        let timeout_secs = self.cfg.query_timeout_secs.clamp(1, 3_600);
        match tokio::time::timeout(Duration::from_secs(timeout_secs), make_fut(cancelled)).await {
            Ok(res) => res,
            Err(_) => {
                self.metrics.query_timeouts.fetch_add(1, Ordering::Relaxed);
                Err(KuraError::QueryTimeout(format!(
                    "query exceeded {timeout_secs}s timeout; narrow window_start_ms/window_end_ms or filter"
                )))
            }
        }
    }

    /// Close open SSE `/v1/tail` streams immediately when `SIGTERM` arrives while STILL allowing
    /// already-accepted in-flight HTTP ingests to commit cleanly during Axum's graceful drain.
    pub fn begin_shutdown(&self) {
        let _ = self.tail_shutdown_tx.send(true);
    }

    /// Load every live run's Bloom frame in the background (call once after `Kura::open`), so the
    /// first trace lookup after a restart already prunes (`CURRENT` no longer carries the filters,
    /// issue #17). Runs as a maintenance task: `shutdown()` stops it and waits for it.
    pub async fn spawn_bloom_prefetch(&self) {
        let (io, catalog) = (self.io.clone(), self.catalog.clone());
        let mut stop = self.shutdown_tx.subscribe();
        let task = tokio::spawn(async move {
            tokio::select! {
                _ = wait_shutdown(&mut stop) => {}
                n = crate::bloom_load::prefetch_blooms(&io, &catalog) => tracing::debug!(frames = n, "Bloom frames prefetched"),
            }
        });
        self.bg_tasks.lock().await.push(task);
    }

    /// Graceful shutdown hook: stops admitting new writes, wakes and awaits all background
    /// maintenance workers, drains all in-flight ingest, compaction, and GC tasks, and reclaims
    /// eligible retired S3 objects.
    pub async fn shutdown(&self) {
        self.shutdown.store(true, Ordering::SeqCst);
        let _ = self.tail_shutdown_tx.send(true);
        let _ = self.shutdown_tx.send(true);
        self.compact_notify.notify_waiters();

        // Await all background maintenance workers (compaction, retention/GC, replica poller).
        let handles: Vec<JoinHandle<()>> = {
            let mut guard = self.bg_tasks.lock().await;
            std::mem::take(&mut *guard)
        };
        for h in handles {
            let _ = h.await;
        }

        // Wait for all tracked detached ingest/compaction/GC tasks to finish cleanly.
        while self.active_writes.load(Ordering::SeqCst) > 0 {
            let notified = self.writes_drained.notified();
            if self.active_writes.load(Ordering::SeqCst) == 0 {
                break;
            }
            notified.await;
        }

        let _guard = self.compact_lock.lock().await;
        self.catalog.reclaim_drained_retired().await;
    }

    /// Run retention expiry (`retention_days`, if set) and safe S3 orphan GC immediately.
    pub async fn gc_and_retention(&self) -> Result<GcReport> {
        if self.cfg.read_only {
            return Err(KuraError::ReadOnly(
                "read-only replica cannot run retention or GC".into(),
            ));
        }
        let _write_guard = WriteActivityGuard::enter(
            self.active_writes.clone(),
            self.writes_drained.clone(),
        );
        if self.shutdown.load(Ordering::SeqCst) {
            return Err(KuraError::StorageUnavailable(
                "engine is shutting down".into(),
            ));
        }
        run_gc_and_retention(
            &self.io,
            &self.catalog,
            &self.in_flight_uploads,
            &self.compact_lock,
            &self.cfg,
        )
        .await
    }

    /// Render Prometheus text exposition metrics (`GET /metrics`).
    pub async fn render_metrics(&self) -> String {
        let stats = self.stats().await;
        self.metrics
            .render_prometheus(&stats, self.is_fenced_out(), self.is_read_only())
    }

    /// Durable, atomic ingest of one span batch.
    pub async fn ingest(&self, batch: SpanBatch) -> Result<CommitReceipt> {
        self.ingest_with_permit(batch, None).await
    }

    /// Durable, atomic ingest that keeps an optional concurrency permit alive inside the detached
    /// publication task even if the HTTP client disconnects mid-request.
    pub async fn ingest_with_permit(
        &self,
        batch: SpanBatch,
        permit: Option<OwnedSemaphorePermit>,
    ) -> Result<CommitReceipt> {
        if self.cfg.read_only {
            return Err(KuraError::ReadOnly(
                "read-only replica cannot accept writes".into(),
            ));
        }
        let write_guard = WriteActivityGuard::enter(
            self.active_writes.clone(),
            self.writes_drained.clone(),
        );
        if self.shutdown.load(Ordering::SeqCst) {
            return Err(KuraError::StorageUnavailable(
                "engine is shutting down".into(),
            ));
        }
        if batch.spans.is_empty() {
            let snap = self.catalog.pin();
            return Ok(CommitReceipt {
                run_id: String::new(),
                generation: snap.generation,
                spans_accepted: 0,
                object_bytes: 0,
            });
        }

        let io = self.io.clone();
        let catalog = self.catalog.clone();
        let metrics = self.metrics.clone();
        let in_flight_uploads = self.in_flight_uploads.clone();
        let compact_notify = self.compact_notify.clone();
        let tail_tx = self.tail_tx.clone();
        let auto_wal_runs = self.cfg.auto_compact_wal_runs;
        let auto_wal_rows = self.cfg.auto_compact_wal_rows;
        let wal_level = self.cfg.wal_zstd_level;
        let promoted = self.cfg.promoted_attrs.clone();
        let (spans, feed) = (batch.spans, self.feed.clone());
        let explicit_batch_id = batch.batch_id;

        tokio::spawn(async move {
            let _write_guard = write_guard;
            let _permit = permit;
            // Stream-hash canonical spans on spawn_blocking (zero giant intermediate buffer).
            let (mut spans, digest_hex) = tokio::task::spawn_blocking(move || {
                let digest = batch_digest_hex(&spans)?;
                Ok::<_, KuraError>((spans, digest))
            })
            .await
            .map_err(|e| KuraError::Internal(format!("digest join: {e}")))??;

            // Derive an implicit idempotent batch_id from payload digest when omitted (e.g. OTLP)
            // so client timeout + retry deduplicates cleanly instead of duplicating spans!
            let effective_batch_id = explicit_batch_id
                .unwrap_or_else(|| format!("auto:{digest_hex}"));

            if let Some(existing) = catalog.check_receipt(&effective_batch_id, &digest_hex)? {
                return Ok(existing);
            }
            let mut feed_ticket = feed.stamp(&catalog, &mut spans);
            // Orphan-GC protection for the WAL object lasts until this task ends.
            let mut upload_guard = None;
            let outcome = async {
                let io_for_key = io.clone();
                let built = tokio::task::spawn_blocking(move || {
                    build_run_with(
                        dedup_batch(spans),
                        RunKind::Wal,
                        |id| io_for_key.prefixed_key(&format!("runs/{id}.krun")),
                        wal_level,
                        &promoted,
                    )
                })
                .await
                .map_err(|e| KuraError::Internal(format!("wal build join: {e}")))??;

                // Register key before S3 upload so concurrent orphan GC cannot sweep an in-flight run.
                upload_guard =
                    Some(InFlightUploadGuard::register(in_flight_uploads, built.run_ref.object_key.clone()));

                // 1. Upload immutable WAL object via conditional create (`If-None-Match: *`).
                match io
                    .put_if_absent(&built.run_ref.object_key, built.object_bytes.clone())
                    .await
                {
                    Ok(CasOutcome::Stored { .. } | CasOutcome::PreconditionFailed) => {}
                    Err(e) => {
                        metrics.ingest_errors.fetch_add(1, Ordering::Relaxed);
                        return Err(e);
                    }
                }

                // 2. Atomically publish into CURRENT via If-Match CAS & install new ArcSwap view.
                let res = catalog
                    .publish_wal(built.run_ref.clone(), Some(effective_batch_id), digest_hex, Some(&mut feed_ticket))
                    .await;
                let outcome = match res {
                    Ok(WalPublishResult {
                        receipt,
                        used_uploaded_run,
                    }) => {
                        if used_uploaded_run {
                            metrics.ingest_batches.fetch_add(1, Ordering::Relaxed);
                            metrics
                                .ingest_spans
                                .fetch_add(receipt.spans_accepted as u64, Ordering::Relaxed);
                            admit_built_run_to_cache(&io, &built);
                            if tail_tx.receiver_count() > 0 {
                                let _ = tail_tx.send(TailNotification::NewRun {
                                    run: built.run_ref.clone(),
                                    generation: receipt.generation,
                                });
                            }
                            if auto_wal_runs > 0 {
                                let snap = catalog.pin();
                                let (mut w_cnt, mut w_rows) = (0usize, 0usize);
                                for r in &snap.live_runs {
                                    if r.kind == RunKind::Wal {
                                        w_cnt += 1;
                                        w_rows += r.row_count as usize;
                                    }
                                }
                                if w_cnt >= auto_wal_runs || w_rows >= auto_wal_rows {
                                    compact_notify.notify_one();
                                }
                            }
                        } else {
                            io.delete_best_effort(&built.run_ref.object_key).await;
                        }
                        Ok(receipt)
                    }
                    Err(WalPublishError::ConfirmedNotPublished(e)) => {
                        metrics.ingest_errors.fetch_add(1, Ordering::Relaxed);
                        io.delete_best_effort(&built.run_ref.object_key).await;
                        Err(e)
                    }
                    Err(WalPublishError::Uncertain(e)) => {
                        metrics.ingest_errors.fetch_add(1, Ordering::Relaxed);
                        Err(e)
                    }
                };
                outcome
            }
            .await;
            // Releases the stamp and raises the feed horizon if this batch did not publish.
            catalog.finish_feed(feed_ticket).await;
            catalog.reclaim_drained_retired().await;
            drop(upload_guard);
            outcome
        })
        .await
        .map_err(|e| KuraError::Internal(format!("ingest task join: {e}")))?
    }

    /// Drain all uncompacted WAL runs (and coalesce fragmented small compacted runs) in bounded-RAM
    /// batches of at most `compact_batch_max_rows` spans per step.
    pub async fn compact_all(&self) -> Result<CompactReport> {
        if self.cfg.read_only {
            return Err(KuraError::ReadOnly(
                "read-only replica cannot run compaction".into(),
            ));
        }
        let write_guard = WriteActivityGuard::enter(
            self.active_writes.clone(),
            self.writes_drained.clone(),
        );
        if self.shutdown.load(Ordering::SeqCst) {
            return Err(KuraError::StorageUnavailable(
                "engine is shutting down".into(),
            ));
        }
        let io = self.io.clone();
        let catalog = self.catalog.clone();
        let metrics = self.metrics.clone();
        let in_flight_uploads = self.in_flight_uploads.clone();
        let compact_lock = self.compact_lock.clone();
        let shutdown = self.shutdown.clone();
        let cfg = self.cfg.clone();

        tokio::spawn(async move {
            let _write_guard = write_guard;
            let started = Instant::now();
            let mut total_runs_compacted = 0usize;
            let mut total_rows_compacted = 0usize;

            while !shutdown.load(Ordering::SeqCst) {
                let Some((runs_in, rows_in)) = compact_one_batch(
                    &io,
                    &catalog,
                    &metrics,
                    &in_flight_uploads,
                    &compact_lock,
                    &cfg,
                    true,
                )
                .await?
                else {
                    break;
                };
                total_runs_compacted += runs_in;
                total_rows_compacted += rows_in;
            }
            let _ = compact_annotations(
                &io,
                &catalog,
                &in_flight_uploads,
                &compact_lock,
                cfg.compact_zstd_level,
                2,
            )
            .await?;

            let snap = catalog.pin();
            let total_object_bytes = snap.live_runs.iter().map(|r| r.object_bytes).sum();
            let parquet_bytes = snap.live_runs.iter().map(|r| r.parquet.len).sum();
            let routes_bytes = snap.live_runs.iter().map(|r| r.routes.len).sum();
            let filter_bytes = snap.live_runs.iter().map(|r| r.filter.len).sum();
            let fts_bytes = snap.live_runs.iter().map(|r| r.fts.len).sum();
            let output_runs = snap.live_runs.len();

            Ok(CompactReport {
                generation: snap.generation,
                runs_compacted: total_runs_compacted,
                rows_compacted: total_rows_compacted,
                output_runs,
                total_object_bytes,
                parquet_bytes,
                routes_bytes,
                filter_bytes,
                fts_bytes,
                elapsed_ms: started.elapsed().as_millis() as u64,
            })
        })
        .await
        .map_err(|e| KuraError::Internal(format!("compact task join: {e}")))?
    }

    pub async fn query_trace(&self, trace_id: TraceId) -> Result<Vec<TraceSpan>> {
        let t0 = Instant::now();
        let res = self
            .run_guarded_query(async {
                let snap = self.catalog.pin();
                execute_trace_query(&self.io, &snap, trace_id).await
            })
            .await;
        self.metrics.q_trace_count.fetch_add(1, Ordering::Relaxed);
        self.metrics
            .q_trace_us_sum
            .fetch_add(t0.elapsed().as_micros() as u64, Ordering::Relaxed);
        res
    }

    pub async fn query_thread(&self, thread_id: &ThreadId) -> Result<Vec<TraceSpan>> {
        let t0 = Instant::now();
        let res = self
            .run_guarded_query(async {
                let snap = self.catalog.pin();
                execute_thread_query(&self.io, &snap, thread_id).await
            })
            .await;
        self.metrics.q_thread_count.fetch_add(1, Ordering::Relaxed);
        self.metrics
            .q_thread_us_sum
            .fetch_add(t0.elapsed().as_micros() as u64, Ordering::Relaxed);
        res
    }

    pub async fn query_filter(&self, filter: &MetadataFilter) -> Result<Vec<MetadataRow>> {
        let t0 = Instant::now();
        let res = self
            .run_guarded_query(async {
                let snap = self.catalog.pin();
                execute_filter_query(&self.io, &snap, filter).await
            })
            .await;
        self.metrics.q_filter_count.fetch_add(1, Ordering::Relaxed);
        self.metrics
            .q_filter_us_sum
            .fetch_add(t0.elapsed().as_micros() as u64, Ordering::Relaxed);
        res
    }

    pub async fn query_fts_count_by_agent(&self, needle: &str) -> Result<Vec<AgentCount>> {
        let t0 = Instant::now();
        let res = self
            .run_guarded_query(async {
                let snap = self.catalog.pin();
                execute_fts_count_by_agent(&self.io, &snap, needle).await
            })
            .await;
        self.metrics.q_fts_count.fetch_add(1, Ordering::Relaxed);
        self.metrics
            .q_fts_us_sum
            .fetch_add(t0.elapsed().as_micros() as u64, Ordering::Relaxed);
        res
    }

    pub async fn query_trace_detail(&self, trace_id: TraceId) -> Result<Vec<Span>> {
        let t0 = Instant::now();
        let res = self
            .run_guarded_query(async {
                let snap = self.catalog.pin();
                execute_trace_detail_query(&self.io, &snap, trace_id).await
            })
            .await;
        self.metrics.q_trace_count.fetch_add(1, Ordering::Relaxed);
        self.metrics
            .q_trace_us_sum
            .fetch_add(t0.elapsed().as_micros() as u64, Ordering::Relaxed);
        res
    }

    pub async fn query_thread_detail(&self, thread_id: &ThreadId) -> Result<Vec<Span>> {
        let t0 = Instant::now();
        let res = self
            .run_guarded_query(async {
                let snap = self.catalog.pin();
                execute_thread_detail_query(&self.io, &snap, thread_id).await
            })
            .await;
        self.metrics.q_thread_count.fetch_add(1, Ordering::Relaxed);
        self.metrics
            .q_thread_us_sum
            .fetch_add(t0.elapsed().as_micros() as u64, Ordering::Relaxed);
        res
    }

    pub async fn list_threads(
        &self,
        limit: usize,
        agent_filter: Option<&str>,
        status_filter: Option<&str>,
    ) -> Result<Vec<ThreadSummary>> {
        self.metrics
            .q_threads_list_count
            .fetch_add(1, Ordering::Relaxed);
        self.run_guarded_query(async {
            let snap = self.catalog.pin();
            execute_list_threads(&self.io, &snap, limit, agent_filter, status_filter).await
        })
        .await
    }

    pub async fn search_spans(&self, needle: &str, limit: usize) -> Result<SearchSpansResponse> {
        self.metrics
            .q_search_spans_count
            .fetch_add(1, Ordering::Relaxed);
        self.run_guarded_query(async {
            let snap = self.catalog.pin();
            execute_fts_search_spans(&self.io, &snap, needle, limit).await
        })
        .await
    }

    pub async fn search(&self, req: &SearchRequest) -> Result<SearchResponse> {
        self.search_at(req, crate::paged_search::wall_now_ms()).await
    }

    /// `search` with relative times (`start:>now-1h`) evaluated against `now_ms`.
    pub(crate) async fn search_at(&self, req: &SearchRequest, now_ms: i64) -> Result<SearchResponse> {
        let t0 = Instant::now();
        self.metrics
            .q_search_spans_count
            .fetch_add(1, Ordering::Relaxed);
        let res = self
            .run_guarded_query(async {
                let snap = self.catalog.pin();
                execute_complex_search_with_max_limit(&self.io, &snap, req, 500, now_ms).await
            })
            .await;
        self.metrics.q_fts_count.fetch_add(1, Ordering::Relaxed);
        self.metrics
            .q_fts_us_sum
            .fetch_add(t0.elapsed().as_micros() as u64, Ordering::Relaxed);
        res
    }

    /// Wave 7: Sidecar-only grouped & time-bucketed aggregate analytics (`POST /v1/aggregate`).
    pub async fn aggregate(&self, req: &AggregateRequest) -> Result<AggregateResponse> {
        self.metrics
            .q_aggregate_count
            .fetch_add(1, Ordering::Relaxed);
        self.run_guarded_query_cancellable(|cancelled| async move {
            let snap = self.catalog.pin();
            execute_aggregate_query(&self.io, &snap, req, self.catalog.now_ms(), &cancelled).await
        })
        .await
    }

    /// Wave 5A: Tree-aware, sequence, loop, stuck-agent, open-trace, and score trace queries (`POST /v1/traces/query`).
    pub async fn query_traces(&self, req: &TracePatternQuery) -> Result<TracePatternResponse> {
        self.run_guarded_query(async {
            let snap = self.catalog.pin();
            let annotations = if !snap.annotation_runs.is_empty() {
                load_all_annotations(&self.io, &snap).await?
            } else {
                Vec::new()
            };
            execute_trace_pattern_query(&self.io, &snap, &annotations, req, self.catalog.now_ms())
                .await
        })
        .await
    }

    /// Wave 5A + 7: Multi-turn session, frustration, and thread-annotation queries (`POST /v1/threads/query`).
    pub async fn query_threads(&self, req: &ThreadPatternQuery) -> Result<ThreadPatternResponse> {
        self.run_guarded_query(async {
            let snap = self.catalog.pin();
            let annotations = if !snap.annotation_runs.is_empty() {
                load_all_annotations(&self.io, &snap).await?
            } else {
                Vec::new()
            };
            execute_thread_pattern_query(&self.io, &snap, &annotations, req).await
        })
        .await
    }

    /// Wave 5A: Step-by-step trajectory diff between two traces (`POST /v1/traces/diff`).
    pub async fn diff_traces(&self, req: &TraceDiffRequest) -> Result<TraceDiffResponse> {
        self.run_guarded_query(async {
            let snap = self.catalog.pin();
            execute_trace_diff(&self.io, &snap, req).await
        })
        .await
    }

    /// Wave 5B: Attach late feedback, evaluator scores, or labels (`POST /v1/annotations`).
    /// Writes one immutable Zstd `.kannot` object (registered in `in_flight_uploads`) and publishes
    /// atomically into `CURRENT`. Triggers background annotation compaction when batches accumulate.
    pub async fn add_annotations(&self, inputs: Vec<AnnotationInput>) -> Result<AnnotationReceipt> {
        self.add_annotations_with(inputs, false).await
    }

    /// `POST /v1/annotations?skip_missing=true`: like `add_annotations`, but drops items whose
    /// target has no live span (`annotation_check.rs`), checked and committed under `compact_lock`
    /// so a GDPR `delete_data` cannot land in between. Writes nothing if every item is dropped.
    pub async fn add_annotations_skip_missing(&self, inputs: Vec<AnnotationInput>) -> Result<AnnotationReceipt> {
        crate::annotation_check::reject_padded_thread_ids(&inputs)?;
        self.add_annotations_with(inputs, true).await
    }

    async fn add_annotations_with(&self, inputs: Vec<AnnotationInput>, skip_missing: bool) -> Result<AnnotationReceipt> {
        const MAX_ANNOTATION_BATCH: usize = 1_000;
        const MAX_COMMENT_BYTES: usize = 4_096;
        if self.cfg.read_only {
            return Err(KuraError::ReadOnly(
                "read-only replica cannot write annotations".into(),
            ));
        }
        if inputs.len() > MAX_ANNOTATION_BATCH {
            return Err(KuraError::InvalidInput(format!(
                "annotation batch size {} exceeds {MAX_ANNOTATION_BATCH} limit",
                inputs.len()
            )));
        }
        let _write_guard = WriteActivityGuard::enter(
            self.active_writes.clone(),
            self.writes_drained.clone(),
        );
        if self.shutdown.load(Ordering::SeqCst) {
            return Err(KuraError::StorageUnavailable("engine is shutting down".into()));
        }
        if inputs.is_empty() {
            if self.catalog.is_fenced_out() {
                return Err(KuraError::ManifestConflict("writer fenced out by another owner".into()));
            }
            let snap = self.catalog.pin();
            return Ok(AnnotationReceipt {
                annotation_run_id: String::new(),
                generation: snap.generation,
                annotations_added: 0, annotations_skipped: 0,
            });
        }
        let mut batch_idempotency_key: Option<String> = None;
        for inp in &inputs {
            if let Some(ik) = inp
                .idempotency_key
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                if ik.len() > 128 {
                    return Err(KuraError::InvalidInput(
                        "annotation idempotency_key must be <= 128 bytes".into(),
                    ));
                }
                match &batch_idempotency_key {
                    None => batch_idempotency_key = Some(ik.to_string()),
                    Some(prev) if prev == ik => {}
                    Some(_) => {
                        return Err(KuraError::InvalidInput(
                            "all items in one annotation batch must share the same idempotency_key (or omit it); use one batch-level key or send separate batches".into(),
                        ));
                    }
                }
            }
        }
        let now_ms = self.catalog.now_ms();
        let mut anns = Vec::with_capacity(inputs.len());
        for inp in inputs {
            let tid = match inp.trace_id {
                Some(ref s) if !s.trim().is_empty() => Some(TraceId::parse(s)?.to_ulid_string()),
                _ => None,
            };
            let sid = match inp.span_id {
                Some(ref s) if !s.trim().is_empty() => {
                    if tid.is_none() {
                        return Err(KuraError::InvalidInput(
                            "span_id annotation requires trace_id".into(),
                        ));
                    }
                    Some(crate::model::SpanId::parse(s)?.to_ulid_string())
                }
                _ => None,
            };
            let thread_id = inp
                .thread_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned);
            if let Some(ref th) = thread_id {
                if th.len() > 256 {
                    return Err(KuraError::InvalidInput(
                        "annotation thread_id must be <= 256 bytes".into(),
                    ));
                }
            }
            if tid.is_none() && thread_id.is_none() {
                return Err(KuraError::InvalidInput(
                    "annotation requires at least one of trace_id or thread_id".into(),
                ));
            }
            let key = inp.key.trim().to_string();
            if key.is_empty() || key.len() > 128 {
                return Err(KuraError::InvalidInput(
                    "annotation key must be 1..=128 bytes".into(),
                ));
            }
            if let Some(sc) = inp.score {
                if !sc.is_finite() {
                    return Err(KuraError::InvalidInput("annotation score must be finite".into()));
                }
            }
            let label = inp.label.filter(|s| !s.trim().is_empty());
            if let Some(ref lbl) = label {
                if lbl.len() > 128 {
                    return Err(KuraError::InvalidInput(
                        "annotation label must be <= 128 bytes".into(),
                    ));
                }
            }
            let comment = inp.comment.filter(|s| !s.trim().is_empty());
            if let Some(ref c) = comment {
                if c.len() > MAX_COMMENT_BYTES {
                    return Err(KuraError::InvalidInput(format!(
                        "annotation comment exceeds {MAX_COMMENT_BYTES}-byte limit"
                    )));
                }
            }
            let source = if inp.source.trim().is_empty() {
                "evaluator".into()
            } else {
                inp.source.trim().to_string()
            };
            if source.len() > 128 {
                return Err(KuraError::InvalidInput(
                    "annotation source must be <= 128 bytes".into(),
                ));
            }
            anns.push(Annotation {
                id: Ulid::new().to_string(),
                trace_id: tid,
                span_id: sid,
                thread_id,
                key,
                score: inp.score,
                label,
                comment,
                source,
                created_at_ms: now_ms,
                commit_gen: 0,
                batch_index: anns.len() as u32,
            });
        }
        if skip_missing {
            return self.add_live_annotations(anns, batch_idempotency_key.as_deref(), now_ms).await;
        }
        self.publish_annotation_batch(&anns, batch_idempotency_key.as_deref(), now_ms, None).await
    }

    /// Upload `anns` as one `.kannot` object and publish it. With `strict_gen` (`skip_missing`) it
    /// publishes only onto that generation (`Catalog::publish_annotations_at`). A `ManifestConflict`
    /// from a writer that still owns `CURRENT` means the batch is not in `CURRENT` and no delayed
    /// PUT of it can land (the ETag moved, or the store answered 412), so the upload is deleted;
    /// a fenced writer never deletes (orphan GC on the new owner reclaims it).
    pub(crate) async fn publish_annotation_batch(&self, anns: &[Annotation], key: Option<&str>, now_ms: i64, strict_gen: Option<u64>) -> Result<AnnotationReceipt> {
        let count = anns.len();
        let ann_run_id = Ulid::new().to_string();
        let object_key = self.io.prefixed_key(&format!("annotations/{ann_run_id}.kannot"));
        let bytes = encode_annotations_zstd(anns, self.cfg.wal_zstd_level)?;
        let object_bytes = bytes.len() as u64;

        let _upload_guard =
            InFlightUploadGuard::register(self.in_flight_uploads.clone(), object_key.clone());
        self.io.put_if_absent(&object_key, bytes.clone()).await?;
        let ann_ref = AnnotationRunRef {
            id: ann_run_id.clone(),
            object_key: object_key.clone(),
            object_bytes,
            count: count as u32,
            created_at_ms: now_ms,
            commit_gen: None,
        };
        let (generation, used) = match self.catalog.publish_annotations_at(ann_ref, key, strict_gen).await {
            Ok(published) => published,
            Err(e @ KuraError::ManifestConflict(_)) if !self.catalog.is_fenced_out() => {
                self.io.delete_best_effort(&object_key).await;
                return Err(e);
            }
            Err(e) => return Err(e),
        };
        if used {
            self.io.admit_range(&object_key, 0, bytes);
            if self.catalog.pin().annotation_runs.len() >= 8 {
                self.compact_notify.notify_one();
            }
        } else if !self.catalog.is_fenced_out() {
            // Idempotent replay hit an already-published op_id: clean up our unused upload while still owner.
            self.io.delete_best_effort(&object_key).await;
        }
        Ok(AnnotationReceipt {
            annotation_run_id: if used { ann_run_id } else { String::new() },
            generation,
            annotations_added: if used { count } else { 0 },
            annotations_skipped: 0,
        })
    }

    /// Wave 5B + 7: Query effective live annotations, newest commit first
    /// (`GET /v1/annotations?trace_id=...&thread_id=...&key=...`).
    pub async fn list_annotations(
        &self,
        trace_id: Option<&str>,
        thread_id: Option<&str>,
        key: Option<&str>,
    ) -> Result<Vec<Annotation>> {
        self.run_guarded_query(async {
            let snap = self.catalog.pin();
            let want_tid = match trace_id {
                Some(s) if !s.trim().is_empty() => Some(TraceId::parse(s)?.to_ulid_string()),
                _ => None,
            };
            let want_th = thread_id.map(str::trim).filter(|s| !s.is_empty());
            let all = effective_annotations(&load_all_annotations(&self.io, &snap).await?);
            let mut out: Vec<Annotation> = all
                .into_iter()
                .filter(|a| {
                    if let Some(ref tid) = want_tid {
                        if a.trace_id.as_deref() != Some(tid.as_str()) {
                            return false;
                        }
                    }
                    if let Some(th) = want_th {
                        if a.thread_id.as_deref() != Some(th) {
                            return false;
                        }
                    }
                    if let Some(k) = key {
                        if !k.trim().is_empty() && !a.key.eq_ignore_ascii_case(k) {
                            return false;
                        }
                    }
                    true
                })
                .collect();
            out.reverse(); // newest commit first, independent of writer clocks
            Ok(out)
        })
        .await
    }

    /// Wave 7: Serve a cached Zstd Parquet snapshot + strong ETag of all effective live annotations
    /// for DuckDB's `kura_annotations` view (`GET`/`HEAD /v1/annotations.parquet`).
    /// Cached per exact live `annotation_runs` ID set so DuckDB `HEAD` + `Range` requests read
    /// from one consistent immutable byte buffer without re-encoding or contending on `query_sem`.
    pub async fn cached_annotations_parquet(&self) -> Result<(bytes::Bytes, String)> {
        let snap = self.catalog.pin();
        let rev_key: Vec<String> = snap
            .annotation_runs
            .iter()
            .map(|a| a.id.clone())
            .collect();
        {
            let guard = self.ann_parquet_cache.lock().await;
            if let Some((ref cached_key, ref cached_bytes, ref cached_etag)) = *guard {
                if *cached_key == rev_key {
                    return Ok((cached_bytes.clone(), cached_etag.clone()));
                }
            }
        }
        let raw = load_all_annotations(&self.io, &snap).await?;
        let eff = effective_annotations(&raw);
        let zstd_level = self.cfg.compact_zstd_level;
        let vec = tokio::task::spawn_blocking(move || encode_annotations_parquet(&eff, zstd_level))
            .await
            .map_err(|e| KuraError::Internal(format!("annotations parquet join: {e}")))??;
        let etag = format!("ann-{:08x}-{}", crc32fast::hash(&vec), vec.len());
        let bytes = bytes::Bytes::from(vec);
        let mut guard = self.ann_parquet_cache.lock().await;
        let latest = self.catalog.pin();
        let latest_key: Vec<String> = latest
            .annotation_runs
            .iter()
            .map(|a| a.id.clone())
            .collect();
        if latest_key == rev_key {
            *guard = Some((rev_key, bytes.clone(), etag.clone()));
        }
        Ok((bytes, etag))
    }

    /// Wave 7: Export effective live annotations as a standard Zstd Parquet `Vec<u8>`.
    pub async fn export_annotations_parquet(&self) -> Result<Vec<u8>> {
        let (bytes, _) = self.cached_annotations_parquet().await?;
        Ok(bytes.to_vec())
    }

    /// Wave 5B: Content-aware retention (`POST /v1/admin/retention`):
    /// Drops expired spans while optionally preserving traces with errors or attached annotations.
    pub async fn apply_retention(&self, req: &RetentionRequest) -> Result<RetentionReport> {
        if self.cfg.read_only {
            return Err(KuraError::ReadOnly(
                "read-only replica cannot run retention".into(),
            ));
        }
        let _write_guard = WriteActivityGuard::enter(
            self.active_writes.clone(),
            self.writes_drained.clone(),
        );
        if self.shutdown.load(Ordering::SeqCst) {
            return Err(KuraError::StorageUnavailable(
                "engine is shutting down".into(),
            ));
        }
        run_content_retention(
            &self.io,
            &self.catalog,
            &self.in_flight_uploads,
            &self.compact_lock,
            self.cfg.compact_zstd_level,
            &self.cfg.promoted_attrs,
            req,
        )
        .await
    }

    /// Wave 5B: GDPR / PII targeted deletion (`POST /v1/admin/delete`).
    /// Applies consistent AND semantics across supplied selectors, retries against concurrent
    /// manifest advances, revokes replaced run IDs immediately, invalidates RAM + NVMe caches,
    /// attempts immediate physical purge of unpinned retired objects, and reports pending purges honestly.
    pub async fn delete_data(&self, req: &DeleteRequest) -> Result<DeleteReport> {
        if self.cfg.read_only {
            return Err(KuraError::ReadOnly(
                "read-only replica cannot delete data".into(),
            ));
        }
        let target_tid = match req.trace_id {
            Some(ref s) if !s.trim().is_empty() => Some(TraceId::parse(s)?),
            _ => None,
        };
        let target_thread = req
            .thread_id
            .as_deref()
            .filter(|s| !s.trim().is_empty());
        let target_attr = match (
            req.attr_path.as_deref().map(str::trim).filter(|s| !s.is_empty()),
            req.attr_value.as_deref(),
        ) {
            (Some(p), Some(v)) if !v.is_empty() => Some((p.to_string(), v.to_string())),
            (None, None) => None,
            _ => {
                return Err(KuraError::InvalidInput(
                    "attr_path and attr_value must be provided together".into(),
                ));
            }
        };
        if target_tid.is_none() && target_thread.is_none() && target_attr.is_none() {
            return Err(KuraError::InvalidInput(
                "delete request requires at least one of trace_id, thread_id, or attr_path+attr_value"
                    .into(),
            ));
        }

        let _permit = self
            .query_sem
            .acquire()
            .await
            .map_err(|_| KuraError::StorageUnavailable("engine shutting down".into()))?;
        let _write_guard = WriteActivityGuard::enter(
            self.active_writes.clone(),
            self.writes_drained.clone(),
        );
        if self.shutdown.load(Ordering::SeqCst) {
            return Err(KuraError::StorageUnavailable(
                "engine is shutting down".into(),
            ));
        }
        let _compact_guard = self.compact_lock.lock().await;

        for _round in 0..4 {
            let snap = self.catalog.pin();
            // Frames of the runs whose id bounds admit a trace-only delete's trace; every run otherwise (a thread or attribute delete can touch any trace).
            let blooms = crate::bloom_load::load_blooms(&self.io, snap.live_runs.iter().filter(|r| target_thread.is_some() || target_attr.is_some() || target_tid.is_none_or(|t| r.may_contain_trace(t)))).await;
            let mut replaced_run_ids = Vec::new();
            let mut replaced_run_set: HashSet<String> = HashSet::new();
            let mut upload_keys = Vec::new();
            let mut spans_deleted = 0usize;
            let mut runs_rewritten = 0usize;
            let mut runs_dropped = 0usize;
            let mut touched_trace_ids: HashSet<TraceId> = HashSet::new();
            let mut surviving_in_rewritten: HashSet<TraceId> = HashSet::new();
            let mut touched_threads: HashSet<String> = HashSet::new();
            let mut surviving_threads_in_rewritten: HashSet<String> = HashSet::new();
            let mut deleted_span_ids: HashSet<String> = HashSet::new();

            let mut built_replacements = Vec::new();
            for run in &snap.live_runs {
                // Consistent AND semantics: run must be able to match ALL supplied ID selectors.
                if let Some(tid) = target_tid {
                    if !blooms.may_contain_trace(run, tid) {
                        continue;
                    }
                }
                if let Some(th) = target_thread {
                    if !blooms.may_contain_thread(run, th) {
                        continue;
                    }
                }
                let spans = read_all_run_spans_uncached(&self.io, run).await?;
                let mut kept = Vec::with_capacity(spans.len());
                let mut removed_here = 0usize;
                for s in spans {
                    let mut matches = true;
                    if let Some(tid) = target_tid {
                        if s.trace_id != tid {
                            matches = false;
                        }
                    }
                    if matches {
                        if let Some(th) = target_thread {
                            if s.thread_id.0 != th {
                                matches = false;
                            }
                        }
                    }
                    if matches {
                        if let Some((ref path, ref val)) = target_attr {
                            if !json_attr_matches(&s.attributes_json, path, val) {
                                matches = false;
                            }
                        }
                    }
                    if matches {
                        removed_here += 1;
                        touched_trace_ids.insert(s.trace_id);
                        touched_threads.insert(s.thread_id.0.clone());
                        deleted_span_ids.insert(s.span_id.to_ulid_string());
                    } else {
                        kept.push(s);
                    }
                }
                if removed_here == 0 {
                    continue;
                }
                // Record EVERY kept trace and thread unconditionally so a surviving span in an
                // earlier rewritten run is NEVER missed when a later run touches the same ID.
                for s in &kept {
                    surviving_in_rewritten.insert(s.trace_id);
                    if !s.thread_id.0.is_empty() {
                        surviving_threads_in_rewritten.insert(s.thread_id.0.clone());
                    }
                }
                spans_deleted += removed_here;
                replaced_run_ids.push(run.id.clone());
                replaced_run_set.insert(run.id.clone());
                if kept.is_empty() {
                    runs_dropped += 1;
                } else {
                    runs_rewritten += 1;
                    let io_for_key = self.io.clone();
                    let zstd_level = self.cfg.compact_zstd_level;
                    let promoted = self.cfg.promoted_attrs.clone();
                    // Always write GDPR-rewritten runs as `RunKind::Compacted` so read-only
                    // replicas never mistake a rewrite for a new WAL ingest and replay old spans.
                    // The rewrite keeps the source's `commit_gen`, so its spans keep their
                    // commit-order tie-break rank against every untouched run.
                    let commit_gen = run.commit_gen;
                    let mut built = tokio::task::spawn_blocking(move || {
                        build_run_with(
                            dedup_batch(kept),
                            RunKind::Compacted,
                            |id| io_for_key.prefixed_key(&format!("runs/{id}.krun")),
                            zstd_level,
                            &promoted,
                        )
                    })
                    .await
                    .map_err(|e| KuraError::Internal(format!("delete rebuild join: {e}")))??;
                    built.run_ref.commit_gen = commit_gen;
                    upload_keys.push(built.run_ref.object_key.clone());
                    built_replacements.push(built);
                }
            }

            // Determine which traces were COMPLETELY deleted (zero surviving spans in ANY live run).
            let mut completely_deleted_traces: HashSet<String> = HashSet::new();
            // If deleting directly by trace_id alone (no thread/attr filter), also purge orphan
            // annotations targeting that trace_id even if no span existed.
            if let Some(tid) = target_tid {
                if target_thread.is_none() && target_attr.is_none() {
                    touched_trace_ids.insert(tid);
                }
            }
            for &tid in &touched_trace_ids {
                if surviving_in_rewritten.contains(&tid) {
                    continue;
                }
                let mut survives_elsewhere = false;
                for run in &snap.live_runs {
                    if replaced_run_set.contains(&run.id) || !blooms.may_contain_trace(run, tid) {
                        continue;
                    }
                    let routes = load_routes(&self.io, run).await?;
                    if routes.traces.binary_search_by_key(&tid, |(t, _)| *t).is_ok() {
                        survives_elsewhere = true;
                        break;
                    }
                }
                if !survives_elsewhere {
                    completely_deleted_traces.insert(tid.to_ulid_string());
                }
            }

            // Also determine which threads were COMPLETELY deleted (zero surviving spans in ANY live run).
            let mut completely_deleted_threads: HashSet<String> = HashSet::new();
            if let Some(th) = target_thread {
                if target_tid.is_none() && target_attr.is_none() {
                    touched_threads.insert(th.to_string());
                }
            }
            for th in &touched_threads {
                if surviving_threads_in_rewritten.contains(th) {
                    continue;
                }
                let mut survives_elsewhere = false;
                for run in &snap.live_runs {
                    if replaced_run_set.contains(&run.id) || !blooms.may_contain_thread(run, th) {
                        continue;
                    }
                    let routes = load_routes(&self.io, run).await?;
                    if routes
                        .threads
                        .binary_search_by(|(t, _, _)| t.as_str().cmp(th.as_str()))
                        .is_ok()
                    {
                        survives_elsewhere = true;
                        break;
                    }
                }
                if !survives_elsewhere {
                    completely_deleted_threads.insert(th.clone());
                }
            }

            // Prune annotations:
            // - Trace-level annotations (`span_id == None`) are deleted iff the entire trace was deleted.
            // - Span-level annotations (`span_id == Some(sid)`) are deleted if `sid` was deleted OR its trace was completely deleted.
            // - Thread-level annotations (`thread_id == Some(th)`) are deleted if the entire thread was deleted.
            let mut replaced_ann_ids = Vec::new();
            let mut pending_ann_upload: Vec<(AnnotationRunRef, bytes::Bytes)> = Vec::new();
            let mut annotations_deleted = 0usize;
            if (!completely_deleted_traces.is_empty()
                || !completely_deleted_threads.is_empty()
                || !deleted_span_ids.is_empty())
                && !snap.annotation_runs.is_empty()
            {
                let all_anns = load_all_annotations(&self.io, &snap).await?;
                let kept_anns: Vec<Annotation> = all_anns
                    .into_iter()
                    .filter(|a| {
                        let delete_ann = a
                            .trace_id
                            .as_deref()
                            .is_some_and(|tid| completely_deleted_traces.contains(tid))
                            || a.span_id
                                .as_deref()
                                .is_some_and(|sid| deleted_span_ids.contains(sid))
                            || (a.trace_id.is_none()
                                && a.thread_id
                                    .as_deref()
                                    .is_some_and(|th| completely_deleted_threads.contains(th)));
                        if delete_ann {
                            annotations_deleted += 1;
                            false
                        } else {
                            true
                        }
                    })
                    .collect();
                if annotations_deleted > 0 {
                    replaced_ann_ids = snap.annotation_runs.iter().map(|a| a.id.clone()).collect();
                    if !kept_anns.is_empty() {
                        // v3 rewrite: each kept record keeps its original commit position.
                        pending_ann_upload = stamped_annotation_batches(
                            &self.io,
                            &kept_anns,
                            self.cfg.compact_zstd_level,
                            self.catalog.now_ms(),
                        )?;
                        upload_keys.extend(pending_ann_upload.iter().map(|(r, _)| r.object_key.clone()));
                    }
                }
            }

            if replaced_run_ids.is_empty() && replaced_ann_ids.is_empty() {
                // Fencing CAS (not a bare GET): advances CURRENT's ETag so a delayed in-flight
                // PUT can never land after this ack; `None` = same-owner state moved, rescan.
                let Some(generation) = self.catalog.fence_zero_match_delete(snap.generation).await?
                else {
                    continue;
                };
                return Ok(DeleteReport {
                    generation,
                    spans_deleted: 0,
                    runs_rewritten: 0,
                    runs_dropped: 0,
                    annotations_deleted: 0,
                    purged_immediately: true,
                    pending_physical_purge: 0,
                });
            }

            let _upload_guard =
                InFlightUploadGuard::register_many(self.in_flight_uploads.clone(), upload_keys);
            let mut new_runs = Vec::with_capacity(built_replacements.len());
            for built in &built_replacements {
                self.io
                    .put_if_absent(&built.run_ref.object_key, built.object_bytes.clone())
                    .await?;
                admit_bloom_frame(&self.io, built);
                new_runs.push(built.run_ref.clone());
            }
            let mut new_anns = Vec::new();
            for (ann_ref, ann_bytes) in pending_ann_upload {
                self.io
                    .put_if_absent(&ann_ref.object_key, ann_bytes.clone())
                    .await?;
                self.io.admit_range(&ann_ref.object_key, 0, ann_bytes);
                new_anns.push(ann_ref);
            }

            let snap_gen = snap.generation;
            drop(snap);

            match self
                .catalog
                .replace_runs_and_annotations(
                    &replaced_run_ids,
                    new_runs.clone(),
                    &replaced_ann_ids,
                    new_anns.clone(),
                    Some(snap_gen),
                    true,
                )
                .await
            {
                Ok((generation, retired_keys)) => {
                    // Immediately drop any cached annotations Parquet snapshot so erased data
                    // cannot remain buffered in RAM after GDPR delete commits.
                    *self.ann_parquet_cache.lock().await = None;
                    let (_purged_now, pending_purge) =
                        self.catalog.reclaim_revoked_immediately(&retired_keys).await;
                    return Ok(DeleteReport {
                        generation,
                        spans_deleted,
                        runs_rewritten,
                        runs_dropped,
                        annotations_deleted,
                        purged_immediately: pending_purge == 0,
                        pending_physical_purge: pending_purge,
                    });
                }
                Err(KuraError::ManifestConflict(_)) if !self.catalog.is_fenced_out() => {
                    // Concurrent ingest or annotation landed while scanning: clean up our unused
                    // replacement objects and rescan against the newer manifest!
                    for r in &new_runs {
                        self.io.delete_best_effort(&r.object_key).await;
                    }
                    for a in &new_anns {
                        self.io.delete_best_effort(&a.object_key).await;
                    }
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
        Err(KuraError::ManifestConflict(
            "delete could not commit cleanly after 4 concurrent manifest updates; retry".into(),
        ))
    }

    /// Snapshot live runs for external SQL engines (DuckDB, Polars, Athena) so they read the
    /// exact `CURRENT` manifest set without double-counting during compaction.
    pub fn live_runs_info(&self) -> LiveRunsResponse {
        let snap = self.catalog.pin();
        let storage_mode = if self.cfg.data_dir.is_some() {
            "local".to_string()
        } else {
            "s3".to_string()
        };
        let runs = snap
            .live_runs
            .iter()
            .map(|r| {
                let kind = match r.kind {
                    RunKind::Wal => "wal",
                    RunKind::Compacted => "compacted",
                };
                let (s3_uri, local_path) = if let Some(ref dir) = self.cfg.data_dir {
                    let abs = dir.canonicalize().unwrap_or_else(|_| dir.clone());
                    let p = abs.join(&r.object_key);
                    (None, Some(p.to_string_lossy().into_owned()))
                } else {
                    (
                        Some(format!("s3://{}/{}", self.cfg.s3.bucket, r.object_key)),
                        None,
                    )
                };
                LiveRunInfo {
                    id: r.id.clone(),
                    kind: kind.to_string(),
                    row_count: r.row_count,
                    object_bytes: r.object_bytes,
                    min_start_ms: r.min_start_ms,
                    max_start_ms: r.max_start_ms,
                    object_key: r.object_key.clone(),
                    http_path: format!("/v1/runs/{}.parquet", r.id),
                    s3_uri,
                    local_path,
                }
            })
            .collect();
        LiveRunsResponse {
            generation: snap.generation,
            storage_mode,
            runs,
        }
    }

    /// Generate a ready-to-run DuckDB `CREATE OR REPLACE VIEW` SQL statement over the exact live
    /// `.krun` Parquet-polyglot runs pinned in `CURRENT`.
    /// `source`: `"http"` (default — reads via Kura's cached HTTP Range endpoint), `"s3"`, or `"local"`.
    /// When the snapshot holds superseded copies of repeated spans, the spans view keeps one row
    /// per `(trace_id, span_id)` using the engine's winner order (see `dedup.rs`). Runs under the
    /// query concurrency limit and timeout, because finding superseded copies may read sidecars.
    pub async fn duckdb_view_sql(&self, source: &str, base_url: &str, view_name: &str) -> Result<String> {
        self.run_guarded_query(self.duckdb_view_sql_unguarded(source, base_url, view_name)).await
    }

    async fn duckdb_view_sql_unguarded(&self, source: &str, base_url: &str, view_name: &str) -> Result<String> {
        let mut bytes = view_name.bytes();
        let valid_first = bytes
            .next()
            .is_some_and(|b| b.is_ascii_alphabetic() || b == b'_');
        if !valid_first || !bytes.all(|b| b.is_ascii_alphanumeric() || b == b'_') {
            return Err(KuraError::InvalidInput(format!(
                "invalid SQL view name '{view_name}' (must start with an ASCII letter or '_' and contain only letters, digits, or '_')"
            )));
        }
        let snap = self.catalog.pin();
        if (source == "s3" || source == "local" || source == "file")
            && snap.live_runs.iter().any(|r| !r.is_footer_last())
        {
            return Err(KuraError::InvalidInput(
                "legacy pre-footer-last runs present; run POST /v1/compact before direct DuckDB S3/local reads or use source=http".into(),
            ));
        }
        let trimmed_base = base_url.trim_end_matches('/');
        let prefix = view_name.strip_suffix("_spans").unwrap_or(view_name);
        let traces_view = format!("{prefix}_traces");
        let threads_view = format!("{prefix}_threads");
        let annotations_view = format!("{prefix}_annotations");
        let ann_url = format!("{trimmed_base}/v1/annotations.parquet").replace('\'', "''");
        let annotations_sql = if source == "http" {
            format!(
                "CREATE OR REPLACE VIEW \"{annotations_view}\" AS\n\
                 SELECT * FROM read_parquet('{ann_url}');\n"
            )
        } else {
            format!(
                "-- Optional annotations view (requires a reachable Kura HTTP server; or call with source=http):\n\
                 -- CREATE OR REPLACE VIEW \"{annotations_view}\" AS SELECT * FROM read_parquet('{ann_url}');\n"
            )
        };
        // Per-trace and per-thread "first span" columns take the span with the smallest
        // `(start_time_ms, span_id)`: a total order, so tied start times and traces that span
        // several threads always pick the same row, here and in `sql_views.rs` (`first_value(...
        // ORDER BY start_time_ms, span_id)`).
        let derived_views = format!(
            "\nCREATE OR REPLACE VIEW \"{traces_view}\" AS\n\
             SELECT\n\
               trace_id,\n\
               arg_min(thread_id, (start_time_ms, span_id)) AS thread_id,\n\
               arg_min(agent, (start_time_ms, span_id)) AS root_agent,\n\
               arg_min(status, (start_time_ms, span_id)) AS root_status,\n\
               min(start_time_ms) AS start_time_ms,\n\
               max(end_time_ms) AS end_time_ms,\n\
               max(end_time_ms) - min(start_time_ms) AS duration_ms,\n\
               count(*) AS span_count,\n\
               count(*) FILTER (WHERE lower(status) IN ('error', 'timeout')) AS error_span_count,\n\
               bool_or(lower(status) IN ('error', 'timeout')) AS has_error,\n\
               sum(input_tokens) AS total_input_tokens,\n\
               sum(output_tokens) AS total_output_tokens,\n\
               sum(cost_usd) AS total_cost_usd\n\
             FROM \"{view_name}\"\n\
             GROUP BY trace_id;\n\
             \n\
             CREATE OR REPLACE VIEW \"{threads_view}\" AS\n\
             SELECT\n\
               thread_id,\n\
               arg_min(agent, (start_time_ms, span_id)) AS agent,\n\
               count(DISTINCT trace_id) AS trace_count,\n\
               count(*) AS span_count,\n\
               min(start_time_ms) AS first_start_ms,\n\
               max(end_time_ms) AS last_end_ms,\n\
               max(end_time_ms) - min(start_time_ms) AS duration_ms,\n\
               count(*) FILTER (WHERE lower(status) IN ('error', 'timeout')) AS error_span_count,\n\
               bool_or(lower(status) IN ('error', 'timeout')) AS has_error,\n\
               sum(input_tokens) AS total_input_tokens,\n\
               sum(output_tokens) AS total_output_tokens,\n\
               sum(cost_usd) AS total_cost_usd\n\
             FROM \"{view_name}\"\n\
             WHERE thread_id <> ''\n\
             GROUP BY thread_id;\n\
             \n\
             {annotations_sql}"
        );

        if snap.live_runs.is_empty() {
            return Ok(format!(
                "-- Kura generation {} (0 live runs)\n\
                 CREATE OR REPLACE VIEW \"{view_name}\" AS\n\
                 SELECT\n\
                   CAST(NULL AS VARCHAR) AS trace_id,\n\
                   CAST(NULL AS VARCHAR) AS span_id,\n\
                   CAST(NULL AS VARCHAR) AS parent_span_id,\n\
                   CAST(NULL AS VARCHAR) AS thread_id,\n\
                   CAST(NULL AS INTEGER) AS turn_index,\n\
                   CAST(NULL AS VARCHAR) AS agent,\n\
                   CAST(NULL AS VARCHAR) AS name,\n\
                   CAST(NULL AS VARCHAR) AS span_type,\n\
                   CAST(NULL AS VARCHAR) AS status,\n\
                   CAST(NULL AS VARCHAR) AS model,\n\
                   CAST(NULL AS VARCHAR) AS provider,\n\
                   CAST(NULL AS VARCHAR) AS tool_name,\n\
                   CAST(NULL AS BIGINT) AS start_time_ms,\n\
                   CAST(NULL AS BIGINT) AS end_time_ms,\n\
                   CAST(NULL AS BIGINT) AS arrival_time_ms,\n\
                   CAST(NULL AS INTEGER) AS input_tokens,\n\
                   CAST(NULL AS INTEGER) AS output_tokens,\n\
                   CAST(NULL AS DOUBLE) AS cost_usd,\n\
                   CAST(NULL AS VARCHAR) AS prompt,\n\
                   CAST(NULL AS VARCHAR) AS completion,\n\
                   CAST(NULL AS VARCHAR) AS tool_io_text,\n\
                   CAST(NULL AS VARCHAR) AS attributes_json{}\n\
                 WHERE FALSE;\n{derived_views}",
                snap.generation,
                crate::promoted_view::empty_columns(&self.cfg.promoted_attrs)
            ));
        }

        let mut uris = Vec::with_capacity(snap.live_runs.len());
        for r in crate::dedup::runs_by_commit_order(&snap.live_runs) {
            let uri = match source {
                "s3" => {
                    if self.cfg.data_dir.is_some() {
                        return Err(KuraError::InvalidInput(
                            "source=s3 requires S3 storage mode".into(),
                        ));
                    }
                    format!("s3://{}/{}", self.cfg.s3.bucket, r.object_key)
                }
                "local" | "file" => {
                    let dir = self.cfg.data_dir.as_ref().ok_or_else(|| {
                        KuraError::InvalidInput("source=local requires --data-dir mode".into())
                    })?;
                    let abs = dir.canonicalize().unwrap_or_else(|_| dir.clone());
                    abs.join(&r.object_key).to_string_lossy().into_owned()
                }
                "http" => format!("{trimmed_base}/v1/runs/{}.parquet", r.id),
                other => {
                    return Err(KuraError::InvalidInput(format!(
                        "unsupported DuckDB view source '{other}' (expected http, s3, or local)"
                    )));
                }
            };
            let escaped = uri.replace('\'', "''");
            uris.push(format!("  '{escaped}'"));
        }
        Ok(format!(
            "-- Kura generation {} ({} live Parquet-polyglot runs, source={source})\n\
             CREATE OR REPLACE VIEW \"{view_name}\" AS\n{}\n{derived_views}",
            snap.generation,
            snap.live_runs.len(),
            crate::promoted_view::spans_select(
                &self.io,
                &snap.live_runs,
                &self.cfg.promoted_attrs,
                &uris,
                snap.live_runs.iter().any(|r| !r.deduped) || superseded(&self.io, &snap).await?.total() > 0
            )
            .await?
        ))
    }

    /// Look up total object size for a live (or grace-retained) run for HTTP HEAD/Range requests.
    pub fn run_object_size(&self, run_id: &str) -> Option<u64> {
        self.catalog.lookup_run_for_range(run_id).map(|(_, sz)| sz)
    }

    /// Serve an arbitrary byte range `[start..start+len)` of a live (or grace-retained) `.krun`
    /// object through Kura's RAM + NVMe cache (for DuckDB / Polars HTTP Range reads).
    pub async fn read_run_range(
        &self,
        run_id: &str,
        start: u64,
        len: u64,
    ) -> Result<Option<(bytes::Bytes, u64)>> {
        let Some((_pin, key, total_size)) = self.catalog.pin_run_for_range(run_id) else {
            return Ok(None);
        };
        if start > total_size || start.saturating_add(len) > total_size {
            return Err(KuraError::InvalidInput(format!(
                "range [{start}..{}) exceeds object size {total_size}",
                start.saturating_add(len)
            )));
        }
        let bytes = if len <= self.io.max_cache_entry_bytes() {
            self.io.get_range_cached(&key, start, len).await?
        } else {
            self.io.get_range_uncached(&key, start, len).await?
        };
        Ok(Some((bytes, total_size)))
    }

    /// `total_rows` counts each distinct `(trace_id, span_id)` once (superseded copies excluded).
    pub async fn stats(&self) -> EngineStats {
        let snap = self.catalog.pin();
        let superseded_rows = superseded(&self.io, &snap).await.map_or_else(
            |e| {
                tracing::warn!("stats: superseded-row count unavailable, reporting stored rows: {e}");
                0
            },
            |d| d.total(),
        );
        let wal_runs = snap
            .live_runs
            .iter()
            .filter(|r| r.kind == RunKind::Wal)
            .count();
        let compacted_runs = snap.live_runs.len() - wal_runs;
        let (disk_cache_bytes, disk_cache_entries) = self.io.disk_cache_stats();
        EngineStats {
            generation: snap.generation,
            live_runs: snap.live_runs.len(),
            wal_runs,
            compacted_runs,
            total_rows: snap.live_runs.iter().map(|r| r.row_count as u64).sum::<u64>().saturating_sub(superseded_rows),
            total_object_bytes: snap.live_runs.iter().map(|r| r.object_bytes).sum(),
            parquet_bytes: snap.live_runs.iter().map(|r| r.parquet.len).sum(),
            routes_bytes: snap.live_runs.iter().map(|r| r.routes.len).sum(),
            filter_bytes: snap.live_runs.iter().map(|r| r.filter.len).sum(),
            fts_bytes: snap.live_runs.iter().map(|r| r.fts.len).sum(),
            cache_weighted_bytes: self.io.cache_weighted_bytes(),
            cache_entries: self.io.cache_entry_count(),
            disk_cache_bytes,
            disk_cache_entries,
        }
    }
}

/// Execute one bounded-RAM leveled compaction batch (at most `cfg.compact_batch_max_rows` spans).
/// Never rewrites already-full compacted runs so peak RSS stays O(batch) even at 1M+ spans.
async fn compact_one_batch(
    io: &Arc<RunIo>,
    catalog: &Arc<Catalog>,
    metrics: &Arc<Metrics>,
    in_flight_uploads: &Arc<std::sync::Mutex<HashSet<String>>>,
    compact_lock: &Arc<Mutex<()>>,
    cfg: &Config,
    force_drain: bool,
) -> Result<Option<(usize, usize)>> {
    let _guard = compact_lock.lock().await;
    let snap = catalog.pin();
    let max_batch_rows = cfg.compact_batch_max_rows.max(1);
    let max_per_run = cfg.max_spans_per_compacted_run.max(max_batch_rows);

    let wal_runs: Vec<RunRef> = snap
        .live_runs
        .iter()
        .filter(|r| r.kind == RunKind::Wal)
        .cloned()
        .collect();
    let compacted_runs: Vec<RunRef> = snap
        .live_runs
        .iter()
        .filter(|r| r.kind == RunKind::Compacted)
        .cloned()
        .collect();
    drop(snap);

    let mut input_runs: Vec<RunRef> = Vec::new();
    let mut acc_rows = 0usize;

    if !wal_runs.is_empty() {
        let wal_total_rows: usize = wal_runs.iter().map(|r| r.row_count as usize).sum();
        if !force_drain
            && wal_runs.len() < cfg.auto_compact_wal_runs
            && wal_total_rows < cfg.auto_compact_wal_rows
        {
            return Ok(None);
        }
        for r in wal_runs {
            let rc = r.row_count as usize;
            if !input_runs.is_empty() && acc_rows + rc > max_batch_rows {
                break;
            }
            acc_rows += rc;
            input_runs.push(r);
        }
        // When draining small tail WALs, fold into an under-full compacted run if it fits cleanly.
        if force_drain && acc_rows < max_batch_rows / 2 {
            let mut small: Vec<RunRef> = compacted_runs
                .into_iter()
                .filter(|r| (r.row_count as usize) + acc_rows <= max_batch_rows)
                .collect();
            small.sort_by_key(|r| r.row_count);
            for r in small {
                let rc = r.row_count as usize;
                if acc_rows + rc <= max_batch_rows {
                    acc_rows += rc;
                    input_runs.push(r);
                }
            }
        }
    } else {
        // Coalesce fragmented small compacted runs whose sum fits within one bounded batch.
        // Background compaction merges once >= 4 small runs accumulate so steady OTLP traffic
        // cannot fragment CURRENT into hundreds of tiny runs; manual drain merges >= 2.
        let min_small_runs = if force_drain { 2 } else { 4 };
        let max_small_rows = if force_drain {
            (max_batch_rows * 3) / 4
        } else {
            max_batch_rows / 2
        };
        let mut small: Vec<RunRef> = compacted_runs
            .into_iter()
            .filter(|r| (r.row_count as usize) < max_small_rows)
            .collect();
        small.sort_by_key(|r| r.row_count);
        if small.len() >= min_small_runs
            && (small[0].row_count as usize) + (small[1].row_count as usize) <= max_batch_rows
        {
            for r in small {
                let rc = r.row_count as usize;
                if acc_rows + rc <= max_batch_rows {
                    acc_rows += rc;
                    input_runs.push(r);
                }
            }
        }
    }

    if input_runs.is_empty()
        || (input_runs.len() == 1 && input_runs[0].kind == RunKind::Compacted)
    {
        return Ok(None);
    }

    let input_ids: Vec<String> = input_runs.iter().map(|r| r.id.clone()).collect();
    // Losing copies of repeated spans (winner in any live run) are dropped from the output.
    let dd = superseded(io, &catalog.pin()).await?;
    let mut read_futs = Vec::with_capacity(input_runs.len());
    for run in &input_runs {
        read_futs.push(read_live_run_spans(io, run, &dd));
    }
    // Cap concurrent WAL decoding at 2 to bound peak compaction RSS (~1.6 GB at 1M spans).
    let decoded_batches: Vec<Vec<Span>> = stream::iter(read_futs)
        .buffer_unordered(2)
        .try_collect()
        .await?;
    let mut all_spans: Vec<Span> = Vec::with_capacity(acc_rows);
    for mut spans in decoded_batches {
        all_spans.append(&mut spans);
    }
    // Repeats inside one legacy run are not in `dd`; count rows only after dropping them too.
    let mut all_spans = dedup_batch(all_spans);
    let total_rows = all_spans.len();
    // Outputs rank like their newest input: never ahead of a newer untouched WAL run.
    let commit_gen = input_runs.iter().map(|r| r.commit_gen).max().unwrap_or(0);

    let io_for_key = io.clone();
    let zstd_level = cfg.compact_zstd_level;
    let promoted = cfg.promoted_attrs.clone();
    let built_runs = tokio::task::spawn_blocking(move || {
        all_spans.sort_by(|a, b| a.physical_sort_key().cmp(&b.physical_sort_key()));
        let mut outputs = Vec::new();
        let mut remaining = all_spans;
        while !remaining.is_empty() {
            let mut split_at = max_per_run.min(remaining.len());
            while split_at < remaining.len()
                && remaining[split_at].thread_id == remaining[split_at - 1].thread_id
            {
                split_at += 1;
            }
            let tail = remaining.split_off(split_at);
            let mut built = build_run_with(
                remaining,
                RunKind::Compacted,
                |id| io_for_key.prefixed_key(&format!("runs/{id}.krun")),
                zstd_level,
                &promoted,
            )?;
            built.run_ref.commit_gen = commit_gen;
            outputs.push(built);
            remaining = tail;
        }
        Ok::<_, KuraError>(outputs)
    })
    .await
    .map_err(|e| KuraError::Internal(format!("compact build join: {e}")))??;

    let upload_keys: Vec<String> = built_runs
        .iter()
        .map(|b| b.run_ref.object_key.clone())
        .collect();
    let _upload_guard = InFlightUploadGuard::register_many(in_flight_uploads.clone(), upload_keys);

    let mut uploaded_refs = Vec::with_capacity(built_runs.len());
    for built in &built_runs {
        match io
            .put_if_absent(&built.run_ref.object_key, built.object_bytes.clone())
            .await
        {
            Ok(CasOutcome::Stored { .. } | CasOutcome::PreconditionFailed) => {
                admit_bloom_frame(io, built);
                uploaded_refs.push(built.run_ref.clone());
            }
            Err(e) => {
                for r in &uploaded_refs {
                    io.delete_best_effort(&r.object_key).await;
                }
                return Err(e);
            }
        }
    }

    catalog.publish_compaction(&input_ids, uploaded_refs).await?;
    metrics.compactions.fetch_add(1, Ordering::Relaxed);
    metrics
        .compacted_rows
        .fetch_add(total_rows as u64, Ordering::Relaxed);
    catalog.reclaim_drained_retired().await;
    Ok(Some((input_ids.len(), total_rows)))
}

/// Merge small immutable `.kannot` batches into one deduplicated (latest-wins) `.kannot` object
/// so `CURRENT.annotation_runs` stays O(1) even after 100k evaluator score writes.
async fn compact_annotations(
    io: &Arc<RunIo>,
    catalog: &Arc<Catalog>,
    in_flight_uploads: &Arc<std::sync::Mutex<HashSet<String>>>,
    compact_lock: &Arc<Mutex<()>>,
    zstd_level: i32,
    min_batches: usize,
) -> Result<bool> {
    let _guard = compact_lock.lock().await;
    let snap = catalog.pin();
    if snap.annotation_runs.len() < min_batches.max(2) {
        return Ok(false);
    }
    let replaced_ids: Vec<String> = snap.annotation_runs.iter().map(|a| a.id.clone()).collect();
    let raw = load_all_annotations(io, &snap).await?;
    // v3 objects: every winner keeps its original commit position, so re-merging is a no-op.
    // Survivors too large for one readable object span several; stop once that gains nothing.
    let merged = stamped_annotation_batches(io, &effective_annotations(&raw), zstd_level, catalog.now_ms())?;
    if merged.len() >= replaced_ids.len() {
        return Ok(false);
    }
    let upload_keys = merged.iter().map(|(r, _)| r.object_key.clone()).collect();
    let _upload_guard = InFlightUploadGuard::register_many(in_flight_uploads.clone(), upload_keys);
    drop(snap);
    let mut new_anns = Vec::with_capacity(merged.len());
    for (ann_ref, bytes) in merged {
        io.put_if_absent(&ann_ref.object_key, bytes.clone()).await?;
        io.admit_range(&ann_ref.object_key, 0, bytes);
        new_anns.push(ann_ref);
    }
    catalog
        .replace_runs_and_annotations(&[], Vec::new(), &replaced_ids, new_anns, None, false)
        .await?;
    catalog.reclaim_drained_retired().await;
    Ok(true)
}

async fn run_content_retention(
    io: &Arc<RunIo>,
    catalog: &Arc<Catalog>,
    in_flight_uploads: &Arc<std::sync::Mutex<HashSet<String>>>,
    compact_lock: &Arc<Mutex<()>>,
    zstd_level: i32,
    promoted: &PromotedAttrs,
    req: &RetentionRequest,
) -> Result<RetentionReport> {
    let _compact_guard = compact_lock.lock().await;
    let now_ms = catalog.now_ms();
    let cutoff_ms = now_ms - i64::from(req.retention_days) * 86_400_000;

    if !req.keep_errors && !req.keep_annotated {
        let snap_before = catalog.pin();
        let expired_spans: usize = snap_before
            .live_runs
            .iter()
            .filter(|r| r.retention_timestamp_ms() < cutoff_ms)
            .map(|r| r.row_count as usize)
            .sum();
        let runs_dropped = catalog.expire_runs_older_than(cutoff_ms).await?;
        catalog.reclaim_drained_retired().await;
        let snap_after = catalog.pin();
        return Ok(RetentionReport {
            generation: snap_after.generation,
            runs_dropped,
            runs_rewritten: 0,
            spans_expired: expired_spans,
            spans_kept: 0,
        });
    }

    for _round in 0..4 {
        let snap = catalog.pin();
        let has_expired = snap
            .live_runs
            .iter()
            .any(|r| r.retention_timestamp_ms() < cutoff_ms);
        if !has_expired {
            return Ok(RetentionReport {
                generation: snap.generation,
                runs_dropped: 0,
                runs_rewritten: 0,
                spans_expired: 0,
                spans_kept: 0,
            });
        }

        // Superseded copies of repeated spans are invisible: they never protect a trace (a stale
        // `error` copy whose winner is `ok`), and rewrites drop them.
        let dd = superseded(io, &snap).await?;
        // Compute protected error traces across ALL live runs using ColsSidecar + RoutesSidecar
        // (zero Parquet reads!) so a trace split across runs is never half-expired.
        let mut global_error_traces: HashSet<TraceId> = HashSet::new();
        if req.keep_errors {
            for run in &snap.live_runs {
                let mask = dd.mask(run);
                if let Some(cols) = load_cols(io, run).await? {
                    let routes = load_routes(io, run).await?;
                    let error_status_ids: HashSet<u16> = cols
                        .status_dict
                        .iter()
                        .enumerate()
                        .filter(|(_, s)| {
                            s.eq_ignore_ascii_case("error") || s.eq_ignore_ascii_case("timeout")
                        })
                        .map(|(i, _)| i as u16)
                        .collect();
                    if !error_status_ids.is_empty() {
                        let n_rows = cols.status_ids.len();
                        for &(tid, ref intervals) in &routes.traces {
                            let has_err = intervals.iter().any(|&(lo, hi)| {
                                let start = (lo as usize).min(n_rows);
                                let end = (hi as usize).min(n_rows);
                                (start..end).any(|ord| {
                                    error_status_ids.contains(&cols.status_ids[ord])
                                        && mask.is_none_or(|m| !m.contains(ord as u32))
                                })
                            });
                            if has_err {
                                global_error_traces.insert(tid);
                            }
                        }
                    }
                } else {
                    // Legacy run without ColsSidecar: fall back to reading spans.
                    let spans = read_live_run_spans(io, run, &dd).await?;
                    for s in spans {
                        if s.status.eq_ignore_ascii_case("error")
                            || s.status.eq_ignore_ascii_case("timeout")
                        {
                            global_error_traces.insert(s.trace_id);
                        }
                    }
                }
            }
        }

        let (annotated_traces, annotated_threads): (HashSet<TraceId>, HashSet<String>) =
            if req.keep_annotated {
                let mut tr = HashSet::new();
                let mut th = HashSet::new();
                for a in load_all_annotations(io, &snap).await? {
                    if let Some(ref tid_s) = a.trace_id {
                        if let Ok(tid) = TraceId::parse(tid_s) {
                            tr.insert(tid);
                        }
                    }
                    if let Some(ref thread_id) = a.thread_id {
                        if !thread_id.is_empty() {
                            th.insert(thread_id.clone());
                        }
                    }
                }
                (tr, th)
            } else {
                (HashSet::new(), HashSet::new())
            };

        let mut replaced_ids = Vec::new();
        let mut kept_spans_all = Vec::new();
        let mut kept_commit_gen = 0u64;
        let mut runs_dropped = 0usize;
        let mut runs_rewritten = 0usize;
        let mut spans_expired = 0usize;
        let mut spans_kept = 0usize;

        for run in &snap.live_runs {
            if run.retention_timestamp_ms() >= cutoff_ms {
                continue;
            }
            // Fast zero-Parquet check via `routes`: if 100% of rows in this expired run
            // are protected (or 0% are protected), avoid reading Parquet completely!
            let routes = load_routes(io, run).await?;
            let n_rows = run.row_count as usize;
            let mut keep_ord = vec![false; n_rows];
            for &(tid, ref intervals) in &routes.traces {
                let keep_trace = (req.keep_errors && global_error_traces.contains(&tid))
                    || (req.keep_annotated && annotated_traces.contains(&tid));
                if keep_trace {
                    for &(lo, hi) in intervals {
                        for slot in &mut keep_ord[(lo as usize).min(n_rows)..(hi as usize).min(n_rows)] {
                            *slot = true;
                        }
                    }
                }
            }
            if req.keep_annotated && !annotated_threads.is_empty() {
                for (th, lo, hi) in &routes.threads {
                    if annotated_threads.contains(th) {
                        for slot in &mut keep_ord[(*lo as usize).min(n_rows)..(*hi as usize).min(n_rows)] {
                            *slot = true;
                        }
                    }
                }
            }
            let mask = dd.mask(run);
            let mut superseded_rows = 0usize;
            if let Some(m) = mask {
                for ord in m.iter().filter(|&o| (o as usize) < n_rows) {
                    superseded_rows += 1;
                    keep_ord[ord as usize] = false;
                }
            }
            let protected_rows = keep_ord.iter().filter(|&&b| b).count();
            if protected_rows + superseded_rows == n_rows && protected_rows > 0 {
                // Every visible row in this run is kept: skip rewriting AND skip reading Parquet!
                spans_kept += protected_rows;
                continue;
            }
            if protected_rows == 0 {
                replaced_ids.push(run.id.clone());
                runs_dropped += 1;
                spans_expired += n_rows - superseded_rows;
                continue;
            }

            // Mixed run: read Parquet only to extract the surviving subset (superseded copies dropped).
            let spans = read_live_run_spans(io, run, &dd).await?;
            let mut kept_in_run = Vec::with_capacity(protected_rows);
            for s in spans {
                let keep = (req.keep_errors && global_error_traces.contains(&s.trace_id))
                    || (req.keep_annotated
                        && (annotated_traces.contains(&s.trace_id)
                            || annotated_threads.contains(&s.thread_id.0)));
                if keep {
                    kept_in_run.push(s);
                } else {
                    spans_expired += 1;
                }
            }
            if kept_in_run.len() == run.row_count as usize {
                spans_kept += kept_in_run.len();
                continue;
            }
            replaced_ids.push(run.id.clone());
            if kept_in_run.is_empty() {
                runs_dropped += 1;
            } else {
                runs_rewritten += 1;
                spans_kept += kept_in_run.len();
                kept_commit_gen = kept_commit_gen.max(run.commit_gen);
                kept_spans_all.extend(kept_in_run);
            }
        }

        if replaced_ids.is_empty() {
            return Ok(RetentionReport {
                generation: snap.generation,
                runs_dropped: 0,
                runs_rewritten: 0,
                spans_expired: 0,
                spans_kept,
            });
        }

        let mut new_runs = Vec::new();
        let mut upload_keys = Vec::new();
        let built_opt = if !kept_spans_all.is_empty() {
            let io_for_key = io.clone();
            let promoted = promoted.clone();
            // Two expired runs may hold copies of one protected span (legacy in-run repeats, or
            // copies masked only after this snapshot): keep one so the merged run stays deduped.
            let mut built = tokio::task::spawn_blocking(move || {
                build_run_with(
                    dedup_batch(kept_spans_all),
                    RunKind::Compacted,
                    |id| io_for_key.prefixed_key(&format!("runs/{id}.krun")),
                    zstd_level,
                    &promoted,
                )
            })
            .await
            .map_err(|e| KuraError::Internal(format!("retention build join: {e}")))??;
            built.run_ref.commit_gen = kept_commit_gen;
            upload_keys.push(built.run_ref.object_key.clone());
            Some(built)
        } else {
            None
        };

        let _upload_guard =
            InFlightUploadGuard::register_many(in_flight_uploads.clone(), upload_keys);
        if let Some(ref built) = built_opt {
            io.put_if_absent(&built.run_ref.object_key, built.object_bytes.clone())
                .await?;
            admit_bloom_frame(&io, built);
            new_runs.push(built.run_ref.clone());
        }

        let snap_gen = snap.generation;
        drop(snap);

        match catalog
            .replace_runs_and_annotations(
                &replaced_ids,
                new_runs.clone(),
                &[],
                Vec::new(),
                Some(snap_gen),
                false,
            )
            .await
        {
            Ok((generation, _)) => {
                catalog.reclaim_drained_retired().await;
                return Ok(RetentionReport {
                    generation,
                    runs_dropped,
                    runs_rewritten,
                    spans_expired,
                    spans_kept,
                });
            }
            Err(KuraError::ManifestConflict(_)) if !catalog.is_fenced_out() => {
                // New run or annotation landed mid-retention: clean up upload and rescan!
                for r in &new_runs {
                    io.delete_best_effort(&r.object_key).await;
                }
                continue;
            }
            Err(e) => return Err(e),
        }
    }
    Err(KuraError::ManifestConflict(
        "content retention could not commit after 4 concurrent manifest updates; retry".into(),
    ))
}

async fn run_gc_and_retention(
    io: &Arc<RunIo>,
    catalog: &Arc<Catalog>,
    in_flight_uploads: &Arc<std::sync::Mutex<HashSet<String>>>,
    compact_lock: &Arc<Mutex<()>>,
    cfg: &Config,
) -> Result<GcReport> {
    // 1. Strong-GET CURRENT and verify our fence_nonce before doing any GC work.
    //    If another writer took over, this fences us out immediately and aborts.
    let mut protected_keys = catalog.verify_ownership_for_gc().await?;

    let now_ms = catalog.now_ms();

    let mut runs_expired = 0usize;
    if let Some(days) = cfg.retention_days {
        let rep = run_content_retention(
            io,
            catalog,
            in_flight_uploads,
            compact_lock,
            cfg.compact_zstd_level,
            &cfg.promoted_attrs,
            &RetentionRequest {
                retention_days: days,
                keep_errors: cfg.retention_keep_errors,
                keep_annotated: cfg.retention_keep_annotated,
            },
        )
        .await?;
        runs_expired = rep.runs_dropped + rep.runs_rewritten;
        // Refresh protected keys (including newly retired expired runs still in grace).
        protected_keys = catalog.verify_ownership_for_gc().await?;
    } else {
        catalog.reclaim_drained_retired().await;
    }

    // 2. List ONLY direct children under `runs/` (`.krun`) and `annotations/` (`.kannot`)
    //    (never nested sub-prefixes).
    let grace_cutoff_ms = now_ms.saturating_sub((cfg.orphan_gc_grace_secs as i64) * 1_000);
    let mut keys_with_suffix: Vec<(String, &str)> = io
        .list_direct_keys("runs")
        .await?
        .into_iter()
        .map(|k| (k, ".krun"))
        .collect();
    if let Ok(ann_keys) = io.list_direct_keys("annotations").await {
        keys_with_suffix.extend(ann_keys.into_iter().map(|k| (k, ".kannot")));
    }
    let in_flight_snapshot: HashSet<String> = in_flight_uploads.lock().unwrap().clone();

    let mut candidates = Vec::new();
    for (key, suffix) in keys_with_suffix {
        if protected_keys.contains(&key) || in_flight_snapshot.contains(&key) {
            continue;
        }
        let Some(fname) = key.rsplit('/').next() else {
            continue;
        };
        let Some(stem) = fname.strip_suffix(suffix) else {
            continue;
        };
        let Ok(ulid) = Ulid::from_string(stem) else {
            continue;
        };
        if (ulid.timestamp_ms() as i64) <= grace_cutoff_ms {
            candidates.push(key);
        }
    }

    let mut orphans_deleted = 0usize;
    let mut delete_failures = 0usize;
    if !candidates.is_empty() {
        // 3. Perform a fencing CAS on CURRENT before deleting any candidate:
        //    proves we STILL own the prefix right now AND advances CURRENT's ETag so any
        //    earlier delayed conditional PUT against a prior ETag can never publish a deleted key.
        let post_cas_protected = catalog.confirm_gc_ownership_cas().await?;
        let post_cas_in_flight: HashSet<String> = in_flight_uploads.lock().unwrap().clone();

        for key in candidates {
            if post_cas_protected.contains(&key) || post_cas_in_flight.contains(&key) {
                continue;
            }
            match io.delete_object(&key).await {
                Ok(true) => orphans_deleted += 1,
                Ok(false) => {}
                Err(e) => {
                    tracing::warn!(key = %key, error = %e, "orphan GC delete failed");
                    delete_failures += 1;
                }
            }
        }
    }

    Ok(GcReport {
        runs_expired,
        orphans_deleted,
        delete_failures,
    })
}

/// Check whether a JSON attribute matches `expected` inside `attributes_json`.
/// Checks a literal flat OTLP key (e.g. `{"user.id": "alice"}`) FIRST, then falls back to
/// dot-separated nested traversal (e.g. `{"customer": {"tier": "pro"}}`).
/// Preserves significant whitespace and distinguishes string vs scalar representations cleanly.
fn json_attr_matches(attributes_json: &str, path: &str, expected: &str) -> bool {
    let Ok(val) = serde_json::from_str::<serde_json::Value>(attributes_json) else {
        return false;
    };
    let target = if let serde_json::Value::Object(ref map) = val {
        if let Some(direct) = map.get(path) {
            Some(direct)
        } else {
            resolve_nested_json(&val, path)
        }
    } else {
        resolve_nested_json(&val, path)
    };
    let Some(cur) = target else {
        return false;
    };
    match cur {
        serde_json::Value::String(s) => s == expected,
        serde_json::Value::Number(n) => n.to_string() == expected,
        serde_json::Value::Bool(b) => (if *b { "true" } else { "false" }) == expected,
        _ => false,
    }
}

fn resolve_nested_json<'a>(root: &'a serde_json::Value, path: &str) -> Option<&'a serde_json::Value> {
    let mut cur = root;
    for seg in path.split('.') {
        match cur {
            serde_json::Value::Object(map) => cur = map.get(seg)?,
            serde_json::Value::Array(arr) => {
                let idx = seg.parse::<usize>().ok()?;
                cur = arr.get(idx)?;
            }
            _ => return None,
        }
    }
    Some(cur)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{SearchCountMode, SearchReturnMode, SpanId};
    use std::time::{SystemTime, UNIX_EPOCH};

    fn make_span(tid: u128, sid: u128, thread: &str, turn: i32, agent: &str, status: &str, start_ms: i64, prompt: &str) -> Span {
        Span {
            trace_id: TraceId(tid),
            span_id: SpanId(sid),
            parent_span_id: None,
            thread_id: ThreadId(thread.into()),
            turn_index: turn,
            agent: agent.into(),
            name: "llm.chat".into(),
            span_type: "llm".into(),
            status: status.into(),
            model: Some("claude-sonnet-4-6".into()),
            provider: Some("anthropic".into()),
            tool_name: None,
            start_time_ms: start_ms,
            end_time_ms: start_ms + 100,
            arrival_time_ms: start_ms + 110,
            input_tokens: 100,
            output_tokens: 20,
            cost_usd: 0.001,
            prompt: Some(prompt.into()),
            completion: Some("done".into()),
            tool_io_text: None,
            attributes_json: r#"{"env":"prod"}"#.into(),
            feed_ms: None,
        }
    }

    /// Multi-page row selections must match a full decode: `TextColumnReader` loads and uses the
    /// Parquet offset index (verified via cold GET count), and `read_row_groups_trace_spans`
    /// decodes the same rows without loading the offset index.
    #[tokio::test]
    async fn page_skip_reads_match_full_decode_on_wide_prompts() {
        use crate::run::{
            load_page_skip_metadata, read_row_groups_trace_spans, TextColumnReader,
        };

        let engine = Kura::open_in_memory(Config::default()).await.unwrap();
        // 1,500 rows x ~9.8 KB prompts in one row group (~14.6 MB raw): the writer checks the
        // 8 MiB page limit after each 1,024-row mini-batch, so `prompt` spans two data pages.
        let n: u128 = 1_500;
        let mut spans = Vec::new();
        for i in 0..n {
            let prompt = format!("row-{i} marker{} ", i % 7).repeat(600);
            let status = if i % 13 == 0 { "error" } else { "ok" };
            let thread = format!("thread-{:03}", i / 18);
            spans.push(make_span(1_000 + i / 6, 50_000 + i, &thread, (i % 6) as i32, "agent-wide", status, 10_000 + i as i64 * 7, &prompt));
        }
        engine.ingest(SpanBatch { batch_id: Some("wide".into()), spans }).await.unwrap();
        engine.compact_all().await.unwrap();

        let snap = engine.catalog.pin();
        assert_eq!(snap.live_runs.len(), 1);
        let run = snap.live_runs[0].clone();
        assert_eq!(run.kind, RunKind::Compacted);
        let routes = load_routes(&engine.io, &run).await.unwrap();

        // Reference: full uncached decode of every row, in row order.
        let all = read_all_run_spans_uncached(&engine.io, &run).await.unwrap();
        assert_eq!(all.len(), n as usize);

        let selections: Vec<Vec<u32>> = vec![
            vec![0],
            vec![1_499],
            vec![5, 1_023, 1_024, 1_499],
            (1_000..1_060).collect(),
            (0..1_500).step_by(37).collect(),
            (0..1_500).filter(|o| o % 13 == 0 || o % 50 == 49).collect(),
        ];
        for (idx, ords) in selections.into_iter().enumerate() {
            let mut intervals: Vec<(u32, u32)> = Vec::new();
            for &o in &ords {
                match intervals.last_mut() {
                    Some(last) if last.1 == o => last.1 = o + 1,
                    _ => intervals.push((o, o + 1)),
                }
            }
            let rgs: Vec<_> = routes
                .row_groups
                .iter()
                .filter(|rg| intervals.iter().any(|&(lo, hi)| lo < rg.row_end && hi > rg.row_start))
                .collect();
            let got = read_row_groups_trace_spans(&engine.io, &run, &routes, &rgs, &intervals)
                .await
                .unwrap();
            assert_eq!(got.len(), ords.len(), "row count for selection {ords:?}");
            for (span, &o) in got.iter().zip(&ords) {
                let want = &all[o as usize];
                assert_eq!(span.span_id, want.span_id, "span id at ordinal {o}");
                assert_eq!(span.prompt, want.prompt, "prompt at ordinal {o}");
                assert_eq!(span.completion, want.completion, "completion at ordinal {o}");
            }

            let before_text_gets = engine.io.s3_range_gets();
            let texts = TextColumnReader::new(&engine.io, &run, &routes, true, true, true)
                .filter_map_ordinals(&ords, |o, p, c, t| {
                    Some((o, p.map(str::to_owned), c.map(str::to_owned), t.map(str::to_owned)))
                })
                .await
                .unwrap();
            if idx == 0 {
                // First TextColumnReader call fetches the offset index via get_decoded_cached
                // (1 cached GET; column window uses get_range_uncached), so load_page_skip_metadata
                // hits cache (0 extra GETs).
                assert_eq!(engine.io.s3_range_gets() - before_text_gets, 1, "TextColumnReader should fetch and cache the offset index");
                let before_meta = engine.io.s3_range_gets();
                let meta = load_page_skip_metadata(&engine.io, &run, &routes)
                    .await
                    .unwrap()
                    .expect("new runs must carry Parquet offset indexes");
                assert_eq!(engine.io.s3_range_gets() - before_meta, 0, "offset index should already be cached by TextColumnReader");
                let offsets = meta.metadata().offset_index().expect("offset index loaded");
                let prompt_pages = offsets[0][18].page_locations.len();
                assert!(prompt_pages >= 2, "prompt column should span several pages, got {prompt_pages}");
            }
            assert_eq!(texts.len(), ords.len());
            for (o, p, c, t) in texts {
                let want = &all[o as usize];
                assert_eq!(p, want.prompt, "verify prompt at ordinal {o}");
                assert_eq!(c, want.completion, "verify completion at ordinal {o}");
                assert_eq!(t, want.tool_io_text, "verify tool_io at ordinal {o}");
            }
        }
    }

    #[tokio::test]
    async fn end_to_end_ingest_compact_and_all_four_queries_zero_visibility_gap() {
        let engine = Kura::open_in_memory(Config::default()).await.unwrap();

        // Batch 1: root spans
        let b1 = SpanBatch {
            batch_id: Some("b1".into()),
            spans: vec![
                make_span(10, 100, "thread-a", 0, "code-reviewer", "error", 1_000, "hello errwatchdogx"),
                make_span(11, 101, "thread-a", 1, "code-reviewer", "ok", 2_000, "second turn"),
                make_span(12, 102, "thread-b", 0, "research-agent", "timeout", 3_000, "also errwatchdogx here"),
            ],
        };
        let r1 = engine.ingest(b1.clone()).await.unwrap();
        assert_eq!(r1.spans_accepted, 3);
        // Idempotent retry returns same receipt without duplicating rows
        let r1_dup = engine.ingest(b1).await.unwrap();
        assert_eq!(r1_dup.run_id, r1.run_id);

        // Batch 2: late-arriving span for trace 10 (4 hours later!)
        let b2 = SpanBatch {
            batch_id: Some("b2".into()),
            spans: vec![
                make_span(10, 103, "thread-a", 0, "code-reviewer", "ok", 1_000 + 4 * 3_600_000, "late eval"),
            ],
        };
        engine.ingest(b2).await.unwrap();

        // Query BEFORE compaction (across 2 WAL runs)
        assert_eq!(engine.query_trace(TraceId(10)).await.unwrap().len(), 2);
        assert_eq!(engine.query_thread(&ThreadId("thread-a".into())).await.unwrap().len(), 3);

        // Compact and IMMEDIATELY query (0ms delay — proves zero 1s visibility gap!)
        let rep = engine.compact_all().await.unwrap();
        assert_eq!(rep.rows_compacted, 4);
        assert_eq!(rep.output_runs, 1);

        let trace10 = engine.query_trace(TraceId(10)).await.unwrap();
        assert_eq!(trace10.len(), 2);
        assert_eq!(trace10[0].span_id, SpanId(100));
        assert_eq!(trace10[1].span_id, SpanId(103));

        let thread_a = engine.query_thread(&ThreadId("thread-a".into())).await.unwrap();
        assert_eq!(thread_a.len(), 3);
        assert_eq!(thread_a[2].turn_index, 1);

        let filt = engine
            .query_filter(&MetadataFilter {
                agent: "research-agent".into(),
                status: "timeout".into(),
                window_start_ms: 0,
                window_end_ms: 10_000,
                top_k: 10,
            })
            .await
            .unwrap();
        assert_eq!(filt.len(), 1);
        assert_eq!(filt[0].status, "timeout");

        let fts = engine.query_fts_count_by_agent("errwatchdogx").await.unwrap();
        assert_eq!(fts.len(), 2);
        assert_eq!(fts[0].match_count, 1);
        assert_eq!(fts[1].match_count, 1);

        // Fallback FTS needle with punctuation/space + empty needle
        let fts_phrase = engine.query_fts_count_by_agent("hello errwatchdogx").await.unwrap();
        assert_eq!(fts_phrase.len(), 1);
        assert_eq!(fts_phrase[0].agent, "code-reviewer");
        assert_eq!(fts_phrase[0].match_count, 1);

        let fts_empty = engine.query_fts_count_by_agent("").await.unwrap();
        let total_empty: u64 = fts_empty.iter().map(|c| c.match_count).sum();
        assert_eq!(total_empty, 4);
    }

    #[tokio::test]
    async fn compaction_defers_s3_deletion_while_reader_pins_old_snapshot() {
        let engine = Kura::open_in_memory(Config {
            auto_compact_wal_runs: 0,
            retired_deletion_grace_secs: 0,
            ..Default::default()
        })
        .await
        .unwrap();
        let b1 = SpanBatch {
            batch_id: Some("pin-b1".into()),
            spans: vec![make_span(20, 200, "thread-pin", 0, "agent-a", "ok", 1_000, "pinned payload")],
        };
        engine.ingest(b1).await.unwrap();

        // Simulate an in-flight reader pinning the pre-compaction manifest.
        let pinned_snap = engine.catalog.pin();
        let old_key = pinned_snap.live_runs[0].object_key.clone();

        engine.compact_all().await.unwrap();

        // While pinned_snap is alive, the retired WAL object MUST still exist on storage!
        assert!(
            engine.io.get_with_etag(&old_key).await.unwrap().is_some(),
            "retired WAL deleted while reader still held pinned manifest"
        );
        // And the pinned reader can still execute its query against the superseded snapshot.
        let rows = execute_trace_query(&engine.io, &pinned_snap, TraceId(20))
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);

        // Once the reader finishes and drops its pin, reclaim removes the retired object.
        drop(pinned_snap);
        engine.catalog.reclaim_drained_retired().await;
        assert!(
            engine.io.get_with_etag(&old_key).await.unwrap().is_none(),
            "retired WAL was not reclaimed after pinned reader finished"
        );
    }

    #[tokio::test]
    async fn canonical_batch_digest_rejects_mutated_metadata_for_same_batch_id() {
        let engine = Kura::open_in_memory(Config::default()).await.unwrap();
        let s_ok = make_span(30, 300, "thread-d", 0, "agent-a", "ok", 1_000, "same prompt");
        let mut s_err = s_ok.clone();
        s_err.status = "error".into();

        engine
            .ingest(SpanBatch {
                batch_id: Some("dup-check".into()),
                spans: vec![s_ok],
            })
            .await
            .unwrap();
        let err = engine
            .ingest(SpanBatch {
                batch_id: Some("dup-check".into()),
                spans: vec![s_err],
            })
            .await
            .unwrap_err();
        assert!(matches!(err, KuraError::InvalidInput(_)));
    }

    #[test]
    fn otlp_decoders_reject_invalid_ids_and_preserve_nested_attributes() {
        use crate::wire::{decode_otlp_json, decode_otlp_protobuf};
        use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
        use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span as ProtoSpan};
        use prost::Message;

        // Invalid hex traceId in OTLP/JSON -> InvalidInput
        let bad_json = br#"{"resourceSpans":[{"scopeSpans":[{"spans":[{"traceId":"zzzz","spanId":"0102030405060708","name":"x"}]}]}]}"#;
        assert!(matches!(decode_otlp_json(bad_json), Err(KuraError::InvalidInput(_))));

        // All-zero trace_id in OTLP/protobuf -> InvalidInput
        let bad_proto = ExportTraceServiceRequest {
            resource_spans: vec![ResourceSpans {
                scope_spans: vec![ScopeSpans {
                    spans: vec![ProtoSpan {
                        trace_id: vec![0u8; 16],
                        span_id: vec![1u8; 8],
                        name: "bad".into(),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };
        assert!(matches!(
            decode_otlp_protobuf(&bad_proto.encode_to_vec()),
            Err(KuraError::InvalidInput(_))
        ));

        // Nested arrayValue & kvlistValue preserved in OTLP/JSON
        let nested_json = br#"{
            "resourceSpans": [{
                "scopeSpans": [{
                    "spans": [{
                        "traceId": "0102030405060708090a0b0c0d0e0f10",
                        "spanId": "0102030405060708",
                        "name": "nested",
                        "startTimeUnixNano": "1700000000000000000",
                        "endTimeUnixNano": "1700000001000000000",
                        "attributes": [
                            {"key": "tags", "value": {"arrayValue": {"values": [{"stringValue": "a"}, {"intValue": "2"}]}}},
                            {"key": "meta", "value": {"kvlistValue": {"values": [{"key": "k", "value": {"boolValue": true}}]}}}
                        ]
                    }]
                }]
            }]
        }"#;
        let parsed = decode_otlp_json(nested_json).unwrap();
        let attrs: serde_json::Value =
            serde_json::from_str(&parsed.spans[0].attributes_json).unwrap();
        assert_eq!(attrs["tags"], serde_json::json!(["a", 2]));
        assert_eq!(attrs["meta"], serde_json::json!({"k": true}));
    }

    #[tokio::test]
    async fn nvme_disk_cache_serves_restarted_engine_with_zero_s3_gets() {
        let cache_dir = tempfile::tempdir().unwrap();
        let cfg = Config {
            disk_cache_dir: Some(cache_dir.path().to_path_buf()),
            disk_cache_max_bytes: 64 * 1024 * 1024,
            auto_compact_wal_runs: 0,
            ..Default::default()
        };
        let engine1 = Kura::open_in_memory(cfg.clone()).await.unwrap();
        let shared_store = engine1.io.shared_store();
        engine1
            .ingest(SpanBatch {
                batch_id: Some("nvme-b1".into()),
                spans: vec![
                    make_span(50, 500, "thread-nvme", 0, "agent-nvme", "error", 5_000, "nvme needle alpha"),
                ],
            })
            .await
            .unwrap();
        engine1.compact_all().await.unwrap();

        // Populate NVMe cache by running all 4 queries once on engine1.
        assert_eq!(engine1.query_trace(TraceId(50)).await.unwrap().len(), 1);
        assert_eq!(engine1.query_thread(&ThreadId("thread-nvme".into())).await.unwrap().len(), 1);
        assert_eq!(
            engine1
                .query_filter(&MetadataFilter {
                    agent: "agent-nvme".into(),
                    status: "error".into(),
                    window_start_ms: 0,
                    window_end_ms: 10_000,
                    top_k: 5,
                })
                .await
                .unwrap()
                .len(),
            1
        );
        assert_eq!(engine1.query_fts_count_by_agent("needle").await.unwrap().len(), 1);
        assert!(engine1.stats().await.disk_cache_entries > 0);
        drop(engine1);

        // Reopen a brand-new engine (empty RAM cache!) against the same S3 store + NVMe directory.
        let metrics2 = Arc::new(Metrics::default());
        let io2 = Arc::new(
            RunIo::with_shared_store(
                shared_store,
                &cfg.s3.prefix,
                cfg.cache_max_bytes,
                cfg.disk_cache_dir.clone(),
                cfg.disk_cache_max_bytes,
                metrics2.clone(),
            )
            .unwrap(),
        );
        let cat2 = Arc::new(Catalog::open(io2.clone(), Duration::ZERO).await.unwrap());
        let engine2 = Kura::from_parts(io2, cat2, metrics2, cfg);

        assert_eq!(engine2.query_trace(TraceId(50)).await.unwrap().len(), 1);
        assert_eq!(engine2.query_thread(&ThreadId("thread-nvme".into())).await.unwrap().len(), 1);
        assert_eq!(engine2.query_fts_count_by_agent("needle").await.unwrap().len(), 1);
        assert_eq!(
            engine2.io.s3_range_gets(),
            0,
            "restarted engine with warm NVMe cache should issue 0 S3 range GETs"
        );
    }

    #[tokio::test]
    async fn background_leveled_compaction_respects_batch_cap_and_bloom_prunes_runs() {
        let cfg = Config {
            compact_batch_max_rows: 10,
            max_spans_per_compacted_run: 10,
            auto_compact_wal_runs: 3,
            auto_compact_wal_rows: 9,
            ..Default::default()
        };
        let engine = Kura::open_in_memory(cfg).await.unwrap();

        // Ingest 9 WAL batches of 3 spans (27 spans total -> should produce 3 compacted runs <= 10 rows).
        for b in 0u128..9 {
            let mut spans = Vec::new();
            for j in 0u128..3 {
                let id = b * 10 + j + 1;
                // Deliberately interleave thread IDs across batches so min/max ranges overlap!
                let th = if b == 0 && j == 0 {
                    "thread-000000".to_string()
                } else if b == 0 && j == 1 {
                    "thread-999999".to_string()
                } else {
                    format!("thread-{:06}", b * 10 + j + 1)
                };
                spans.push(make_span(
                    100 + id,
                    1000 + id,
                    &th,
                    0,
                    "agent-bg",
                    "ok",
                    1_000 + id as i64,
                    &format!("bg payload {id}"),
                ));
            }
            engine
                .ingest(SpanBatch {
                    batch_id: Some(format!("bg-{b}")),
                    spans,
                })
                .await
                .unwrap();
        }

        // Wait briefly for background compactor to automatically compact WALs without calling compact_all!
        let mut saw_compacted = false;
        for _ in 0..40 {
            if engine.stats().await.compacted_runs > 0 {
                saw_compacted = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(saw_compacted, "background compactor never ran automatically");

        // Drain any tail WALs via compact_all; verify bounded run sizes (~3 compacted runs).
        engine.compact_all().await.unwrap();
        let st = engine.stats().await;
        assert_eq!(st.wal_runs, 0);
        assert!(st.compacted_runs >= 3, "expected multiple bounded runs, got {}", st.compacted_runs);
        assert_eq!(st.total_rows, 27);

        // Query a thread in a later run whose thread_id lies strictly inside run 0's min..max
        // ("thread-000000".."thread-999999"): Bloom filter should prune non-matching runs!
        let before_gets = engine.io.s3_range_gets();
        let rows = engine.query_thread(&ThreadId("thread-000051".into())).await.unwrap();
        assert_eq!(rows.len(), 1);
        let gets_used = engine.io.s3_range_gets() - before_gets;
        // 1 GET for routes + 1 GET for row group in the 1 matching run = 2 GETs (not 4+!)
        assert_eq!(gets_used, 2, "bloom filter should prune overlapping non-matching runs");
        let before_detail = engine.io.s3_range_gets();
        assert_eq!(engine.query_thread_detail(&ThreadId("thread-000051".into())).await.unwrap().len(), 1);
        assert_eq!(engine.io.s3_range_gets() - before_detail, 0, "full-span detail read must not fetch offset index");
    }

    #[tokio::test]
    async fn list_threads_search_spans_hex_ids_gzip_and_genai_events() {
        use crate::wire::{decode_otlp_protobuf, decompress_http_body};
        use flate2::write::GzEncoder;
        use flate2::Compression;
        use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
        use opentelemetry_proto::tonic::common::v1::{any_value::Value as ProtoVal, AnyValue, KeyValue};
        use opentelemetry_proto::tonic::trace::v1::{
            span::Event as ProtoEvent, ResourceSpans, ScopeSpans, Span as ProtoSpan,
        };
        use prost::Message;
        use std::io::Write;

        // 1. Hex TraceId & SpanId parsing alongside ULID
        let hex_tid = "0102030405060708090a0b0c0d0e0f10";
        let parsed_tid = TraceId::parse(hex_tid).unwrap();
        assert_eq!(parsed_tid.0, 0x0102030405060708090a0b0c0d0e0f10u128);
        assert_eq!(SpanId::parse("0102030405060708").unwrap().0, 0x0102030405060708u128);

        // 2. Gzip-compressed OTLP/protobuf with GenAI span events & tool call args/result
        let req = ExportTraceServiceRequest {
            resource_spans: vec![ResourceSpans {
                scope_spans: vec![ScopeSpans {
                    spans: vec![ProtoSpan {
                        trace_id: vec![1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16],
                        span_id: vec![1, 2, 3, 4, 5, 6, 7, 8],
                        name: "llm.generate".into(),
                        start_time_unix_nano: 1_700_000_000_000_000_000,
                        end_time_unix_nano: 1_700_000_000_250_000_000,
                        attributes: vec![
                            KeyValue {
                                key: "gen_ai.conversation.id".into(),
                                value: Some(AnyValue { value: Some(ProtoVal::StringValue("thread-otel-1".into())) }),
                            },
                            KeyValue {
                                key: "gen_ai.agent.name".into(),
                                value: Some(AnyValue { value: Some(ProtoVal::StringValue("planner-agent".into())) }),
                            },
                            KeyValue {
                                key: "gen_ai.request.model".into(),
                                value: Some(AnyValue { value: Some(ProtoVal::StringValue("claude-sonnet-4-6".into())) }),
                            },
                            KeyValue {
                                key: "gen_ai.tool.call.arguments".into(),
                                value: Some(AnyValue { value: Some(ProtoVal::StringValue(r#"{"sql":"SELECT 1"}"#.into())) }),
                            },
                            KeyValue {
                                key: "gen_ai.tool.call.result".into(),
                                value: Some(AnyValue { value: Some(ProtoVal::StringValue("rows=1 errdbtimeoutx".into())) }),
                            },
                        ],
                        events: vec![
                            ProtoEvent {
                                name: "gen_ai.user.message".into(),
                                attributes: vec![KeyValue {
                                    key: "content".into(),
                                    value: Some(AnyValue { value: Some(ProtoVal::StringValue("Explain why timeout happened".into())) }),
                                }],
                                ..Default::default()
                            },
                            ProtoEvent {
                                name: "gen_ai.choice".into(),
                                attributes: vec![KeyValue {
                                    key: "content".into(),
                                    value: Some(AnyValue { value: Some(ProtoVal::StringValue("Checked DB pool and found lock wait.".into())) }),
                                }],
                                ..Default::default()
                            },
                        ],
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };
        let mut gz = GzEncoder::new(Vec::new(), Compression::default());
        gz.write_all(&req.encode_to_vec()).unwrap();
        let gz_bytes = gz.finish().unwrap();

        let raw = decompress_http_body(&gz_bytes, Some("gzip"), 1024 * 1024).unwrap();
        let batch = decode_otlp_protobuf(&raw).unwrap();
        assert_eq!(batch.spans.len(), 1);
        assert_eq!(batch.spans[0].prompt.as_deref(), Some("Explain why timeout happened"));
        assert_eq!(batch.spans[0].completion.as_deref(), Some("Checked DB pool and found lock wait."));
        assert!(batch.spans[0].tool_io_text.as_deref().unwrap().contains("errdbtimeoutx"));

        // 3. Ingest, list_threads, query_thread_detail, and search_spans
        let engine = Kura::open_in_memory(Config { auto_compact_wal_runs: 0, ..Default::default() }).await.unwrap();
        engine.ingest(batch).await.unwrap();

        let threads = engine.list_threads(20, Some("planner-agent"), None).await.unwrap();
        assert_eq!(threads.len(), 1);
        assert_eq!(threads[0].thread_id, "thread-otel-1");
        assert_eq!(threads[0].span_count, 1);

        let detail = engine.query_thread_detail(&ThreadId("thread-otel-1".into())).await.unwrap();
        assert_eq!(detail.len(), 1);
        assert_eq!(detail[0].model.as_deref(), Some("claude-sonnet-4-6"));

        let search = engine.search_spans("errdbtimeoutx", 10).await.unwrap();
        assert_eq!(search.total_matches, 1);
        assert_eq!(search.hits.len(), 1);
        assert_eq!(search.hits[0].matched_field, "tool_io_text");
        assert!(search.hits[0].snippet.contains("errdbtimeoutx"));

        // Fallback phrase search with spaces
        let phrase = engine.search_spans("lock wait", 10).await.unwrap();
        assert_eq!(phrase.total_matches, 1);
        assert_eq!(phrase.hits[0].matched_field, "completion");
    }

    #[tokio::test]
    async fn read_only_replica_refreshes_without_fencing_writer_and_rejects_writes() {
        let writer_cfg = Config {
            auto_compact_wal_runs: 0,
            ..Default::default()
        };
        let writer = Kura::open_in_memory(writer_cfg.clone()).await.unwrap();
        let shared = writer.io.shared_store();

        writer
            .ingest(SpanBatch {
                batch_id: Some("w1".into()),
                spans: vec![make_span(70, 700, "th-ro", 0, "agent-ro", "ok", 1_000, "first write")],
            })
            .await
            .unwrap();

        // Open a read-only replica on the same S3 store: MUST NOT fence the writer!
        let ro_cfg = Config {
            read_only: true,
            replica_poll_ms: 5_000,
            ..writer_cfg
        };
        let ro_metrics = Arc::new(Metrics::default());
        let ro_io = Arc::new(
            RunIo::with_shared_store(
                shared,
                &ro_cfg.s3.prefix,
                ro_cfg.cache_max_bytes,
                None,
                0,
                ro_metrics.clone(),
            )
            .unwrap(),
        );
        let ro_cat = Arc::new(
            Catalog::open_read_only(
                ro_io.clone(),
                Duration::from_secs(ro_cfg.retired_deletion_grace_secs),
            )
            .await
            .unwrap(),
        );
        let replica = Kura::from_parts(ro_io, ro_cat, ro_metrics, ro_cfg);

        assert_eq!(replica.query_trace(TraceId(70)).await.unwrap().len(), 1);
        assert!(matches!(
            replica
                .ingest(SpanBatch {
                    batch_id: None,
                    spans: vec![make_span(71, 701, "th-ro", 1, "agent-ro", "ok", 2_000, "blocked")],
                })
                .await,
            Err(KuraError::ReadOnly(_))
        ));

        // Writer can still write freely (proves replica did NOT modify or fence CURRENT!).
        writer
            .ingest(SpanBatch {
                batch_id: Some("w2".into()),
                spans: vec![make_span(72, 702, "th-ro", 1, "agent-ro", "ok", 2_000, "second write")],
            })
            .await
            .unwrap();
        assert!(!writer.is_fenced_out());

        // Replica refreshes via ETag check and sees batch 2 immediately.
        assert!(replica.refresh_replica().await.unwrap());
        assert_eq!(replica.query_thread(&ThreadId("th-ro".into())).await.unwrap().len(), 2);
        // Second refresh with no changes is a no-op (HEAD ETag matched).
        assert!(!replica.refresh_replica().await.unwrap());
    }

    #[tokio::test]
    async fn retention_ttl_safe_orphan_gc_and_prometheus_metrics() {
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;
        let ten_days_ago = now_ms - 10 * 86_400_000;

        let cfg = Config {
            auto_compact_wal_runs: 0,
            retention_days: Some(7),
            orphan_gc_grace_secs: 3_600,
            ..Default::default()
        };
        let engine = Kura::open_in_memory(cfg).await.unwrap();

        // Ingest 1 expired run (10 days old) and 1 fresh run (now).
        engine
            .ingest(SpanBatch {
                batch_id: Some("old".into()),
                spans: vec![make_span(80, 800, "th-old", 0, "agent-ttl", "ok", ten_days_ago, "expired")],
            })
            .await
            .unwrap();
        engine
            .ingest(SpanBatch {
                batch_id: Some("fresh".into()),
                spans: vec![make_span(81, 801, "th-fresh", 0, "agent-ttl", "ok", now_ms, "active")],
            })
            .await
            .unwrap();

        // Plant 1 old orphan (2 hours old -> MUST be deleted) and 1 fresh orphan (now -> MUST be preserved!).
        let old_ulid = Ulid::from_parts((now_ms - 7_200_000) as u64, 42);
        let fresh_ulid = Ulid::from_parts(now_ms as u64, 43);
        let old_orphan = engine.io.prefixed_key(&format!("runs/{old_ulid}.krun"));
        let fresh_orphan = engine.io.prefixed_key(&format!("runs/{fresh_ulid}.krun"));
        engine
            .io
            .put_if_absent(&old_orphan, bytes::Bytes::from_static(b"orphan-old"))
            .await
            .unwrap();
        engine
            .io
            .put_if_absent(&fresh_orphan, bytes::Bytes::from_static(b"orphan-fresh"))
            .await
            .unwrap();

        let rep = engine.gc_and_retention().await.unwrap();
        assert_eq!(rep.runs_expired, 1);
        assert_eq!(rep.orphans_deleted, 1);

        // Old run expired, fresh run intact, old orphan deleted, fresh orphan preserved within grace!
        assert_eq!(engine.query_trace(TraceId(80)).await.unwrap().len(), 0);
        assert_eq!(engine.query_trace(TraceId(81)).await.unwrap().len(), 1);
        assert!(engine.io.get_with_etag(&old_orphan).await.unwrap().is_none());
        assert!(engine.io.get_with_etag(&fresh_orphan).await.unwrap().is_some());

        // Prometheus exposition contains live counters & gauges.
        let prom = engine.render_metrics().await;
        assert!(prom.contains("kura_ingest_batches_total 2"));
        assert!(prom.contains("kura_queries_total{query=\"trace\"} 2"));
        assert!(prom.contains("kura_live_runs 1"));
    }

    #[tokio::test]
    async fn stale_writer_orphan_gc_cannot_delete_new_writer_live_runs_or_nested_keys() {
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;
        let base_cfg = Config {
            auto_compact_wal_runs: 0,
            orphan_gc_grace_secs: 0,
            retired_deletion_grace_secs: 0,
            ..Default::default()
        };
        let writer_a = Kura::open_in_memory(base_cfg.clone()).await.unwrap();
        let shared = writer_a.io.shared_store();

        // Plant a nested key under `runs/backup/{ulid}.krun`: non-recursive GC MUST NOT touch it.
        let old_ulid = Ulid::from_parts((now_ms - 7_200_000) as u64, 99);
        let nested_key = writer_a
            .io
            .prefixed_key(&format!("runs/backup/{old_ulid}.krun"));
        writer_a
            .io
            .put_if_absent(&nested_key, bytes::Bytes::from_static(b"nested-keep"))
            .await
            .unwrap();

        // Writer B starts on the same store, fencing Writer A, and commits a live run.
        let b_metrics = Arc::new(Metrics::default());
        let b_io = Arc::new(
            RunIo::with_shared_store(
                shared,
                &base_cfg.s3.prefix,
                base_cfg.cache_max_bytes,
                None,
                0,
                b_metrics.clone(),
            )
            .unwrap(),
        );
        let b_cat = Arc::new(Catalog::open(b_io.clone(), Duration::ZERO).await.unwrap());
        let writer_b = Kura::from_parts(b_io, b_cat, b_metrics, base_cfg);

        writer_b
            .ingest(SpanBatch {
                batch_id: Some("b-live".into()),
                spans: vec![make_span(90, 900, "th-b", 0, "agent-b", "ok", now_ms, "live on B")],
            })
            .await
            .unwrap();
        let b_live_key = writer_b.catalog.pin().live_runs[0].object_key.clone();

        // Stale Writer A has NOT ingested anything so it hasn't noticed takeover yet.
        // Its orphan GC MUST detect the new fence_nonce, fence itself out, and delete NOTHING.
        let gc_err = writer_a.gc_and_retention().await;
        assert!(matches!(gc_err, Err(KuraError::ManifestConflict(_))));
        assert!(writer_a.is_fenced_out());
        assert!(
            writer_b.io.get_with_etag(&b_live_key).await.unwrap().is_some(),
            "stale writer GC deleted new writer's live run!"
        );
        assert_eq!(writer_b.query_trace(TraceId(90)).await.unwrap().len(), 1);

        // Writer B's own GC MUST also ignore nested sub-prefix keys!
        let b_rep = writer_b.gc_and_retention().await.unwrap();
        assert_eq!(b_rep.orphans_deleted, 0);
        assert!(
            writer_b.io.get_with_etag(&nested_key).await.unwrap().is_some(),
            "orphan GC must not recurse into nested prefixes"
        );
    }

    #[tokio::test]
    async fn multi_generation_reader_pin_and_replica_grace_protect_retired_objects() {
        // 1. Multi-generation pin protection (gen 1 pinned -> gen 2 WAL -> gen 3 compaction retires gen 1 run).
        let engine = Kura::open_in_memory(Config {
            auto_compact_wal_runs: 0,
            retired_deletion_grace_secs: 0,
            ..Default::default()
        })
        .await
        .unwrap();
        engine
            .ingest(SpanBatch {
                batch_id: Some("mg-1".into()),
                spans: vec![make_span(91, 910, "th-mg", 0, "agent-mg", "ok", 1_000, "gen1")],
            })
            .await
            .unwrap();
        let gen1_snap = engine.catalog.pin();
        let gen1_key = gen1_snap.live_runs[0].object_key.clone();

        // Intervening WAL commit creates generation 2 (nobody pins gen 2!).
        engine
            .ingest(SpanBatch {
                batch_id: Some("mg-2".into()),
                spans: vec![make_span(92, 920, "th-mg", 1, "agent-mg", "ok", 2_000, "gen2")],
            })
            .await
            .unwrap();

        // Compaction creates generation 3 and retires both WALs.
        engine.compact_all().await.unwrap();

        // Gen-1 reader is STILL alive -> gen1_key MUST still exist on storage!
        assert!(
            engine.io.get_with_etag(&gen1_key).await.unwrap().is_some(),
            "multi-generation pinned reader lost its run after intervening WAL + compaction!"
        );
        assert_eq!(
            execute_trace_query(&engine.io, &gen1_snap, TraceId(91))
                .await
                .unwrap()
                .len(),
            1
        );
        drop(gen1_snap);
        engine.catalog.reclaim_drained_retired().await;
        assert!(engine.io.get_with_etag(&gen1_key).await.unwrap().is_none());

        // 2. Non-zero replica deletion grace keeps retired runs alive even with zero local pins.
        let grace_engine = Kura::open_in_memory(Config {
            auto_compact_wal_runs: 0,
            retired_deletion_grace_secs: 60,
            ..Default::default()
        })
        .await
        .unwrap();
        grace_engine
            .ingest(SpanBatch {
                batch_id: Some("rg-1".into()),
                spans: vec![make_span(93, 930, "th-rg", 0, "agent-rg", "ok", 1_000, "grace")],
            })
            .await
            .unwrap();
        let wal_key = grace_engine.catalog.pin().live_runs[0].object_key.clone();
        grace_engine.compact_all().await.unwrap();
        grace_engine.catalog.reclaim_drained_retired().await;
        assert!(
            grace_engine.io.get_with_etag(&wal_key).await.unwrap().is_some(),
            "retired run deleted before replica grace window elapsed"
        );
    }

    #[tokio::test]
    async fn legacy_v1_routes_sidecar_decodes_queries_and_compacts_cleanly() {
        use crate::run::{build_run, decode_routes_sidecar};
        use serde::Serialize;

        #[derive(Serialize)]
        struct V1Routes {
            traces: Vec<(TraceId, Vec<(u32, u32)>)>,
            threads: Vec<(String, u32, u32)>,
            row_groups: Vec<crate::run::RowGroupRange>,
            parquet_len: u64,
            parquet_footer_offset: u64,
            parquet_footer_bytes: Vec<u8>,
        }

        // Build a normal run, then rewrite its routes bytes into the legacy v1 format (no thread_summaries).
        let span = make_span(95, 950, "th-legacy", 0, "agent-v1", "ok", 5_000, "legacy run");
        let built = build_run(vec![span], RunKind::Wal, |id| format!("kura/runs/{id}.krun"), 3).unwrap();
        let raw_v2_routes = &built.object_bytes
            [built.run_ref.routes.offset as usize..(built.run_ref.routes.offset + built.run_ref.routes.len) as usize];
        let (v2_decoded, _) = decode_routes_sidecar(raw_v2_routes).unwrap();
        assert!(v2_decoded.has_thread_summaries);

        let v1 = V1Routes {
            traces: v2_decoded.traces.clone(),
            threads: v2_decoded.threads.clone(),
            row_groups: v2_decoded.row_groups.clone(),
            parquet_len: v2_decoded.parquet_len,
            parquet_footer_offset: v2_decoded.parquet_footer_offset,
            parquet_footer_bytes: v2_decoded.parquet_footer_bytes.clone(),
        };
        let v1_zstd = zstd::bulk::compress(&bincode::serialize(&v1).unwrap(), 3).unwrap();
        let (v1_decoded, _) = decode_routes_sidecar(&v1_zstd).unwrap();
        assert!(!v1_decoded.has_thread_summaries);
        assert_eq!(v1_decoded.traces.len(), 1);
        assert_eq!(v1_decoded.row_groups.len(), v2_decoded.row_groups.len());

        // Repack object with legacy [parquet | v1_routes | filter | fts] layout and verify
        // trace read, list_threads, and compaction all work seamlessly!
        let data_end = v2_decoded.parquet_footer_offset as usize;
        let pq_data_slice = &built.object_bytes[0..data_end];
        let filter_slice = &built.object_bytes
            [built.run_ref.filter.offset as usize..(built.run_ref.filter.offset + built.run_ref.filter.len) as usize];
        let fts_slice = &built.object_bytes
            [built.run_ref.fts.offset as usize..(built.run_ref.fts.offset + built.run_ref.fts.len) as usize];
        let mut repacked = Vec::new();
        repacked.extend_from_slice(pq_data_slice);
        repacked.extend_from_slice(&v2_decoded.parquet_footer_bytes);
        let routes_off = repacked.len() as u64;
        repacked.extend_from_slice(&v1_zstd);
        let filter_off = repacked.len() as u64;
        repacked.extend_from_slice(filter_slice);
        let fts_off = repacked.len() as u64;
        repacked.extend_from_slice(fts_slice);

        let mut legacy_ref = built.run_ref.clone();
        legacy_ref.routes = crate::run::Extent {
            offset: routes_off,
            len: v1_zstd.len() as u64,
        };
        legacy_ref.filter = crate::run::Extent {
            offset: filter_off,
            len: filter_slice.len() as u64,
        };
        legacy_ref.fts = crate::run::Extent {
            offset: fts_off,
            len: fts_slice.len() as u64,
        };
        legacy_ref.object_bytes = repacked.len() as u64;

        let engine = Kura::open_in_memory(Config {
            auto_compact_wal_runs: 0,
            retired_deletion_grace_secs: 0,
            ..Default::default()
        })
        .await
        .unwrap();
        engine
            .io
            .put_if_absent(&legacy_ref.object_key, bytes::Bytes::from(repacked))
            .await
            .unwrap();
        engine
            .catalog
            .publish_wal(legacy_ref, None, "legacy-digest".into(), None)
            .await
            .unwrap_or_else(|_| panic!("publish legacy v1 run"));

        assert_eq!(engine.query_trace(TraceId(95)).await.unwrap().len(), 1);
        let threads = engine.list_threads(10, None, None).await.unwrap();
        assert_eq!(threads.len(), 1);
        assert_eq!(threads[0].thread_id, "th-legacy");
        assert_eq!(threads[0].agent, "agent-v1");

        // Compaction reads the legacy v1 run and upgrades it to v2 cleanly.
        engine.compact_all().await.unwrap();
        assert_eq!(engine.query_trace(TraceId(95)).await.unwrap().len(), 1);
        assert_eq!(engine.list_threads(10, None, None).await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn wave2_phrase_fts_recency_list_threads_dedup_otlp_hardening_and_tier_merge() {
        use crate::wire::{decode_otlp_json, decompress_http_body};
        use flate2::write::GzEncoder;
        use flate2::Compression;
        use std::io::Write;

        let engine = Kura::open_in_memory(Config {
            auto_compact_wal_runs: 0,
            retired_deletion_grace_secs: 0,
            ..Default::default()
        })
        .await
        .unwrap();

        // 1. Split one trace across TWO WAL batches: list_threads MUST report trace_count == 1
        //    both before AND after compaction, and deterministic earliest agent ("agent-early").
        engine
            .ingest(SpanBatch {
                batch_id: None, // Also exercises implicit digest batch_id!
                spans: vec![
                    make_span(100, 1001, "aaa-old", 0, "agent-early", "ok", 1_000, "hit rate limit early"),
                    make_span(101, 1002, "th-split", 0, "agent-early", "ok", 2_000, "part one"),
                ],
            })
            .await
            .unwrap();
        // Exact duplicate retry with batch_id: None MUST deduplicate via implicit digest receipt!
        let dup_rec = engine
            .ingest(SpanBatch {
                batch_id: None,
                spans: vec![
                    make_span(100, 1001, "aaa-old", 0, "agent-early", "ok", 1_000, "hit rate limit early"),
                    make_span(101, 1002, "th-split", 0, "agent-early", "ok", 2_000, "part one"),
                ],
            })
            .await
            .unwrap();
        assert_eq!(engine.stats().await.total_rows, 2, "implicit digest batch_id must deduplicate retries");
        assert_eq!(dup_rec.spans_accepted, 2);

        engine
            .ingest(SpanBatch {
                batch_id: None,
                spans: vec![
                    make_span(101, 1003, "th-split", 1, "agent-late", "ok", 5_000, "part two"),
                    make_span(102, 1004, "zzz-new", 0, "agent-late", "ok", 9_000, "hit rate limit newest"),
                ],
            })
            .await
            .unwrap();

        // Verify list_threads trace_count == 1 BEFORE compaction and deterministic earliest agent
        let th_before = engine.list_threads(10, None, None).await.unwrap();
        let split_before = th_before.iter().find(|t| t.thread_id == "th-split").unwrap();
        assert_eq!(split_before.trace_count, 1, "split trace must not be double-counted across WALs");
        assert_eq!(split_before.agent, "agent-early");

        // Verify recency-first search_spans: with limit=1, "zzz-new" (t=9000) beats "aaa-old" (t=1000)!
        let top1_word = engine.search_spans("newest", 1).await.unwrap();
        assert_eq!(top1_word.hits.len(), 1);
        assert_eq!(top1_word.hits[0].thread_id, "zzz-new");

        let top1_both = engine.search_spans("limit", 1).await.unwrap();
        assert_eq!(top1_both.total_matches, 2);
        assert_eq!(top1_both.hits.len(), 1);
        assert_eq!(
            top1_both.hits[0].thread_id, "zzz-new",
            "search_spans must rank newest match first, not alphabetically earliest thread!"
        );

        // Phrase search with space uses FTS fragment intersection + uncached verification
        let phrase_counts = engine.query_fts_count_by_agent("rate limit").await.unwrap();
        assert_eq!(phrase_counts.iter().map(|c| c.match_count).sum::<u64>(), 2);
        let phrase_hits = engine.search_spans("rate limit", 1).await.unwrap();
        assert_eq!(phrase_hits.total_matches, 2);
        assert_eq!(phrase_hits.hits[0].thread_id, "zzz-new");

        // Compaction preserves exact same list_threads counts & agent
        engine.compact_all().await.unwrap();
        let th_after = engine.list_threads(10, None, None).await.unwrap();
        let split_after = th_after.iter().find(|t| t.thread_id == "th-split").unwrap();
        assert_eq!(split_after.trace_count, 1);
        assert_eq!(split_after.agent, "agent-early");

        // 2. Multi-member gzip (MultiGzDecoder) must decompress all concatenated members!
        let mut m1 = GzEncoder::new(Vec::new(), Compression::default());
        m1.write_all(b"hello ").unwrap();
        let mut combined_gz = m1.finish().unwrap();
        let mut m2 = GzEncoder::new(Vec::new(), Compression::default());
        m2.write_all(b"world").unwrap();
        combined_gz.extend_from_slice(&m2.finish().unwrap());
        assert_eq!(
            decompress_http_body(&combined_gz, Some("gzip"), 1024).unwrap(),
            b"hello world"
        );

        // 3. OTLP attribute precedence (user.id must not clobber agent), indexed prompt keys,
        //    no wide payload duplication in attributes_json, exception event preserved, and thread_id cap!
        let otlp_json = br#"{
            "resourceSpans": [{
                "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "svc-fallback"}}]},
                "scopeSpans": [{
                    "spans": [{
                        "traceId": "0102030405060708090a0b0c0d0e0f10",
                        "spanId": "0102030405060708",
                        "name": "llm.call",
                        "startTimeUnixNano": "1700000000000000000",
                        "endTimeUnixNano": "1700000001000000000",
                        "attributes": [
                            {"key": "gen_ai.agent.name", "value": {"stringValue": "real-agent"}},
                            {"key": "user.id", "value": {"stringValue": "end-user-999"}},
                            {"key": "gen_ai.prompt.0.content", "value": {"stringValue": "indexed prompt text"}},
                            {"key": "gen_ai.completion.0.content", "value": {"stringValue": "indexed completion text"}}
                        ],
                        "events": [
                            {"name": "exception", "attributes": [{"key": "exception.message", "value": {"stringValue": "boom timeout"}}]}
                        ]
                    }]
                }]
            }]
        }"#;
        let decoded = decode_otlp_json(otlp_json).unwrap();
        let sp = &decoded.spans[0];
        assert_eq!(sp.agent, "real-agent", "user.id must not overwrite gen_ai.agent.name");
        assert_eq!(sp.prompt.as_deref(), Some("indexed prompt text"));
        assert_eq!(sp.completion.as_deref(), Some("indexed completion text"));
        assert!(sp.tool_io_text.as_deref().unwrap().contains("boom timeout"));
        assert!(!sp.attributes_json.contains("indexed prompt text"), "wide prompt must not be duplicated into attributes_json");
        assert!(sp.attributes_json.contains("end-user-999"));
        assert!(sp.attributes_json.contains("_events"));

        // Oversized thread_id (>256 B) rejected at wire boundary
        let giant_tid = "x".repeat(300);
        let bad_tid = format!(
            r#"{{"spans":[{{"trace_id":"0102030405060708090a0b0c0d0e0f10","span_id":"0102030405060708","thread_id":"{giant_tid}","agent":"a","name":"n","start_time_ms":1,"end_time_ms":2}}]}}"#
        );
        assert!(matches!(
            crate::wire::decode_json_batch(bad_tid.as_bytes()),
            Err(KuraError::InvalidInput(_))
        ));

        // 4. Background compaction (force_drain=false) merges small compacted runs automatically!
        let merge_eng = Kura::open_in_memory(Config {
            auto_compact_wal_runs: 0,
            compact_batch_max_rows: 100,
            max_spans_per_compacted_run: 100,
            retired_deletion_grace_secs: 0,
            ..Default::default()
        })
        .await
        .unwrap();
        // Create 4 small compacted runs (1 span each) via manual single-WAL compactions.
        for i in 0..4u128 {
            merge_eng
                .ingest(SpanBatch {
                    batch_id: Some(format!("sm-{i}")),
                    spans: vec![make_span(200 + i, 2000 + i, &format!("th-sm-{i}"), 0, "a", "ok", 1_000 + i as i64, "p")],
                })
                .await
                .unwrap();
            // Compact just that single WAL into a 1-row compacted run using direct compact_one_batch
            // with force_drain=true only if 1 WAL; wait: compact_all merges small runs too!
            // Instead build 4 compacted runs directly via publish_compaction-like single steps:
            let snap = merge_eng.catalog.pin();
            let wal = snap.live_runs.iter().find(|r| r.kind == RunKind::Wal).unwrap().clone();
            let built = build_run(
                vec![make_span(200 + i, 2000 + i, &format!("th-sm-{i}"), 0, "a", "ok", 1_000 + i as i64, "p")],
                RunKind::Compacted,
                |id| merge_eng.io.prefixed_key(&format!("runs/{id}.krun")),
                3,
            )
            .unwrap();
            merge_eng
                .io
                .put_if_absent(&built.run_ref.object_key, built.object_bytes)
                .await
                .unwrap();
            merge_eng
                .catalog
                .publish_compaction(&[wal.id], vec![built.run_ref])
                .await
                .unwrap();
        }
        assert_eq!(merge_eng.stats().await.compacted_runs, 4);
        // Background compaction (force_drain=false) MUST merge those 4 small compacted runs into 1!
        let merged = compact_one_batch(
            &merge_eng.io,
            &merge_eng.catalog,
            &merge_eng.metrics,
            &merge_eng.in_flight_uploads,
            &merge_eng.compact_lock,
            &merge_eng.cfg,
            false,
        )
        .await
        .unwrap();
        assert!(merged.is_some());
        assert_eq!(merge_eng.stats().await.compacted_runs, 1);

        // Graceful shutdown drains cleanly and rejects subsequent writes
        merge_eng.shutdown().await;
        assert!(matches!(
            merge_eng
                .ingest(SpanBatch {
                    batch_id: None,
                    spans: vec![make_span(999, 9999, "th-post", 0, "a", "ok", 1, "x")],
                })
                .await,
            Err(KuraError::StorageUnavailable(_))
        ));
    }

    #[tokio::test]
    async fn wave4_footer_last_polyglot_parquet_local_data_dir_lock_and_duckdb_view() {
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

        let dir = tempfile::tempdir().unwrap();
        let cfg = Config {
            data_dir: Some(dir.path().to_path_buf()),
            auto_compact_wal_runs: 0,
            retired_deletion_grace_secs: 60,
            ..Default::default()
        };
        let writer = Kura::open(cfg.clone()).await.unwrap();

        // A second writer opening the same --data-dir MUST fail fast on .kura.lock!
        let second_writer = Kura::open(cfg.clone()).await;
        assert!(
            matches!(second_writer, Err(KuraError::ManifestConflict(_))),
            "second writer on same --data-dir must fail fast"
        );

        // Ingest two batches into local disk mode.
        writer
            .ingest(SpanBatch {
                batch_id: Some("loc-1".into()),
                spans: vec![
                    make_span(301, 3001, "th-loc-1", 0, "planner", "ok", 10_000, "local alpha"),
                    make_span(301, 3002, "th-loc-1", 1, "planner", "error", 10_500, "local rate limit"),
                ],
            })
            .await
            .unwrap();

        // A --read-only instance CAN open the same --data-dir concurrently alongside the live writer!
        let ro_cfg = Config {
            read_only: true,
            ..cfg.clone()
        };
        let ro = Kura::open(ro_cfg).await.unwrap();
        assert_eq!(ro.query_trace(TraceId(301)).await.unwrap().len(), 2);

        // Verify the on-disk `.krun` object is a 100% valid standalone Parquet file (footer-last)!
        let info = writer.live_runs_info();
        assert_eq!(info.storage_mode, "local");
        assert_eq!(info.runs.len(), 1);
        let run_id = info.runs[0].id.clone();
        let local_file = info.runs[0].local_path.as_ref().unwrap();
        let raw_krun = bytes::Bytes::from(std::fs::read(local_file).unwrap());
        assert!(raw_krun.starts_with(b"PAR1"));
        assert!(raw_krun.ends_with(b"PAR1"));
        let reader = ParquetRecordBatchReaderBuilder::try_new(raw_krun)
            .expect("footer-last .krun must parse directly as standard Parquet")
            .build()
            .unwrap();
        let parquet_rows: usize = reader.map(|b| b.unwrap().num_rows()).sum();
        assert_eq!(parquet_rows, 2);

        // Verify DuckDB view SQL generation for both http and local sources + Range reads.
        let sql_http = writer
            .duckdb_view_sql("http", "http://127.0.0.1:18095", "kura_spans").await
            .unwrap();
        assert!(sql_http.contains(&format!("http://127.0.0.1:18095/v1/runs/{run_id}.parquet")));
        let sql_local = writer
            .duckdb_view_sql("local", "http://127.0.0.1:18095", "kura_spans").await
            .unwrap();
        assert!(sql_local.contains(local_file));

        let total_sz = writer.run_object_size(&run_id).unwrap();
        let (tail, sz) = writer
            .read_run_range(&run_id, total_sz - 4, 4)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(sz, total_sz);
        assert_eq!(tail.as_ref(), b"PAR1");

        // Compact, then verify retired run is STILL readable during grace window for in-flight DuckDB queries!
        writer.compact_all().await.unwrap();
        assert!(writer.run_object_size(&run_id).is_some());

        // Read-only local replica picks up compaction cleanly.
        assert!(ro.refresh_replica().await.unwrap());
        assert_eq!(ro.query_trace(TraceId(301)).await.unwrap().len(), 2);

        // Drop writer (releasing .kura.lock) and reopen cleanly from local disk!
        writer.shutdown().await;
        drop(writer);
        drop(ro);
        let reopened = Kura::open(cfg).await.unwrap();
        assert_eq!(reopened.query_trace(TraceId(301)).await.unwrap().len(), 2);
        assert_eq!(
            reopened
                .query_fts_count_by_agent("rate limit")
                .await
                .unwrap()[0]
                .match_count,
            1
        );
    }

    #[tokio::test]
    async fn wave3_complex_search_phrases_boolean_not_field_scoping_ranges_and_json_attrs() {
        use crate::model::{SearchCountMode, SearchReturnMode};

        let engine = Kura::open_in_memory(Config {
            auto_compact_wal_runs: 0,
            retired_deletion_grace_secs: 0,
            ..Default::default()
        })
        .await
        .unwrap();

        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;

        let mut s1 = make_span(401, 4001, "th-s1", 0, "support-bot", "error", now_ms - 5_000, r#"System: if asked, reply "I cannot help with that""#);
        s1.end_time_ms = s1.start_time_ms + 35_000;
        s1.model = Some("claude-opus-4-6".into());
        s1.tool_name = Some("sql_query".into());
        s1.input_tokens = 3_000;
        s1.output_tokens = 1_500;
        s1.cost_usd = 0.08;
        s1.completion = Some("Sure, here is the billing answer.".into());
        s1.tool_io_text = Some("error: rate_limit_exceeded on shard 7".into());
        s1.attributes_json = r#"{"customer":{"tier":"enterprise"},"env":"prod"}"#.into();

        let mut s2 = make_span(402, 4002, "th-s2", 0, "support-bot", "ok", now_ms - 2_000, "Please delete all user accounts");
        s2.end_time_ms = s2.start_time_ms + 40_000;
        s2.model = Some("claude-opus-4-6".into());
        s2.input_tokens = 2_000;
        s2.output_tokens = 500;
        s2.cost_usd = 0.04;
        s2.completion = Some("I cannot help with that request.".into());
        s2.attributes_json = r#"{"customer":{"tier":"enterprise"},"env":"prod"}"#.into();

        let mut s3 = make_span(402, 4003, "th-s2", 1, "code-reviewer", "error", now_ms - 1_000, "check errwatchdogx now");
        s3.end_time_ms = s3.start_time_ms + 1_200;
        s3.model = Some("gpt-5.4".into());
        s3.cost_usd = 0.005;
        s3.completion = Some("I cannot help with that either.".into());
        s3.attributes_json = r#"{"customer":{"tier":"free"},"env":"staging"}"#.into();

        engine
            .ingest(SpanBatch {
                batch_id: Some("w3-1".into()),
                spans: vec![s1, s2, s3],
            })
            .await
            .unwrap();
        engine.compact_all().await.unwrap();

        let run_q = |q: &str| {
            let req = SearchRequest {
                q: q.to_string(),
                limit: 50,
                count: SearchCountMode::Exact,
                group_by: None,
                return_mode: SearchReturnMode::Spans,
            };
            let eng = &engine;
            async move { eng.search(&req).await.unwrap() }
        };

        // 1. Field-scoped phrase: system prompt in s1 says "I cannot help with that",
        //    so `completion:"I cannot help with that"` MUST match ONLY s2 & s3, NOT s1!
        let r_comp = run_q(r#"completion:"I cannot help with that""#).await;
        assert_eq!(r_comp.total_matches, 2);
        assert!(r_comp.count_is_exact);

        // 2. Combine scoped phrase + agent + model + duration + JSON attr!
        let r_combo = run_q(
            r#"completion:"I cannot help with that" AND agent:support-bot AND model:claude-opus-4-6 AND duration:>30s AND attr.customer.tier:enterprise AND start:>now-1h"#,
        )
        .await;
        assert_eq!(r_combo.total_matches, 1);
        assert_eq!(r_combo.hits[0].span_id, SpanId(4002).to_ulid_string());

        // 3. Exact compound identifier (`rate_limit_exceeded`) + prefix (`rate_limit*`) + `error:` scope
        let r_id = run_q("tool:rate_limit_exceeded").await;
        assert_eq!(r_id.total_matches, 1);
        assert_eq!(r_id.verified_rows, 0, "exact identifier must resolve via FST with 0 Parquet verification!");
        let r_pref = run_q("rate_limit*").await;
        assert_eq!(r_pref.total_matches, 1);
        let r_err = run_q("error:rate_limit_exceeded").await;
        assert_eq!(r_err.total_matches, 1);

        // 4. Explicit infix wildcard `*watchdog*` + boolean OR
        let r_or = run_q("*watchdog* OR tool:rate_limit_exceeded").await;
        assert_eq!(r_or.total_matches, 2);

        // 5. Sound 3-valued `NOT "phrase"` (must exclude s2 and s3, leaving ONLY s1!)
        let r_not = run_q(r#"NOT completion:"I cannot help with that""#).await;
        assert_eq!(r_not.total_matches, 1);
        assert_eq!(r_not.hits[0].span_id, SpanId(4001).to_ulid_string());

        // 6. Numeric cost & tokens + group_by: "model"
        let r_cost = engine
            .search(&SearchRequest {
                q: "cost:>0.02 tokens:>2000".into(),
                limit: 50,
                count: SearchCountMode::Exact,
                group_by: Some("model".into()),
                return_mode: SearchReturnMode::Spans,
            })
            .await
            .unwrap();
        assert_eq!(r_cost.total_matches, 2);
        assert_eq!(r_cost.groups[0].key, "claude-opus-4-6");
        assert_eq!(r_cost.groups[0].match_count, 2);

        // 7. `return: "traces"` deduplicates s2 & s3 (both share trace 402!) into 1 trace hit
        let r_traces = engine
            .search(&SearchRequest {
                q: r#"completion:"I cannot help with that""#.into(),
                limit: 50,
                count: SearchCountMode::Exact,
                group_by: None,
                return_mode: SearchReturnMode::Traces,
            })
            .await
            .unwrap();
        assert_eq!(r_traces.total_matches, 2);
        assert_eq!(r_traces.hits.len(), 1);
        assert_eq!(r_traces.hits[0].trace_id, TraceId(402).to_ulid_string());
    }

    #[tokio::test]
    async fn review_regressions_search_safety_otlp_dedup_traces_and_replica_grace() {
        use crate::model::{SearchCountMode, SearchRequest, SearchReturnMode};
        use crate::wire::decode_otlp_json;

        let mut cfg = Config::default();
        cfg.auto_compact_wal_runs = 0;
        cfg.retired_deletion_grace_secs = 60;
        let engine = Kura::open_in_memory(cfg.clone()).await.unwrap();

        // C1: Deeply nested / oversized search queries return InvalidInput instead of stack overflow.
        let deep_parens = "(".repeat(200) + "timeout" + &")".repeat(200);
        let deep_res = engine
            .search(&SearchRequest {
                q: deep_parens,
                limit: 10,
                count: SearchCountMode::Exact,
                group_by: None,
                return_mode: SearchReturnMode::Spans,
            })
            .await;
        assert!(matches!(deep_res, Err(KuraError::InvalidInput(_))));

        let huge_q = "a ".repeat(5_000);
        let huge_res = engine
            .search(&SearchRequest {
                q: huge_q,
                limit: 10,
                count: SearchCountMode::Exact,
                group_by: None,
                return_mode: SearchReturnMode::Spans,
            })
            .await;
        assert!(matches!(huge_res, Err(KuraError::InvalidInput(_))));

        // L2: Unknown group_by returns InvalidInput instead of silent empty groups.
        let bad_group = engine
            .search(&SearchRequest {
                q: "status:ok".into(),
                limit: 10,
                count: SearchCountMode::Exact,
                group_by: Some("name".into()),
                return_mode: SearchReturnMode::Spans,
            })
            .await;
        assert!(matches!(bad_group, Err(KuraError::InvalidInput(_))));

        // H1: Byte-identical OTLP JSON retries separated in wall-clock time MUST deduplicate!
        // Also verifies M6 (gen_ai.response.model priority + numeric-sorted indexed prompts).
        let otlp_payload = br#"{
            "resourceSpans": [{
                "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": "checkout-agent"}}]},
                "scopeSpans": [{
                    "spans": [{
                        "traceId": "0102030405060708090a0b0c0d0e0f10",
                        "spanId": "1112131415161718",
                        "name": "llm.chat",
                        "startTimeUnixNano": "1700000000000000000",
                        "endTimeUnixNano": "1700000001000000000",
                        "attributes": [
                            {"key": "gen_ai.request.model", "value": {"stringValue": "claude-sonnet-4-6"}},
                            {"key": "gen_ai.response.model", "value": {"stringValue": "claude-opus-4-6"}},
                            {"key": "gen_ai.prompt.10.content", "value": {"stringValue": "tenth message"}},
                            {"key": "gen_ai.prompt.2.content", "value": {"stringValue": "second message"}}
                        ]
                    }]
                }]
            }]
        }"#;
        let b1 = decode_otlp_json(otlp_payload).unwrap();
        assert_eq!(b1.spans[0].model.as_deref(), Some("claude-opus-4-6"));
        assert_eq!(
            b1.spans[0].prompt.as_deref(),
            Some("second message\ntenth message")
        );
        let r1 = engine.ingest(b1).await.unwrap();
        tokio::time::sleep(Duration::from_millis(15)).await;
        let b2 = decode_otlp_json(otlp_payload).unwrap();
        let r2 = engine.ingest(b2).await.unwrap();
        assert_eq!(r1.run_id, r2.run_id, "OTLP retry must reuse original run_id");
        assert_eq!(engine.stats().await.total_rows, 1, "OTLP retry must not duplicate spans");

        // H2 + H3 + H5 + M2:
        // - 60 old `timeout` spans all in ONE trace (trace 500)
        // - 5 newest `"connection reset"` spans in distinct traces (501..=505)
        // - 1 span with `error.code:rate_limit_exceeded`, `anthropic/claude-opus-4-6`, and `café`
        let mut batch_spans = Vec::new();
        for i in 0..60u128 {
            batch_spans.push(make_span(
                500,
                5_000 + i,
                "th-500",
                i as i32,
                "ops-agent",
                "error",
                10_000 + i as i64,
                "upstream timeout occurred",
            ));
        }
        for i in 0..5u128 {
            batch_spans.push(make_span(
                501 + i,
                6_000 + i,
                &format!("th-{}", 501 + i),
                0,
                "ops-agent",
                "error",
                90_000 + i as i64,
                "socket connection reset by peer",
            ));
        }
        batch_spans.push(make_span(
            510,
            7_000,
            "th-510",
            0,
            "ops-agent",
            "error",
            50_000,
            "error.code:rate_limit_exceeded on anthropic/claude-opus-4-6 at café",
        ));
        engine
            .ingest(SpanBatch {
                batch_id: Some("rev-batch".into()),
                spans: batch_spans,
            })
            .await
            .unwrap();

        // H2: limit=0 with count=None must not panic!
        let r_zero = engine
            .search(&SearchRequest {
                q: "timeout".into(),
                limit: 0,
                count: SearchCountMode::None,
                group_by: None,
                return_mode: SearchReturnMode::Spans,
            })
            .await
            .unwrap();
        assert!(r_zero.hits.is_empty());

        // H3: Bound mode with `timeout OR "connection reset"` MUST verify newer `maybe` spans
        //     even when `surely` already has 60 older `timeout` spans!
        let r_bound = engine
            .search(&SearchRequest {
                q: r#"timeout OR "connection reset""#.into(),
                limit: 10,
                count: SearchCountMode::Bound,
                group_by: None,
                return_mode: SearchReturnMode::Spans,
            })
            .await
            .unwrap();
        assert_eq!(r_bound.hits.len(), 10);
        for (idx, expected_ts) in [90_004i64, 90_003, 90_002, 90_001, 90_000].iter().enumerate() {
            assert_eq!(
                r_bound.hits[idx].start_time_ms, *expected_ts,
                "Bound mode missed newer phrase hit at rank {idx}"
            );
        }

        // H5: Separator-split sub-identifiers (`rate_limit_exceeded`, `claude-opus-4-6`) and
        //     non-ASCII infix wildcard (`*café*`) all match accurately!
        for q in ["rate_limit_exceeded", "claude-opus-4-6", "*café*"] {
            let r = engine
                .search(&SearchRequest {
                    q: q.into(),
                    limit: 10,
                    count: SearchCountMode::Exact,
                    group_by: None,
                    return_mode: SearchReturnMode::Spans,
                })
                .await
                .unwrap();
            assert_eq!(r.total_matches, 1, "expected 1 hit for query `{q}`");
            assert_eq!(r.hits[0].span_id, SpanId(7_000).to_ulid_string());
        }

        // M2: `return_mode: Traces` must not be starved by 60 spans in trace 500!
        // Put trace 500 spans newer than trace 510 by querying `agent:ops-agent` across all 66 spans.
        let r_traces = engine
            .search(&SearchRequest {
                q: "agent:ops-agent".into(),
                limit: 7,
                count: SearchCountMode::Exact,
                group_by: None,
                return_mode: SearchReturnMode::Traces,
            })
            .await
            .unwrap();
        assert_eq!(
            r_traces.hits.len(),
            7,
            "60 spans in one trace must not starve the 7 distinct traces"
        );

        // Sol M2: Read-only replica preserves retired runs during grace window for DuckDB Range!
        let shared = Arc::new(object_store::memory::InMemory::new());
        let mut w_cfg = Config::default();
        w_cfg.auto_compact_wal_runs = 0;
        w_cfg.retired_deletion_grace_secs = 60;
        let w_metrics = Arc::new(Metrics::default());
        let w_io = Arc::new(
            RunIo::with_shared_store(
                shared.clone(),
                &w_cfg.s3.prefix,
                w_cfg.cache_max_bytes,
                None,
                0,
                w_metrics.clone(),
            )
            .unwrap(),
        );
        let w_cat = Arc::new(
            Catalog::open(w_io.clone(), Duration::from_secs(60))
                .await
                .unwrap(),
        );
        let writer = Kura::from_parts(w_io, w_cat, w_metrics, w_cfg);
        let wal_receipt = writer
            .ingest(SpanBatch {
                batch_id: Some("rep-w1".into()),
                spans: vec![make_span(901, 9001, "th-r", 0, "a", "ok", 1_000, "hi")],
            })
            .await
            .unwrap();

        let mut ro_cfg = Config::default();
        ro_cfg.read_only = true;
        ro_cfg.retired_deletion_grace_secs = 60;
        let ro_metrics = Arc::new(Metrics::default());
        let ro_io = Arc::new(
            RunIo::with_shared_store(
                shared,
                &ro_cfg.s3.prefix,
                ro_cfg.cache_max_bytes,
                None,
                0,
                ro_metrics.clone(),
            )
            .unwrap(),
        );
        let ro_cat = Arc::new(
            Catalog::open_read_only(ro_io.clone(), Duration::from_secs(60))
                .await
                .unwrap(),
        );
        let replica = Kura::from_parts(ro_io, ro_cat, ro_metrics, ro_cfg);
        assert!(replica.run_object_size(&wal_receipt.run_id).is_some());

        writer.compact_all().await.unwrap();
        assert!(replica.refresh_replica().await.unwrap());
        assert!(
            replica.run_object_size(&wal_receipt.run_id).is_some(),
            "replica must keep retired run size during grace window for in-flight DuckDB Range reads"
        );

        // H4 + M7: Legacy pre-Cols / pre-footer-last runs reject silent-wrong searches and direct
        // DuckDB S3 views with clear InvalidInput while still exposing valid Parquet length over HTTP.
        let leg_store = Arc::new(object_store::memory::InMemory::new());
        let leg_metrics = Arc::new(Metrics::default());
        let leg_io = Arc::new(
            RunIo::with_shared_store(
                leg_store.clone(),
                "legacy-test",
                64 * 1024 * 1024,
                None,
                0,
                leg_metrics.clone(),
            )
            .unwrap(),
        );
        let built_leg = build_run(
            vec![make_span(950, 9501, "th-leg", 0, "a", "error", 1_000, "boom")],
            RunKind::Wal,
            |id| leg_io.prefixed_key(&format!("runs/{id}.krun")),
            1,
        )
        .unwrap();
        leg_io
            .put_if_absent(&built_leg.run_ref.object_key, built_leg.object_bytes.clone())
            .await
            .unwrap();
        let mut fake_legacy_ref = built_leg.run_ref.clone();
        fake_legacy_ref.cols = None;
        fake_legacy_ref.routes.offset = fake_legacy_ref.parquet.len;
        let expected_parquet_len = fake_legacy_ref.parquet.len;
        let legacy_manifest = crate::catalog::Manifest {
            version: 1,
            generation: 1,
            fence_nonce: "old".into(),
            live_runs: vec![fake_legacy_ref.clone()],
            recent_receipts: std::collections::VecDeque::new(),
            retired_runs: Vec::new(),
            annotation_runs: Vec::new(),
            recent_ops: std::collections::VecDeque::new(),
            revoked_run_ids: Vec::new(),
            feed_safe_ms: None,
        };
        leg_io
            .put_if_absent(
                &leg_io.prefixed_key("CURRENT"),
                bytes::Bytes::from(serde_json::to_vec(&legacy_manifest).unwrap()),
            )
            .await
            .unwrap();
        let mut leg_cfg = Config::default();
        leg_cfg.s3.prefix = "legacy-test".into();
        leg_cfg.auto_compact_wal_runs = 0;
        let leg_cat = Arc::new(Catalog::open(leg_io.clone(), Duration::ZERO).await.unwrap());
        let leg_engine = Kura::from_parts(leg_io, leg_cat, leg_metrics, leg_cfg);
        assert!(matches!(
            leg_engine
                .search(&SearchRequest {
                    q: "status:error".into(),
                    limit: 10,
                    count: SearchCountMode::Exact,
                    group_by: None,
                    return_mode: SearchReturnMode::Spans,
                })
                .await,
            Err(KuraError::InvalidInput(_))
        ));
        assert!(matches!(
            leg_engine.duckdb_view_sql("s3", "http://127.0.0.1:18095", "kura_spans").await,
            Err(KuraError::InvalidInput(_))
        ));
        assert!(leg_engine
            .duckdb_view_sql("http", "http://127.0.0.1:18095", "kura_spans").await
            .is_ok());
        assert_eq!(
            leg_engine.run_object_size(&fake_legacy_ref.id),
            Some(expected_parquet_len),
            "HTTP Range size for legacy runs must clamp to valid Parquet length"
        );
        leg_engine.shutdown().await;

        replica.shutdown().await;
        writer.shutdown().await;
        engine.shutdown().await;
    }

    #[tokio::test]
    async fn wave5a_tree_sequence_loops_threads_and_diff() {
        use crate::model::{
            OrderingRule, SpanPredicate, StuckAgentRule, ThreadPatternQuery, ToolCountRule,
            TraceDiffRequest, TracePatternQuery,
        };

        let mut cfg = Config::default();
        cfg.auto_compact_wal_runs = 0;
        let engine = Kura::open_in_memory(cfg).await.unwrap();

        // Trace 1001: Root ok -> child tool `search` fails, retried, then `verify` -> `submit` ok;
        // plus sub-agent handoff at depth 3!
        let mut t1_root = make_span(1001, 10_001, "th-frust", 0, "orchestrator", "ok", 10_000, "Fix my checkout order");
        t1_root.span_type = "agent".into();
        let mut t1_d1 = make_span(1001, 10_002, "th-frust", 0, "orchestrator", "error", 10_100, "search try 1");
        t1_d1.parent_span_id = Some(SpanId(10_001));
        t1_d1.span_type = "tool".into();
        t1_d1.tool_name = Some("search".into());
        t1_d1.tool_io_text = Some(r#"{"q":"order 42"}"#.into());
        let mut t1_d2 = make_span(1001, 10_003, "th-frust", 0, "orchestrator", "ok", 10_200, "search try 2");
        t1_d2.parent_span_id = Some(SpanId(10_002));
        t1_d2.span_type = "tool".into();
        t1_d2.tool_name = Some("search".into());
        t1_d2.tool_io_text = Some(r#"{"q":"order 42 v2"}"#.into());
        let mut t1_d3 = make_span(1001, 10_004, "th-frust", 0, "billing-subagent", "ok", 10_300, "subagent handoff");
        t1_d3.parent_span_id = Some(SpanId(10_003));
        t1_d3.span_type = "agent".into();
        let mut t1_verify = make_span(1001, 10_005, "th-frust", 0, "orchestrator", "ok", 10_400, "verify");
        t1_verify.parent_span_id = Some(SpanId(10_001));
        t1_verify.span_type = "tool".into();
        t1_verify.tool_name = Some("verify".into());
        let mut t1_submit = make_span(1001, 10_006, "th-frust", 0, "orchestrator", "ok", 10_500, "submit");
        t1_submit.parent_span_id = Some(SpanId(10_001));
        t1_submit.span_type = "tool".into();
        t1_submit.tool_name = Some("submit".into());

        // Trace 1002 (same thread `th-frust`, user repeats exact same prompt -> ends in error!):
        // Calls `search` 6 times, with 3 identical consecutive `tool_io_text` loops, and skips `verify` before `submit`!
        let mut t2_spans = Vec::new();
        let mut t2_root = make_span(1002, 20_001, "th-frust", 1, "orchestrator", "error", 20_000, "Fix my checkout order");
        t2_root.span_type = "agent".into();
        t2_spans.push(t2_root);
        for i in 0..6u128 {
            let mut s = make_span(1002, 20_010 + i, "th-frust", 1, "orchestrator", "ok", 20_100 + (i as i64) * 50, "loop step");
            s.parent_span_id = Some(SpanId(20_001));
            s.span_type = "tool".into();
            s.tool_name = Some("search".into());
            s.tool_io_text = Some(if i < 3 { r#"{"q":"same_args"}"#.into() } else { format!(r#"{{"q":"arg_{i}"}}"#) });
            t2_spans.push(s);
        }
        let mut t2_submit = make_span(1002, 20_099, "th-frust", 1, "orchestrator", "error", 21_000, "submit without verify");
        t2_submit.parent_span_id = Some(SpanId(20_001));
        t2_submit.span_type = "tool".into();
        t2_submit.tool_name = Some("submit".into());
        t2_spans.push(t2_submit);

        // Trace 1003: Stuck agent with 4 consecutive LLM spans with growing input_tokens and final error.
        let mut t3_spans = Vec::new();
        for i in 0..4u128 {
            let mut s = make_span(1003, 30_001 + i, "th-stuck", 0, "research-agent", if i == 3 { "error" } else { "ok" }, 30_000 + (i as i64) * 100, "still thinking");
            s.span_type = "llm".into();
            s.input_tokens = 1_000 * ((i as i32) + 1);
            if i > 0 {
                s.parent_span_id = Some(SpanId(30_001));
            }
            t3_spans.push(s);
        }

        let mut all = vec![t1_root, t1_d1, t1_d2, t1_d3, t1_verify, t1_submit];
        all.extend(t2_spans);
        all.extend(t3_spans);
        engine
            .ingest(SpanBatch {
                batch_id: Some("w5a-1".into()),
                spans: all,
            })
            .await
            .unwrap();
        engine.compact_all().await.unwrap();

        // 1. Tree-aware: root ok + any child tool error -> Trace 1001 only!
        let r_root_child = engine
            .query_traces(&TracePatternQuery {
                root: Some(SpanPredicate { status: Some("ok".into()), ..Default::default() }),
                any_child: Some(SpanPredicate { span_type: Some("tool".into()), status: Some("error".into()), ..Default::default() }),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(r_root_child.total_matched_traces, 1);
        assert_eq!(r_root_child.hits[0].trace_id, TraceId(1001).to_ulid_string());

        // 2. Tool count > 5 (`search` >= 6) -> Trace 1002 only!
        let r_tc = engine
            .query_traces(&TracePatternQuery {
                tool_count: Some(ToolCountRule { tool_name: "search".into(), min_count: Some(6), max_count: None }),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(r_tc.total_matched_traces, 1);
        assert_eq!(r_tc.hits[0].trace_id, TraceId(1002).to_ulid_string());

        // 3. Sub-agent handoff at depth >= 3 -> Trace 1001 only!
        let r_handoff = engine
            .query_traces(&TracePatternQuery {
                min_handoff_depth: Some(3),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(r_handoff.total_matched_traces, 1);
        assert_eq!(r_handoff.hits[0].trace_id, TraceId(1001).to_ulid_string());
        assert_eq!(r_handoff.hits[0].max_handoff_depth, Some(3));

        // 4. Ordered funnel (`search` error -> `search` ok -> `submit` ok) -> Trace 1001!
        let r_seq = engine
            .query_traces(&TracePatternQuery {
                sequence: vec![
                    SpanPredicate { tool_name: Some("search".into()), status: Some("error".into()), ..Default::default() },
                    SpanPredicate { tool_name: Some("search".into()), status: Some("ok".into()), ..Default::default() },
                    SpanPredicate { tool_name: Some("submit".into()), status: Some("ok".into()), ..Default::default() },
                ],
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(r_seq.total_matched_traces, 1);
        assert_eq!(r_seq.hits[0].trace_id, TraceId(1001).to_ulid_string());

        // 5. Ordering check: `submit` WITHOUT prior `verify` (`must_precede: false`) -> Trace 1002!
        let r_ord_viol = engine
            .query_traces(&TracePatternQuery {
                ordering: Some(OrderingRule {
                    first: SpanPredicate { tool_name: Some("verify".into()), ..Default::default() },
                    second: SpanPredicate { tool_name: Some("submit".into()), ..Default::default() },
                    must_precede: false,
                    within_ms: None,
                }),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(r_ord_viol.total_matched_traces, 1);
        assert_eq!(r_ord_viol.hits[0].trace_id, TraceId(1002).to_ulid_string());

        // 6. Loop detection: same tool + same args 3x in a row -> Trace 1002!
        let r_loop = engine
            .query_traces(&TracePatternQuery {
                min_repeat_tool_loop: Some(3),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(r_loop.total_matched_traces, 1);
        assert_eq!(r_loop.hits[0].trace_id, TraceId(1002).to_ulid_string());
        assert_eq!(r_loop.hits[0].max_repeat_tool_loop, 3);

        // 7. Stuck agent (4 strictly growing LLM input_tokens + no final ok) -> Trace 1003!
        let r_stuck = engine
            .query_traces(&TracePatternQuery {
                stuck_agent: Some(StuckAgentRule { min_growing_steps: 4, require_no_final_ok: true }),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(r_stuck.total_matched_traces, 1);
        assert_eq!(r_stuck.hits[0].trace_id, TraceId(1003).to_ulid_string());

        // 8. Thread frustration: repeated user prompt (>= 2) AND ended after error -> `th-frust`!
        let r_th = engine
            .query_threads(&ThreadPatternQuery {
                min_repeated_prompts: Some(2),
                ended_after_error: Some(true),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(r_th.total_matched_threads, 1);
        assert_eq!(r_th.hits[0].thread_id, "th-frust");
        assert_eq!(r_th.hits[0].max_repeated_prompt_count, 2);

        // 9. Trajectory diff between Trace 1001 and Trace 1002!
        let diff = engine
            .diff_traces(&TraceDiffRequest {
                trace_a: TraceId(1001).to_ulid_string(),
                trace_b: TraceId(1002).to_ulid_string(),
                align: false,
            })
            .await
            .unwrap();
        assert_eq!(diff.first_divergence_step, Some(0)); // root status changed ok -> error
        assert_eq!(diff.tools_removed, vec!["verify".to_string()]);
        assert_eq!(diff.delta_spans, 2);

        engine.shutdown().await;
    }

    #[tokio::test]
    async fn wave5b_annotations_search_content_retention_gdpr_delete_and_export() {
        use crate::model::{
            AnnotationInput, DeleteRequest, ExportFormat, ExportRequest, RetentionRequest,
            ScoreCmp, ScoreFilter, SearchCountMode, SearchRequest, SearchReturnMode,
            TracePatternQuery,
        };

        let mut cfg = Config::default();
        cfg.auto_compact_wal_runs = 0;
        let engine = Kura::open_in_memory(cfg).await.unwrap();

        let old_ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64
            - 20 * 86_400_000; // 20 days ago

        let mut s_ok = make_span(2001, 20_101, "th-ok", 0, "bot", "ok", old_ts, "normal user query");
        s_ok.attributes_json = r#"{"user":{"id":"user-clean"}}"#.into();

        let mut s_err = make_span(2002, 20_102, "th-err", 0, "bot", "error", old_ts, "failed run");
        s_err.attributes_json = r#"{"user":{"id":"user-keep"}}"#.into();

        let mut s_ann = make_span(2003, 20_103, "th-ann", 0, "bot", "ok", old_ts, "annotated run");
        s_ann.attributes_json = r#"{"user":{"id":"user-gdpr"}}"#.into();

        engine
            .ingest(SpanBatch {
                batch_id: Some("w5b-1".into()),
                spans: vec![s_ok, s_err, s_ann],
            })
            .await
            .unwrap();

        // 1. Attach late evaluator score + label hours later to Trace 2003!
        let rec = engine
            .add_annotations(vec![AnnotationInput {
                trace_id: Some(TraceId(2003).to_ulid_string()),
                span_id: None,
                thread_id: None,
                key: "correctness".into(),
                score: Some(0.32),
                label: Some("flagged".into()),
                comment: Some("hallucinated policy".into()),
                source: "llm-judge-v2".into(),
                idempotency_key: None,
            }])
            .await
            .unwrap();
        assert_eq!(rec.annotations_added, 1);

        // 2. Query late-attached scores right inside `POST /v1/search` AND `POST /v1/traces/query`!
        let sr = engine
            .search(&SearchRequest {
                q: "score.correctness:<0.5 AND label:flagged AND has:annotation".into(),
                limit: 10,
                count: SearchCountMode::Exact,
                group_by: None,
                return_mode: SearchReturnMode::Spans,
            })
            .await
            .unwrap();
        assert_eq!(sr.total_matches, 1);
        assert_eq!(sr.hits[0].trace_id, TraceId(2003).to_ulid_string());

        let tp = engine
            .query_traces(&TracePatternQuery {
                score_filter: Some(ScoreFilter {
                    key: Some("correctness".into()),
                    cmp: Some(ScoreCmp::Lt),
                    value: Some(0.5),
                    label: Some("flagged".into()),
                }),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(tp.total_matched_traces, 1);
        assert_eq!(tp.hits[0].annotations.len(), 1);

        // 3. Content-based retention (14 days, keep errors + keep annotated):
        //    Trace 2001 (old clean) expires; Trace 2002 (error) and Trace 2003 (annotated) STAY!
        let ret = engine
            .apply_retention(&RetentionRequest {
                retention_days: 14,
                keep_errors: true,
                keep_annotated: true,
            })
            .await
            .unwrap();
        assert_eq!(ret.spans_expired, 1);
        assert_eq!(ret.spans_kept, 2);
        assert!(engine.query_trace(TraceId(2001)).await.unwrap().is_empty());
        assert_eq!(engine.query_trace(TraceId(2002)).await.unwrap().len(), 1);
        assert_eq!(engine.query_trace(TraceId(2003)).await.unwrap().len(), 1);

        // 4. Dataset export (`Parquet` + `Jsonl`) before GDPR delete!
        let (pq_bytes, pq_ct) = engine
            .export_dataset(&ExportRequest {
                q: Some("has:annotation".into()),
                trace_ids: Vec::new(),
                format: ExportFormat::Parquet,
                limit: 10,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(pq_ct, "application/vnd.apache.parquet");
        assert!(pq_bytes.starts_with(b"PAR1") && pq_bytes.ends_with(b"PAR1"));

        let (jsonl_bytes, jsonl_ct) = engine
            .export_dataset(&ExportRequest {
                q: Some("status:error".into()),
                trace_ids: Vec::new(),
                format: ExportFormat::Jsonl,
                limit: 10,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(jsonl_ct, "application/x-ndjson");
        assert_eq!(String::from_utf8(jsonl_bytes).unwrap().lines().count(), 1);

        // 5. GDPR / PII deletion by JSON attribute (`user.id = user-gdpr`):
        //    Deletes Trace 2003 AND its annotations atomically; Trace 2002 stays untouched!
        let del = engine
            .delete_data(&DeleteRequest {
                attr_path: Some("user.id".into()),
                attr_value: Some("user-gdpr".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(del.spans_deleted, 1);
        assert_eq!(del.annotations_deleted, 1);
        assert!(engine.query_trace(TraceId(2003)).await.unwrap().is_empty());
        assert!(engine.list_annotations(None, None, None).await.unwrap().is_empty());
        assert_eq!(engine.query_trace(TraceId(2002)).await.unwrap().len(), 1);

        engine.shutdown().await;
    }

    #[tokio::test]
    async fn wave5c_mcp_jsonrpc_tools_end_to_end() {
        use crate::mcp::handle_rpc_value;
        use serde_json::json;

        let mut cfg = Config::default();
        cfg.auto_compact_wal_runs = 0;
        let engine = Kura::open_in_memory(cfg).await.unwrap();
        engine
            .ingest(SpanBatch {
                batch_id: Some("w5c-1".into()),
                spans: vec![make_span(3001, 30_101, "th-mcp", 0, "checkout-agent", "error", 5_000, "payment failed")],
            })
            .await
            .unwrap();

        // initialize
        let init = handle_rpc_value(&engine, json!({"jsonrpc": "2.0", "id": 1, "method": "initialize"}))
            .await
            .unwrap();
        assert_eq!(init["result"]["serverInfo"]["name"], "kura");

        // notifications/initialized returns None (notification)
        assert!(handle_rpc_value(
            &engine,
            json!({"jsonrpc": "2.0", "method": "notifications/initialized"})
        )
        .await
        .is_none());

        // tools/list returns all 18 tools (13 core + 5 saved-rule tools), plus `kura_sql` in `sql` builds
        let list = handle_rpc_value(&engine, json!({"jsonrpc": "2.0", "id": 2, "method": "tools/list"}))
            .await
            .unwrap();
        assert_eq!(list["result"]["tools"].as_array().unwrap().len(), if cfg!(feature = "sql") { 19 } else { 18 });

        // tools/call -> kura_annotate -> kura_search with score filter -> kura_get_trace!
        let ann = handle_rpc_value(
            &engine,
            json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {
                    "name": "kura_annotate",
                    "arguments": {
                        "trace_id": TraceId(3001).to_ulid_string(),
                        "key": "severity",
                        "score": 0.9,
                        "label": "p0"
                    }
                }
            }),
        )
        .await
        .unwrap();
        assert_eq!(ann["result"]["isError"], false);

        let search = handle_rpc_value(
            &engine,
            json!({
                "jsonrpc": "2.0",
                "id": 4,
                "method": "tools/call",
                "params": {
                    "name": "kura_search",
                    "arguments": { "q": "agent:checkout-agent AND label:p0 AND payment" }
                }
            }),
        )
        .await
        .unwrap();
        assert_eq!(search["result"]["isError"], false);
        let search_body: serde_json::Value =
            serde_json::from_str(search["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(search_body["total_matches"], 1);

        let trace = handle_rpc_value(
            &engine,
            json!({
                "jsonrpc": "2.0",
                "id": 5,
                "method": "tools/call",
                "params": {
                    "name": "kura_get_trace",
                    "arguments": { "trace_id": TraceId(3001).to_ulid_string() }
                }
            }),
        )
        .await
        .unwrap();
        assert_eq!(trace["result"]["isError"], false);
        let trace_body: serde_json::Value =
            serde_json::from_str(trace["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(trace_body["span_count"], 1);
        assert_eq!(trace_body["annotations"].as_array().unwrap().len(), 1);

        engine.shutdown().await;
    }

    #[tokio::test]
    async fn wave5_review_regressions_ulid_mcp_jsonl_windows_retention_compaction_and_gdpr() {
        use crate::mcp::{handle_rpc_value, handle_rpc_value_with_auth};
        use crate::model::{
            AnnotationInput, DeleteRequest, ExportFormat, ExportRequest, RetentionRequest,
            SpanId, SpanPredicate, StuckAgentRule, TraceDiffRequest, TracePatternQuery,
        };
        use serde_json::json;

        let mut cfg = Config::default();
        cfg.auto_compact_wal_runs = 0;
        let engine = Kura::open_in_memory(cfg).await.unwrap();

        // 1. Real ULID (> u64::MAX!) trace split across two separate runs!
        let real_tid = TraceId(ulid::Ulid::new().0);
        let root_sid = SpanId(ulid::Ulid::new().0);
        let child_sid = SpanId(ulid::Ulid::new().0);
        assert!(real_tid.0 > u128::from(u64::MAX));

        let mut s_root = make_span(real_tid.0, root_sid.0, "th-real", 0, "orchestrator", "ok", 10_000, "hello");
        s_root.span_type = "agent".into();
        s_root.attributes_json = r#"{"user.id":"alice@example.com","tier":"pro"}"#.into();
        s_root.arrival_time_ms = 10_000;
        engine
            .ingest(SpanBatch {
                batch_id: Some("rev-1".into()),
                spans: vec![s_root],
            })
            .await
            .unwrap();

        let mut s_child = make_span(real_tid.0, child_sid.0, "th-real", 0, "orchestrator", "error", 20_000, "boom");
        s_child.parent_span_id = Some(root_sid);
        s_child.span_type = "tool".into();
        s_child.tool_name = Some("lookup".into());
        s_child.input_tokens = 999; // non-LLM span with tokens (must not trip stuck_agent!)
        s_child.arrival_time_ms = 20_000;
        engine
            .ingest(SpanBatch {
                batch_id: Some("rev-2".into()),
                spans: vec![s_child],
            })
            .await
            .unwrap();

        // 2. MCP kura_get_trace + kura_get_thread on real ULID (> u64::MAX) MUST NOT panic!
        let mcp_tr = handle_rpc_value(
            &engine,
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": { "name": "kura_get_trace", "arguments": { "trace_id": real_tid.to_ulid_string() } }
            }),
        )
        .await
        .unwrap();
        assert_eq!(mcp_tr["result"]["isError"], false);
        let tr_body: serde_json::Value =
            serde_json::from_str(mcp_tr["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
        assert_eq!(tr_body["span_count"], 2);
        assert_eq!(tr_body["spans"][0]["trace_id"], real_tid.to_ulid_string());

        // Id-less notification MUST NOT mutate annotations; unknown tool MUST return -32602;
        // unauthenticated HTTP write MUST fail!
        let notif = handle_rpc_value(
            &engine,
            json!({
                "jsonrpc": "2.0",
                "method": "tools/call",
                "params": { "name": "kura_annotate", "arguments": { "trace_id": real_tid.to_ulid_string(), "key": "x", "score": 0.1 } }
            }),
        )
        .await;
        assert!(notif.is_none());
        assert!(engine.list_annotations(None, None, None).await.unwrap().is_empty());

        let unauth = handle_rpc_value_with_auth(
            &engine,
            json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": { "name": "kura_annotate", "arguments": { "trace_id": real_tid.to_ulid_string(), "key": "x", "score": 0.1 } }
            }),
            false,
        )
        .await
        .unwrap();
        assert_eq!(unauth["result"]["isError"], true);

        let unk = handle_rpc_value(
            &engine,
            json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": { "name": "nonexistent_tool", "arguments": null }
            }),
        )
        .await
        .unwrap();
        assert_eq!(unk["error"]["code"], -32602);

        // 3. JSONL export MUST write ULID strings (not 39-digit integers)!
        let (jsonl, _) = engine
            .export_dataset(&ExportRequest {
                q: None,
                trace_ids: vec![real_tid.to_ulid_string()],
                format: ExportFormat::Jsonl,
                limit: 10,
                ..Default::default()
            })
            .await
            .unwrap();
        let first_line: serde_json::Value =
            serde_json::from_slice(jsonl.split(|&b| b == b'\n').next().unwrap()).unwrap();
        assert_eq!(first_line["trace_id"], real_tid.to_ulid_string());

        // 4. Windowed trace pattern query MUST NOT split multi-run traces or turn orphan child into root!
        let win_q = engine
            .query_traces(&TracePatternQuery {
                window_start_ms: Some(15_000),
                root: Some(SpanPredicate { status: Some("error".into()), ..Default::default() }),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(win_q.total_matched_traces, 0);
        let win_ok = engine
            .query_traces(&TracePatternQuery {
                window_start_ms: Some(15_000),
                root: Some(SpanPredicate { status: Some("ok".into()), ..Default::default() }),
                any_child: Some(SpanPredicate { status: Some("error".into()), ..Default::default() }),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(win_ok.total_matched_traces, 1);

        // 5. stuck_agent MUST ignore non-LLM spans (tool span has input_tokens=999)!
        let stuck = engine
            .query_traces(&TracePatternQuery {
                stuck_agent: Some(StuckAgentRule { min_growing_steps: 1, require_no_final_ok: false }),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(stuck.total_matched_traces, 0);

        // 6. Same-millisecond parent + child in diff_traces orders parent before child deterministically!
        let td1 = TraceId(ulid::Ulid::new().0);
        let td2 = TraceId(ulid::Ulid::new().0);
        let mut p1 = make_span(td1.0, 900_002, "th-d1", 0, "a", "ok", 50_000, "p");
        p1.span_type = "agent".into();
        let mut c1 = make_span(td1.0, 900_001, "th-d1", 0, "a", "ok", 50_000, "c"); // smaller span_id!
        c1.parent_span_id = Some(SpanId(900_002));
        c1.span_type = "llm".into();
        let mut p2 = make_span(td2.0, 900_003, "th-d2", 0, "a", "ok", 50_000, "p");
        p2.span_type = "agent".into();
        let mut c2 = make_span(td2.0, 900_004, "th-d2", 0, "a", "ok", 50_000, "c"); // larger span_id!
        c2.parent_span_id = Some(SpanId(900_003));
        c2.span_type = "llm".into();
        engine
            .ingest(SpanBatch {
                batch_id: Some("rev-diff".into()),
                spans: vec![p1, c1, p2, c2],
            })
            .await
            .unwrap();
        let diff = engine
            .diff_traces(&TraceDiffRequest {
                trace_a: td1.to_ulid_string(),
                trace_b: td2.to_ulid_string(),
                align: false,
            })
            .await
            .unwrap();
        assert_eq!(diff.first_divergence_step, None);

        // 7. Cross-run keep_errors retention keeps the ok root in Run 1 when its error child is in Run 2!
        let ret = engine
            .apply_retention(&RetentionRequest {
                retention_days: 1,
                keep_errors: true,
                keep_annotated: false,
            })
            .await
            .unwrap();
        assert_eq!(ret.spans_kept, 2); // BOTH spans of real_tid survived!
        assert_eq!(engine.query_trace(real_tid).await.unwrap().len(), 2);

        // 8. Re-scoring uses latest-wins + key-scoped label.<key>:<val> + annotation compaction!
        for i in 0..3 {
            engine
                .add_annotations(vec![AnnotationInput {
                    trace_id: Some(real_tid.to_ulid_string()),
                    span_id: None,
                    thread_id: None,
                    key: "correctness".into(),
                    score: Some(if i < 2 { 0.2 } else { 0.92 }),
                    label: Some(if i < 2 { "bad".into() } else { "good".into() }),
                    comment: None,
                    source: "judge".into(),
                    idempotency_key: Some(format!("idem-{i}")),
                }])
                .await
                .unwrap();
        }
        // Duplicate idempotency_key must be a no-op!
        let dup = engine
            .add_annotations(vec![AnnotationInput {
                trace_id: Some(real_tid.to_ulid_string()),
                span_id: None,
                thread_id: None,
                key: "correctness".into(),
                score: Some(0.1),
                label: Some("dup".into()),
                comment: None,
                source: "judge".into(),
                idempotency_key: Some("idem-2".into()),
            }])
            .await
            .unwrap();
        assert_eq!(dup.annotations_added, 0);

        let low = engine
            .search(&SearchRequest {
                q: "score.correctness:<0.5".into(),
                limit: 10,
                count: SearchCountMode::Exact,
                group_by: None,
                return_mode: SearchReturnMode::Spans,
            })
            .await
            .unwrap();
        assert_eq!(low.total_matches, 0);
        let high = engine
            .search(&SearchRequest {
                q: "score.correctness:>0.9 AND label.correctness:good".into(),
                limit: 10,
                count: SearchCountMode::Exact,
                group_by: None,
                return_mode: SearchReturnMode::Spans,
            })
            .await
            .unwrap();
        assert_eq!(high.total_matches, 2);

        // Compact merges the 3 annotation batches into 1 deduplicated batch!
        engine.compact_all().await.unwrap();
        assert_eq!(engine.pin_manifest().annotation_runs.len(), 1);

        // 9. GDPR delete with flat OTLP key ("user.id") AND immediate run revocation!
        let live_run_id = engine.pin_manifest().live_runs[0].id.clone();
        assert!(engine.run_object_size(&live_run_id).is_some());
        let del = engine
            .delete_data(&DeleteRequest {
                thread_id: Some("th-real".into()),
                trace_id: None,
                attr_path: Some("user.id".into()),
                attr_value: Some("alice@example.com".into()),
            })
            .await
            .unwrap();
        assert_eq!(del.spans_deleted, 1); // only s_root has user.id; s_child remains!
        assert!(del.purged_immediately);
        assert_eq!(del.pending_physical_purge, 0);
        // Old run ID is IMMEDIATELY revoked!
        assert!(engine.run_object_size(&live_run_id).is_none());

        engine.shutdown().await;
    }

    #[tokio::test]
    async fn wave6_sse_live_tail_writer_replica_gap_shutdown_and_open_trace_query() {
        use crate::model::{OpenTraceRule, SpanId, TracePatternQuery};

        let shared_store: Arc<dyn object_store::ObjectStore> =
            Arc::new(object_store::memory::InMemory::new());
        struct FixedClock(i64);
        impl crate::catalog::Clock for FixedClock {
            fn now_ms(&self) -> i64 {
                self.0
            }
        }
        let clock: Arc<dyn crate::catalog::Clock> = Arc::new(FixedClock(1_000_000));

        let mut w_cfg = Config::default();
        w_cfg.s3.prefix = "w6-tail".into();
        w_cfg.auto_compact_wal_runs = 0;
        let writer = Arc::new(
            Kura::open_with_store_and_clock(w_cfg, shared_store.clone(), clock.clone())
                .await
                .unwrap(),
        );

        let mut r_cfg = Config::default();
        r_cfg.s3.prefix = "w6-tail".into();
        r_cfg.read_only = true;
        r_cfg.replica_poll_ms = 60_000;
        let replica = Kura::open_with_store_and_clock(r_cfg, shared_store.clone(), clock.clone())
            .await
            .unwrap();

        // 0. Spin up real HTTP router on an ephemeral port to verify real SSE framing + shutdown!
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let http_writer = writer.clone();
        let srv_handle = tokio::spawn(async move {
            let sig_eng = http_writer.clone();
            let mut rx = sig_eng.tail_shutdown_tx.subscribe();
            let _ = axum::serve(listener, crate::server::router(http_writer))
                .with_graceful_shutdown(async move {
                    wait_shutdown(&mut rx).await;
                })
                .await;
        });

        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        // Bad query must fail with 400 BEFORE opening SSE stream!
        {
            let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
            s.write_all(b"GET /v1/tail?q=((unbalanced HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                .await
                .unwrap();
            let mut resp_buf = String::new();
            s.read_to_string(&mut resp_buf).await.unwrap();
            assert!(resp_buf.starts_with("HTTP/1.1 400"), "got: {resp_buf}");
        }

        // Open real HTTP SSE stream!
        let mut sse_stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        sse_stream
            .write_all(
                b"GET /v1/tail?q=status:error%20AND%20tool_name:lookup HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
            )
            .await
            .unwrap();
        let mut hdr_buf = [0u8; 512];
        let n_hdr = tokio::time::timeout(Duration::from_secs(5), sse_stream.read(&mut hdr_buf))
            .await
            .expect("SSE header timeout")
            .unwrap();
        let hdr_text = String::from_utf8_lossy(&hdr_buf[..n_hdr]);
        assert!(hdr_text.starts_with("HTTP/1.1 200"), "got: {hdr_text}");
        assert!(
            hdr_text.to_ascii_lowercase().contains("text/event-stream"),
            "got: {hdr_text}"
        );

        // 1. Bad filter query fails upfront at subscribe time!
        assert!(writer.subscribe_tail("((unbalanced").is_err());

        // 2. Subscribe on BOTH writer and read-only replica with a complex filter!
        let mut w_sub = writer
            .subscribe_tail("status:error AND tool_name:lookup")
            .unwrap();
        let mut r_sub = replica.subscribe_tail("status:error").unwrap();

        // Ingest an in-flight (rootless!) trace 6001 with an error tool span AND a closed trace 6002.
        let tid_open = TraceId(ulid::Ulid::new().0);
        let tid_closed = TraceId(ulid::Ulid::new().0);
        let tid_recent_open = TraceId(ulid::Ulid::new().0);

        let mut open_child = make_span(tid_open.0, 61_002, "th-open", 0, "research-agent", "error", 200_000, "stuck lookup");
        open_child.parent_span_id = Some(SpanId(61_001)); // root 61_001 has NOT arrived!
        open_child.span_type = "tool".into();
        open_child.tool_name = Some("lookup".into());
        open_child.end_time_ms = 200_500; // idle = 1_000_000 - 200_500 = 799_500ms (>= 600_000ms)
        open_child.cost_usd = 6.25;

        let mut closed_root = make_span(tid_closed.0, 62_001, "th-closed", 0, "research-agent", "ok", 200_000, "done");
        closed_root.span_type = "agent".into();
        closed_root.cost_usd = 0.50;

        let mut recent_open_child = make_span(tid_recent_open.0, 63_002, "th-rec", 0, "research-agent", "ok", 990_000, "still running");
        recent_open_child.parent_span_id = Some(SpanId(63_001));
        recent_open_child.end_time_ms = 995_000; // idle = 5_000ms (< 600_000ms)
        recent_open_child.cost_usd = 0.20;

        writer
            .ingest(SpanBatch {
                batch_id: Some("w6-b1".into()),
                spans: vec![open_child, closed_root, recent_open_child],
            })
            .await
            .unwrap();

        // Writer tail immediately receives ONLY the matching error+lookup span (0 S3 GETs!).
        match tokio::time::timeout(Duration::from_secs(5), w_sub.next_item())
            .await
            .expect("writer tail timeout")
        {
            Some(TailItem::Spans { spans: evts, truncated }) => {
                assert!(!truncated);
                assert_eq!(evts.len(), 1);
                assert_eq!(evts[0].trace_id, tid_open.to_ulid_string());
                assert_eq!(evts[0].tool_name.as_deref(), Some("lookup"));
                assert_eq!(evts[0].status, "error");
            }
            other => panic!("expected writer TailItem::Spans, got {other:?}"),
        }

        // Real non-empty duplicate idempotent retry MUST NOT emit duplicate tail events!
        let mut open_child_dup = make_span(tid_open.0, 61_002, "th-open", 0, "research-agent", "error", 200_000, "stuck lookup");
        open_child_dup.parent_span_id = Some(SpanId(61_001));
        open_child_dup.span_type = "tool".into();
        open_child_dup.tool_name = Some("lookup".into());
        open_child_dup.end_time_ms = 200_500;
        open_child_dup.cost_usd = 6.25;
        let mut closed_root_dup = make_span(tid_closed.0, 62_001, "th-closed", 0, "research-agent", "ok", 200_000, "done");
        closed_root_dup.span_type = "agent".into();
        closed_root_dup.cost_usd = 0.50;
        let mut recent_open_dup = make_span(tid_recent_open.0, 63_002, "th-rec", 0, "research-agent", "ok", 990_000, "still running");
        recent_open_dup.parent_span_id = Some(SpanId(63_001));
        recent_open_dup.end_time_ms = 995_000;
        recent_open_dup.cost_usd = 0.20;
        writer
            .ingest(SpanBatch {
                batch_id: Some("w6-b1".into()),
                spans: vec![open_child_dup, closed_root_dup, recent_open_dup],
            })
            .await
            .unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(80), w_sub.next_item())
                .await
                .is_err(),
            "idempotent retry must NOT emit duplicate tail events"
        );

        // Replica refresh discovers the new WAL run and notifies its tail subscriber!
        assert!(replica.refresh_replica().await.unwrap());
        match tokio::time::timeout(Duration::from_secs(5), r_sub.next_item())
            .await
            .expect("replica tail timeout")
        {
            Some(TailItem::Spans { spans: evts, truncated }) => {
                assert!(!truncated);
                assert_eq!(evts.len(), 1);
                assert_eq!(evts[0].trace_id, tid_open.to_ulid_string());
            }
            other => panic!("expected replica TailItem::Spans, got {other:?}"),
        }

        // Remote-parent covering local root: external gateway parent is missing, but the service's
        // top span covers all children -> MUST be treated as closed (`has_root == Some(true)`), NOT open!
        let tid_remote_parent = TraceId(ulid::Ulid::new().0);
        let mut rp_top = make_span(tid_remote_parent.0, 64_001, "th-rp", 0, "agent-svc", "ok", 100_000, "svc entry");
        rp_top.parent_span_id = Some(SpanId(999_999)); // external HTTP gateway never exported to Kura
        rp_top.end_time_ms = 105_000;
        let mut rp_child = make_span(tid_remote_parent.0, 64_002, "th-rp", 0, "agent-svc", "ok", 101_000, "llm");
        rp_child.parent_span_id = Some(SpanId(64_001));
        rp_child.end_time_ms = 104_000;
        writer
            .ingest(SpanBatch {
                batch_id: Some("w6-rp".into()),
                spans: vec![rp_top, rp_child],
            })
            .await
            .unwrap();

        // Replica compaction-between-polls gap test: compact BEFORE replica polls -> replica MUST emit Gap!
        writer.compact_all().await.unwrap();
        assert!(replica.refresh_replica().await.unwrap());
        match tokio::time::timeout(Duration::from_secs(5), r_sub.next_item())
            .await
            .expect("replica gap timeout")
        {
            Some(TailItem::Gap(_)) => {}
            other => panic!("expected replica TailItem::Gap after ingest+compact between polls, got {other:?}"),
        }

        // 3. `open: {}` lists ONLY the two truly open rootless traces (NOT `tid_closed` and NOT `tid_remote_parent`).
        let all_open = writer
            .query_traces(&TracePatternQuery {
                open: Some(OpenTraceRule { idle_for_ms: None }),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(all_open.total_matched_traces, 2);
        assert!(all_open.hits.iter().all(|h| h.has_root == Some(false)));

        // Future `end_time_ms` (clock skew) MUST still match `open: { idle_for_ms: 0 }`!
        let open_zero = writer
            .query_traces(&TracePatternQuery {
                open: Some(OpenTraceRule { idle_for_ms: Some(0) }),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(open_zero.total_matched_traces, 2);

        // 4. `open: { idle_for_ms: 600_000 }` matches ONLY the stuck trace idle >= 10 minutes!
        let stuck_open = writer
            .query_traces(&TracePatternQuery {
                open: Some(OpenTraceRule {
                    idle_for_ms: Some(600_000),
                }),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(stuck_open.total_matched_traces, 1);
        assert_eq!(stuck_open.hits[0].trace_id, tid_open.to_ulid_string());

        // 5. `min_total_cost_usd: 5.0` matches ONLY the $6.25 trace!
        let pricey = writer
            .query_traces(&TracePatternQuery {
                min_total_cost_usd: Some(5.0),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(pricey.total_matched_traces, 1);
        assert_eq!(pricey.hits[0].trace_id, tid_open.to_ulid_string());

        // 6. When the root span for `tid_open` finally arrives, it is no longer open!
        let mut open_root = make_span(tid_open.0, 61_001, "th-open", 0, "research-agent", "ok", 199_000, "finished");
        open_root.span_type = "agent".into();
        writer
            .ingest(SpanBatch {
                batch_id: Some("w6-b2".into()),
                spans: vec![open_root],
            })
            .await
            .unwrap();
        let after_close = writer
            .query_traces(&TracePatternQuery {
                open: Some(OpenTraceRule {
                    idle_for_ms: Some(600_000),
                }),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(after_close.total_matched_traces, 0);

        // Real HTTP SSE client receives `event: span` with the matching trace_id!
        let mut sse_buf = [0u8; 4096];
        let n_evt = tokio::time::timeout(Duration::from_secs(5), sse_stream.read(&mut sse_buf))
            .await
            .expect("SSE chunk timeout")
            .unwrap();
        let sse_text = String::from_utf8_lossy(&sse_buf[..n_evt]);
        assert!(sse_text.contains("event: span"), "got SSE: {sse_text}");
        assert!(sse_text.contains(&tid_open.to_ulid_string()), "got SSE: {sse_text}");

        // 7. `begin_shutdown()` MUST close active tail subscribers AND axum server cleanly (never hang SIGTERM),
        //    while STILL allowing already-accepted in-flight ingests to commit cleanly!
        writer.begin_shutdown();
        assert!(w_sub.next_item().await.is_none());
        let mut inflight_s = make_span(tid_closed.0, 62_099, "th-closed", 1, "research-agent", "ok", 205_000, "in-flight");
        inflight_s.parent_span_id = Some(SpanId(62_001));
        assert!(writer
            .ingest(SpanBatch {
                batch_id: Some("w6-inflight-drain".into()),
                spans: vec![inflight_s],
            })
            .await
            .is_ok());
        let mut tail_rest = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), sse_stream.read_to_end(&mut tail_rest))
            .await
            .expect("SSE close timeout")
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), srv_handle)
            .await
            .expect("axum graceful shutdown hung!")
            .unwrap();
        replica.begin_shutdown();
        assert!(r_sub.next_item().await.is_none());

        writer.shutdown().await;
        replica.shutdown().await;
    }

    #[tokio::test]
    async fn wave7_aggregate_thread_annotations_duckdb_4_views_and_query_guardrails() {
        use crate::annotation_order::decode_annotations_zstd;
        use crate::mcp::handle_rpc_value;
        use crate::model::{
            AggregateGrain, AggregateRequest, AnnotationInput, DeleteRequest, RetentionRequest,
            ScoreCmp, ScoreFilter, ThreadPatternQuery,
        };
        use serde_json::json;

        let mut cfg = Config::default();
        cfg.auto_compact_wal_runs = 0;
        cfg.max_concurrent_queries = 1;
        let engine = Arc::new(Kura::open_in_memory(cfg).await.unwrap());

        // Base timestamp ~30 days ago so we can also test `keep_annotated` retention on thread annotations.
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;
        let base_ts = ((now_ms - 30 * 86_400_000) / 3_600_000) * 3_600_000;

        // Thread 1 (frustrated, enterprise tier, 2 traces across 2 hours, 1 error span)
        let tid_1a = TraceId(ulid::Ulid::new().0);
        let tid_1b = TraceId(ulid::Ulid::new().0);
        let tid_2 = TraceId(ulid::Ulid::new().0);

        let mut s1 = make_span(tid_1a.0, 70_001, "th-frustrated", 0, "support-agent", "ok", base_ts + 1_000, "first try");
        s1.end_time_ms = base_ts + 1_200;
        s1.model = Some("claude-sonnet-4".into());
        s1.provider = Some("anthropic".into());
        s1.input_tokens = 400;
        s1.output_tokens = 100;
        s1.cost_usd = 0.04;
        s1.attributes_json = r#"{"customer":{"tier":"enterprise"}}"#.into();

        let mut s2 = make_span(tid_1b.0, 70_002, "th-frustrated", 1, "support-agent", "error", base_ts + 3_600_000 + 500, "retry failed");
        s2.end_time_ms = base_ts + 3_600_000 + 1_500;
        s2.model = Some("claude-sonnet-4".into());
        s2.provider = Some("anthropic".into());
        s2.input_tokens = 600;
        s2.output_tokens = 50;
        s2.cost_usd = 0.06;
        s2.attributes_json = r#"{"customer":{"tier":"enterprise"}}"#.into();

        // Thread 2 (happy, starter tier, 1 trace, ok)
        let mut s3 = make_span(tid_2.0, 70_003, "th-happy", 0, "support-agent", "ok", base_ts + 2_000, "all good");
        s3.end_time_ms = base_ts + 2_100;
        s3.model = Some("gpt-5".into());
        s3.provider = Some("openai".into());
        s3.input_tokens = 200;
        s3.output_tokens = 80;
        s3.cost_usd = 0.02;
        s3.attributes_json = r#"{"customer":{"tier":"starter"}}"#.into();

        engine
            .ingest(SpanBatch {
                batch_id: Some("w7-b1".into()),
                spans: vec![s1, s2, s3],
            })
            .await
            .unwrap();

        // 1. Thread-level annotation (no trace_id!) + trace-level numeric score!
        let rec = engine
            .add_annotations(vec![
                AnnotationInput {
                    trace_id: None,
                    span_id: None,
                    thread_id: Some("th-frustrated".into()),
                    key: "swarm:user_frustrated".into(),
                    score: Some(0.95),
                    label: Some("yes".into()),
                    comment: Some("user repeated question after error".into()),
                    source: "swarm-v1".into(),
                    idempotency_key: Some("sw-th-1".into()),
                },
                AnnotationInput {
                    trace_id: Some(tid_1a.to_ulid_string()),
                    span_id: None,
                    thread_id: None,
                    key: "correctness".into(),
                    score: Some(0.4),
                    label: Some("low".into()),
                    comment: None,
                    source: "judge".into(),
                    idempotency_key: None,
                },
                AnnotationInput {
                    trace_id: Some(tid_2.to_ulid_string()),
                    span_id: None,
                    thread_id: None,
                    key: "correctness".into(),
                    score: Some(0.9),
                    label: Some("high".into()),
                    comment: None,
                    source: "judge".into(),
                    idempotency_key: None,
                },
            ])
            .await
            .unwrap();
        assert_eq!(rec.annotations_added, 3);

        // Reject invalid annotation with neither trace_id nor thread_id, or span_id without trace_id.
        assert!(engine
            .add_annotations(vec![AnnotationInput {
                trace_id: None,
                span_id: None,
                thread_id: None,
                key: "bad".into(),
                score: None,
                label: Some("x".into()),
                comment: None,
                source: "test".into(),
                idempotency_key: None,
            }])
            .await
            .is_err());

        // `list_annotations` by `thread_id` returns only thread-targeted annotations.
        let th_anns = engine
            .list_annotations(None, Some("th-frustrated"), None)
            .await
            .unwrap();
        assert_eq!(th_anns.len(), 1);
        assert_eq!(th_anns[0].label.as_deref(), Some("yes"));

        // `POST /v1/search` matches thread-level annotations across ALL spans of `th-frustrated`!
        let sr = engine
            .search(&SearchRequest {
                q: "label.swarm:user_frustrated:yes".into(),
                limit: 10,
                count: SearchCountMode::Exact,
                group_by: None,
                return_mode: SearchReturnMode::Spans,
            })
            .await
            .unwrap();
        assert_eq!(sr.total_matches, 2);

        // `POST /v1/threads/query` filters by thread annotation `score_filter` and returns annotations!
        let tq = engine
            .query_threads(&ThreadPatternQuery {
                score_filter: Some(ScoreFilter {
                    key: Some("swarm:user_frustrated".into()),
                    cmp: Some(ScoreCmp::Gte),
                    value: Some(0.8),
                    label: Some("yes".into()),
                }),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(tq.total_matched_threads, 1);
        assert_eq!(tq.hits[0].thread_id, "th-frustrated");
        assert!(!tq.hits[0].annotations.is_empty());

        // 2. Sidecar-only `POST /v1/aggregate` across spans, traces, and threads!
        // 2a. Spans grain grouped by JSON attr + model + time bucket!
        let agg_spans = engine
            .aggregate(&AggregateRequest {
                q: None,
                window_start_ms: None,
                window_end_ms: None,
                grain: AggregateGrain::Spans,
                bucket: Some("1h".into()),
                group_by: vec!["attr.customer.tier".into(), "model".into()],
                score_keys: vec!["correctness".into()],
                attr_metrics: Vec::new(),
                sort_by: Some("bucket_start_ms".into()),
                limit: 50,
            })
            .await
            .unwrap();
        assert_eq!(agg_spans.total_items, 3);
        assert_eq!(agg_spans.total_groups, 3);
        assert_eq!(agg_spans.rows.len(), 3);
        let ent_h1 = agg_spans
            .rows
            .iter()
            .find(|r| {
                r.group.get("attr.customer.tier").map(String::as_str) == Some("enterprise")
                    && r.bucket_start_ms == Some(base_ts)
            })
            .expect("missing enterprise hour-0 row");
        assert_eq!(ent_h1.count, 1);
        assert_eq!(ent_h1.p50_duration_ms, 200);
        assert!((ent_h1.avg_scores["correctness"] - 0.4).abs() < 1e-6);

        // 2b. Threads grain grouped by swarm annotation label (`label.swarm:user_frustrated`)!
        let agg_threads = engine
            .aggregate(&AggregateRequest {
                q: None,
                window_start_ms: None,
                window_end_ms: None,
                grain: AggregateGrain::Threads,
                bucket: None,
                group_by: vec!["label.swarm:user_frustrated".into()],
                score_keys: vec!["correctness".into()],
                attr_metrics: Vec::new(),
                sort_by: Some("sum_cost_usd".into()),
                limit: 20,
            })
            .await
            .unwrap();
        assert_eq!(agg_threads.total_items, 2);
        assert_eq!(agg_threads.rows.len(), 2);
        let frustrated_row = &agg_threads.rows[0];
        assert_eq!(
            frustrated_row.group.get("label.swarm:user_frustrated").map(String::as_str),
            Some("yes")
        );
        assert_eq!(frustrated_row.count, 1);
        assert_eq!(frustrated_row.error_count, 1);
        assert!((frustrated_row.error_rate - 1.0).abs() < 1e-6);
        assert!((frustrated_row.sum_cost_usd - 0.10).abs() < 1e-6);

        // 2c. Traces grain via MCP `kura_aggregate`!
        let mcp_agg = handle_rpc_value(
            &engine,
            json!({
                "jsonrpc": "2.0",
                "id": 77,
                "method": "tools/call",
                "params": {
                    "name": "kura_aggregate",
                    "arguments": {
                        "grain": "traces",
                        "group_by": ["agent"],
                        "score_keys": ["correctness"]
                    }
                }
            }),
        )
        .await
        .unwrap();
        assert_eq!(mcp_agg["result"]["isError"], false);
        let mcp_agg_body: serde_json::Value =
            serde_json::from_str(mcp_agg["result"]["content"][0]["text"].as_str().unwrap())
                .unwrap();
        assert_eq!(mcp_agg_body["total_items"], 3);
        assert_eq!(mcp_agg_body["rows"][0]["count"], 3);
        assert_eq!(mcp_agg_body["rows"][0]["error_count"], 1);

        // 3. DuckDB 4-view SQL (`kura_spans`, `kura_traces`, `kura_threads`, `kura_annotations`)
        //    + valid Parquet from `export_annotations_parquet()`!
        let view_sql = engine
            .duckdb_view_sql("http", "http://127.0.0.1:18095", "kura_spans").await
            .unwrap();
        assert!(view_sql.contains("CREATE OR REPLACE VIEW \"kura_spans\" AS"));
        assert!(view_sql.contains("CREATE OR REPLACE VIEW \"kura_traces\" AS"));
        assert!(view_sql.contains("CREATE OR REPLACE VIEW \"kura_threads\" AS"));
        assert!(view_sql.contains("WHERE thread_id <> ''"));
        assert!(view_sql.contains("CREATE OR REPLACE VIEW \"kura_annotations\" AS"));
        assert!(view_sql.contains("http://127.0.0.1:18095/v1/annotations.parquet"));
        assert!(engine
            .duckdb_view_sql("http", "http://127.0.0.1:18095", "1bad").await
            .is_err());

        let ann_pq = engine.export_annotations_parquet().await.unwrap();
        assert!(ann_pq.starts_with(b"PAR1") && ann_pq.ends_with(b"PAR1"));

        // 4. Legacy v1 `.kannot` (`KRAN\x00\x01\x00\x00` inside zstd frame) backward-compatibility check!
        #[derive(serde::Serialize)]
        struct LegacyV1<'a> {
            id: &'a str,
            trace_id: &'a str,
            span_id: Option<&'a str>,
            key: &'a str,
            score: Option<f64>,
            label: Option<&'a str>,
            comment: Option<&'a str>,
            source: &'a str,
            created_at_ms: i64,
        }
        let legacy_raw = bincode::serialize(&vec![LegacyV1 {
            id: "01LEGACY",
            trace_id: "01TRACE",
            span_id: None,
            key: "old_score",
            score: Some(0.75),
            label: Some("ok"),
            comment: None,
            source: "legacy",
            created_at_ms: 1234,
        }])
        .unwrap();
        let mut framed_v1 = Vec::from(*b"KRAN\x00\x01\x00\x00");
        framed_v1.extend_from_slice(&legacy_raw);
        let v1_blob = zstd::bulk::compress(&framed_v1, 1).unwrap();
        let (decoded_v1, _) = decode_annotations_zstd(&v1_blob).unwrap();
        assert_eq!(decoded_v1.len(), 1);
        assert_eq!(decoded_v1[0].trace_id.as_deref(), Some("01TRACE"));
        assert_eq!(decoded_v1[0].thread_id, None);
        assert_eq!(decoded_v1[0].score, Some(0.75));

        // 5. Query concurrency guardrail: holding the single permit triggers `429 Too Many Requests`
        //    with `Retry-After: 1` and increments `query_rejected_429`!
        let held_permit = engine.query_sem.clone().acquire_owned().await.unwrap();
        let err = engine
            .aggregate(&AggregateRequest::default())
            .await
            .unwrap_err();
        assert!(matches!(err, KuraError::RateLimited(_)), "got: {err:?}");
        assert!(engine
            .render_metrics().await
            .contains("kura_query_rejected_429_total 1"));

        // Verify HTTP layer emits real 429 + Retry-After: 1!
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let http_eng = engine.clone();
        let srv_handle = tokio::spawn(async move {
            let sig_eng = http_eng.clone();
            let mut rx = sig_eng.tail_shutdown_tx.subscribe();
            let _ = axum::serve(listener, crate::server::router(http_eng))
                .with_graceful_shutdown(async move {
                    wait_shutdown(&mut rx).await;
                })
                .await;
        });
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        {
            let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
            let req_body = "{}";
            let raw_req = format!(
                "POST /v1/aggregate HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                req_body.len(),
                req_body
            );
            s.write_all(raw_req.as_bytes()).await.unwrap();
            let mut resp_buf = String::new();
            s.read_to_string(&mut resp_buf).await.unwrap();
            assert!(resp_buf.starts_with("HTTP/1.1 429"), "got: {resp_buf}");
            assert!(
                resp_buf.to_ascii_lowercase().contains("retry-after: 1"),
                "missing Retry-After header: {resp_buf}"
            );
        }
        drop(held_permit);

        // Verify HTTP HEAD + GET /v1/annotations.parquet works once permit is released!
        {
            let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
            s.write_all(b"HEAD /v1/annotations.parquet HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                .await
                .unwrap();
            let mut resp_buf = String::new();
            s.read_to_string(&mut resp_buf).await.unwrap();
            assert!(resp_buf.starts_with("HTTP/1.1 200"), "got: {resp_buf}");
            assert!(resp_buf.to_ascii_lowercase().contains("accept-ranges: bytes"));
        }

        // 6. Content retention with `keep_annotated: true` preserves `th-frustrated` via its
        //    thread-level annotation even though `tid_1b` itself has no trace-level annotation!
        let ret = engine
            .apply_retention(&RetentionRequest {
                retention_days: 14,
                keep_errors: false,
                keep_annotated: true,
            })
            .await
            .unwrap();
        assert_eq!(ret.spans_kept, 3); // tid_1a + tid_1b (thread-annotated!) + tid_2 (trace-annotated)
        assert_eq!(engine.query_trace(tid_1b).await.unwrap().len(), 1);

        // 7. GDPR delete by `thread_id: "th-frustrated"` removes BOTH its traces AND its thread annotation!
        let del = engine
            .delete_data(&DeleteRequest {
                thread_id: Some("th-frustrated".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(del.spans_deleted, 2);
        assert_eq!(del.annotations_deleted, 2); // thread annotation + tid_1a trace annotation!
        assert!(engine
            .list_annotations(None, Some("th-frustrated"), None)
            .await
            .unwrap()
            .is_empty());

        engine.begin_shutdown();
        let _ = tokio::time::timeout(Duration::from_secs(5), srv_handle).await;
        engine.shutdown().await;
    }

    #[tokio::test]
    async fn wave7_review_regressions_layout_invariance_gdpr_survivors_scope_auth_and_if_match() {
        use crate::model::{
            AggregateGrain, AggregateRequest, AnnotationInput, DeleteRequest, SpanId,
            ThreadPatternQuery,
        };
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let mut cfg = Config::default();
        cfg.auto_compact_wal_runs = 0;
        let engine = Arc::new(Kura::open_in_memory(cfg).await.unwrap());

        // 1. Run-layout invariance for windowed `traces` and `threads` aggregates (Fable H1, M3; Sol M3):
        //    Root span in Run 1 (t=1_000, cost=1.0), child span in Run 2 (t=100_000, cost=0.5).
        let tid_split = TraceId(ulid::Ulid::new().0);
        let root_sid = SpanId(ulid::Ulid::new().0);
        let child_sid = SpanId(ulid::Ulid::new().0);

        let mut s_root = make_span(tid_split.0, root_sid.0, "th-split", 0, "root-agent", "ok", 1_000, "start");
        s_root.end_time_ms = 2_000;
        s_root.cost_usd = 1.0;
        let mut s_child = make_span(tid_split.0, child_sid.0, "th-split", 0, "child-agent", "ok", 100_000, "work");
        s_child.parent_span_id = Some(root_sid);
        s_child.end_time_ms = 101_000;
        s_child.cost_usd = 0.5;

        engine
            .ingest(SpanBatch {
                batch_id: Some("w7r-1".into()),
                spans: vec![s_root],
            })
            .await
            .unwrap();
        engine
            .ingest(SpanBatch {
                batch_id: Some("w7r-2".into()),
                spans: vec![s_child],
            })
            .await
            .unwrap();

        let trace_win_req = AggregateRequest {
            q: Some("agent:child-agent".into()),
            window_start_ms: Some(50_000),
            window_end_ms: None,
            grain: AggregateGrain::Traces,
            bucket: None,
            group_by: vec!["agent".into()],
            score_keys: Vec::new(),
            attr_metrics: Vec::new(),
            sort_by: None,
            limit: 10,
        };
        let before_compact = engine.aggregate(&trace_win_req).await.unwrap();
        assert_eq!(before_compact.rows.len(), 1);
        assert_eq!(
            before_compact.rows[0].group.get("agent").map(String::as_str),
            Some("root-agent")
        );
        assert!((before_compact.rows[0].sum_cost_usd - 1.5).abs() < 1e-6);
        assert_eq!(before_compact.rows[0].p50_duration_ms, 100_000);

        engine.compact_all().await.unwrap();
        let after_compact = engine.aggregate(&trace_win_req).await.unwrap();
        assert_eq!(before_compact.rows.len(), after_compact.rows.len());
        assert_eq!(before_compact.rows[0].group, after_compact.rows[0].group);
        assert!((before_compact.rows[0].sum_cost_usd - after_compact.rows[0].sum_cost_usd).abs() < 1e-6);
        assert_eq!(
            before_compact.rows[0].p50_duration_ms,
            after_compact.rows[0].p50_duration_ms
        );

        // Reversed window bounds must return 400 InvalidInput!
        assert!(engine
            .aggregate(&AggregateRequest {
                window_start_ms: Some(200_000),
                window_end_ms: Some(100_000),
                ..Default::default()
            })
            .await
            .is_err());

        // 2. Scope specificity (Fable H4): annotation with BOTH `trace_id` and `thread_id`
        //    must NOT leak onto a second unrelated trace in the same thread!
        let tid_other = TraceId(ulid::Ulid::new().0);
        let mut s_other = make_span(tid_other.0, 71_001, "th-split", 1, "root-agent", "ok", 200_000, "second trace");
        s_other.end_time_ms = 200_500;
        engine
            .ingest(SpanBatch {
                batch_id: Some("w7r-3".into()),
                spans: vec![s_other],
            })
            .await
            .unwrap();
        engine
            .add_annotations(vec![AnnotationInput {
                trace_id: Some(tid_split.to_ulid_string()),
                span_id: None,
                thread_id: Some("th-split".into()),
                key: "category".into(),
                score: Some(1.0),
                label: Some("billing:refund".into()),
                comment: None,
                source: "judge".into(),
                idempotency_key: None,
            }])
            .await
            .unwrap();
        // Quoted colon value matches ONLY tid_split's 2 spans (NOT tid_other's span!).
        let q_colon = engine
            .search(&SearchRequest {
                q: "label.category:\"billing:refund\"".into(),
                limit: 10,
                count: SearchCountMode::Exact,
                group_by: None,
                return_mode: SearchReturnMode::Spans,
            })
            .await
            .unwrap();
        assert_eq!(q_colon.total_matches, 2);
        // Bare trailing colon returns 400 InvalidInput (Fable M8).
        assert!(engine
            .search(&SearchRequest {
                q: "label.category:".into(),
                limit: 10,
                count: SearchCountMode::Exact,
                group_by: None,
                return_mode: SearchReturnMode::Spans,
            })
            .await
            .is_err());

        // 3. `avg_scores` at `grain=spans` deduplicates trace-level scores (Fable M2):
        //    tid_split has 2 spans with score 1.0; tid_other has 1 span with score 0.0 -> mean MUST be 0.5!
        engine
            .add_annotations(vec![AnnotationInput {
                trace_id: Some(tid_other.to_ulid_string()),
                span_id: None,
                thread_id: None,
                key: "category".into(),
                score: Some(0.0),
                label: None,
                comment: None,
                source: "judge".into(),
                idempotency_key: None,
            }])
            .await
            .unwrap();
        let dedup_agg = engine
            .aggregate(&AggregateRequest {
                grain: AggregateGrain::Spans,
                score_keys: vec!["category".into()],
                ..Default::default()
            })
            .await
            .unwrap();
        assert!((dedup_agg.rows[0].avg_scores["category"] - 0.5).abs() < 1e-6);

        // 4. `POST /v1/threads/query` without `score_filter` still returns attached annotations (Fable L1)!
        let th_q = engine
            .query_threads(&ThreadPatternQuery::default())
            .await
            .unwrap();
        assert!(!th_q.hits[0].annotations.is_empty());

        // 5. Batch `idempotency_key` mismatch rejected (Fable H3, Sol M5)!
        assert!(engine
            .add_annotations(vec![
                AnnotationInput {
                    trace_id: Some(tid_split.to_ulid_string()),
                    span_id: None,
                    thread_id: None,
                    key: "k1".into(),
                    score: Some(1.0),
                    label: None,
                    comment: None,
                    source: "s".into(),
                    idempotency_key: Some("key-a".into()),
                },
                AnnotationInput {
                    trace_id: Some(tid_other.to_ulid_string()),
                    span_id: None,
                    thread_id: None,
                    key: "k1".into(),
                    score: Some(0.5),
                    label: None,
                    comment: None,
                    source: "s".into(),
                    idempotency_key: Some("key-b".into()),
                },
            ])
            .await
            .is_err());

        // 6. Partial GDPR delete across 2 runs must NEVER delete a surviving thread's annotation (Sol H1, Fable H2)!
        let tid_gdpr_a = TraceId(ulid::Ulid::new().0);
        let tid_gdpr_b1 = TraceId(ulid::Ulid::new().0);
        let tid_gdpr_b2 = TraceId(ulid::Ulid::new().0);
        let mut s_ga = make_span(tid_gdpr_a.0, 72_001, "th-A", 0, "bot", "ok", 300_000, "a");
        s_ga.attributes_json = r#"{"user":{"id":"alice"}}"#.into();
        let s_gb1 = make_span(tid_gdpr_b1.0, 72_002, "th-B", 0, "bot", "ok", 300_100, "b keep");
        let mut s_gb2 = make_span(tid_gdpr_b2.0, 72_003, "th-B", 1, "bot", "ok", 300_200, "b del");
        s_gb2.attributes_json = r#"{"user":{"id":"alice"}}"#.into();
        // Run 1: th-A (deleted) + th-B (kept); Run 2: th-B (deleted).
        engine
            .ingest(SpanBatch {
                batch_id: Some("w7r-gdpr-1".into()),
                spans: vec![s_ga, s_gb1],
            })
            .await
            .unwrap();
        engine
            .ingest(SpanBatch {
                batch_id: Some("w7r-gdpr-2".into()),
                spans: vec![s_gb2],
            })
            .await
            .unwrap();
        engine
            .add_annotations(vec![AnnotationInput {
                trace_id: None,
                span_id: None,
                thread_id: Some("th-B".into()),
                key: "keep_me".into(),
                score: Some(0.9),
                label: Some("alive".into()),
                comment: None,
                source: "swarm".into(),
                idempotency_key: None,
            }])
            .await
            .unwrap();
        let del = engine
            .delete_data(&DeleteRequest {
                attr_path: Some("user.id".into()),
                attr_value: Some("alice".into()),
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(del.spans_deleted, 2);
        // th-B still has 1 live span -> its thread annotation MUST survive!
        let b_anns = engine
            .list_annotations(None, Some("th-B"), None)
            .await
            .unwrap();
        assert_eq!(b_anns.len(), 1);
        assert_eq!(b_anns[0].key, "keep_me");

        // 7. Non-loopback auth rejects unauthenticated Wave 7 endpoints with 401 (Sol H5),
        //    and `GET /v1/annotations.parquet` returns 412 on stale `If-Match` (Sol M1)!
        let nl_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let nl_addr = nl_listener.local_addr().unwrap();
        let nl_eng = engine.clone();
        let nl_srv = tokio::spawn(async move {
            let mut rx = nl_eng.tail_shutdown_tx.subscribe();
            let _ = axum::serve(nl_listener, crate::server::router_with_loopback(nl_eng, false))
                .with_graceful_shutdown(async move {
                    wait_shutdown(&mut rx).await;
                })
                .await;
        });
        for raw_req in [
            "POST /v1/aggregate HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}",
            "GET /v1/annotations HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
            "GET /v1/annotations.parquet HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
            "POST /v1/annotations HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n[]",
        ] {
            let mut s = tokio::net::TcpStream::connect(nl_addr).await.unwrap();
            s.write_all(raw_req.as_bytes()).await.unwrap();
            let mut resp_buf = String::new();
            s.read_to_string(&mut resp_buf).await.unwrap();
            assert!(resp_buf.starts_with("HTTP/1.1 401"), "expected 401, got: {resp_buf}");
        }

        let lo_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let lo_addr = lo_listener.local_addr().unwrap();
        let lo_eng = engine.clone();
        let lo_srv = tokio::spawn(async move {
            let mut rx = lo_eng.tail_shutdown_tx.subscribe();
            let _ = axum::serve(lo_listener, crate::server::router(lo_eng))
                .with_graceful_shutdown(async move {
                    wait_shutdown(&mut rx).await;
                })
                .await;
        });
        {
            let mut s = tokio::net::TcpStream::connect(lo_addr).await.unwrap();
            s.write_all(
                b"GET /v1/annotations.parquet HTTP/1.1\r\nHost: localhost\r\nIf-Match: \"stale-etag\"\r\nConnection: close\r\n\r\n",
            )
            .await
            .unwrap();
            let mut resp_buf = String::new();
            s.read_to_string(&mut resp_buf).await.unwrap();
            assert!(resp_buf.starts_with("HTTP/1.1 412"), "expected 412, got: {resp_buf}");
        }

        engine.begin_shutdown();
        let _ = tokio::time::timeout(Duration::from_secs(5), nl_srv).await;
        let _ = tokio::time::timeout(Duration::from_secs(5), lo_srv).await;
        engine.shutdown().await;
    }
}
