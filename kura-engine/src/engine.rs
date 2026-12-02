//! `Kura` engine handle coordinating ingest, compaction, recovery, and pinned queries.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex, Notify};

use crate::catalog::{Catalog, WalPublishError, WalPublishResult};
use crate::model::{
    AgentCount, CommitReceipt, KuraError, MetadataFilter, MetadataRow, Result, SearchSpansResponse,
    Span, SpanBatch, ThreadId, ThreadSummary, TraceId, TraceSpan,
};
use crate::query::{
    execute_filter_query, execute_fts_count_by_agent, execute_fts_search_spans,
    execute_list_threads, execute_thread_detail_query, execute_thread_query,
    execute_trace_detail_query, execute_trace_query,
};
use crate::run::{
    admit_built_run_to_cache, build_run, read_all_run_spans_uncached, RunKind, RunRef,
};
use crate::store::{PutOutcome, RunIo, S3Config};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Config {
    pub s3: S3Config,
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
}

impl Default for Config {
    fn default() -> Self {
        Self {
            s3: S3Config::default(),
            cache_max_bytes: 512 * 1024 * 1024,
            disk_cache_dir: None,
            disk_cache_max_bytes: 2 * 1024 * 1024 * 1024,
            wal_zstd_level: 3,
            compact_zstd_level: 6,
            compact_batch_max_rows: 55_000,
            max_spans_per_compacted_run: 60_000,
            auto_compact_wal_runs: 8,
            auto_compact_wal_rows: 25_000,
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

pub struct Kura {
    io: Arc<RunIo>,
    catalog: Arc<Catalog>,
    compact_lock: Arc<Mutex<()>>,
    compact_notify: Arc<Notify>,
    shutdown: Arc<AtomicBool>,
    cfg: Config,
}

impl Drop for Kura {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Release);
        self.compact_notify.notify_one();
    }
}

impl Kura {
    /// Open Kura against S3, recovering and fencing `CURRENT` without preloading sidecars.
    pub async fn open(cfg: Config) -> Result<Self> {
        let io = Arc::new(RunIo::s3(
            &cfg.s3,
            cfg.cache_max_bytes,
            cfg.disk_cache_dir.clone(),
            cfg.disk_cache_max_bytes,
        )?);
        let catalog = Arc::new(Catalog::open(io.clone()).await?);
        Ok(Self::from_parts(io, catalog, cfg))
    }

    /// In-memory constructor for fast deterministic unit tests.
    pub async fn open_in_memory(cfg: Config) -> Result<Self> {
        let io = Arc::new(RunIo::in_memory(
            &cfg.s3.prefix,
            cfg.cache_max_bytes,
            cfg.disk_cache_dir.clone(),
            cfg.disk_cache_max_bytes,
        )?);
        let catalog = Arc::new(Catalog::open(io.clone()).await?);
        Ok(Self::from_parts(io, catalog, cfg))
    }

    fn from_parts(io: Arc<RunIo>, catalog: Arc<Catalog>, cfg: Config) -> Self {
        let compact_lock = Arc::new(Mutex::new(()));
        let compact_notify = Arc::new(Notify::new());
        let shutdown = Arc::new(AtomicBool::new(false));

        if cfg.auto_compact_wal_runs > 0 {
            let bg_io = io.clone();
            let bg_cat = catalog.clone();
            let bg_lock = compact_lock.clone();
            let bg_notify = compact_notify.clone();
            let bg_stop = shutdown.clone();
            let bg_cfg = cfg.clone();
            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = bg_notify.notified() => {}
                        _ = tokio::time::sleep(Duration::from_secs(5)) => {}
                    }
                    if bg_stop.load(Ordering::Acquire) || bg_cat.is_fenced_out() {
                        break;
                    }
                    loop {
                        if bg_stop.load(Ordering::Acquire) || bg_cat.is_fenced_out() {
                            break;
                        }
                        match compact_one_batch(&bg_io, &bg_cat, &bg_lock, &bg_cfg, false).await {
                            Ok(Some(_)) => continue,
                            Ok(None) => break,
                            Err(e) => {
                                tracing::warn!(error = %e, "background compaction batch failed; will retry");
                                break;
                            }
                        }
                    }
                }
            });
        }

        Self {
            io,
            catalog,
            compact_lock,
            compact_notify,
            shutdown,
            cfg,
        }
    }

    /// True if another writer has fenced this process out on S3 `CURRENT`.
    pub fn is_fenced_out(&self) -> bool {
        self.catalog.is_fenced_out()
    }

    /// Durable, atomic ingest of one span batch.
    /// Runs upload + CAS commit on a spawned task so an HTTP client disconnect cannot cancel
    /// an in-flight S3 publication or leak inconsistent in-memory state.
    pub async fn ingest(&self, batch: SpanBatch) -> Result<CommitReceipt> {
        if batch.spans.is_empty() {
            let snap = self.catalog.pin();
            return Ok(CommitReceipt {
                run_id: String::new(),
                generation: snap.generation,
                spans_accepted: 0,
                object_bytes: 0,
            });
        }

        let digest_hex = batch_digest_hex(&batch.spans)?;
        if let Some(ref bid) = batch.batch_id {
            if let Some(existing) = self.catalog.check_receipt(bid, &digest_hex)? {
                return Ok(existing);
            }
        }

        let io = self.io.clone();
        let catalog = self.catalog.clone();
        let compact_notify = self.compact_notify.clone();
        let auto_wal_runs = self.cfg.auto_compact_wal_runs;
        let auto_wal_rows = self.cfg.auto_compact_wal_rows;
        let wal_level = self.cfg.wal_zstd_level;
        let spans = batch.spans;
        let batch_id = batch.batch_id;

        tokio::spawn(async move {
            let io_for_key = io.clone();
            let built = tokio::task::spawn_blocking(move || {
                build_run(
                    spans,
                    RunKind::Wal,
                    |id| io_for_key.prefixed_key(&format!("runs/{id}.krun")),
                    wal_level,
                )
            })
            .await
            .map_err(|e| KuraError::Internal(format!("wal build join: {e}")))??;

            // 1. Upload immutable WAL object via conditional create (`If-None-Match: *`).
            // Since the run ID is a fresh ULID, `PreconditionFailed` on retry means our first
            // attempt already landed on S3.
            match io
                .put_if_absent(&built.run_ref.object_key, built.object_bytes.clone())
                .await?
            {
                PutOutcome::Stored { .. } | PutOutcome::PreconditionFailed => {}
            }

            // 2. Atomically publish into CURRENT via If-Match CAS & install new ArcSwap view.
            // Only delete the uploaded WAL object if S3 confirmed it is unreferenced.
            let res = catalog
                .publish_wal(built.run_ref.clone(), batch_id, digest_hex)
                .await;
            let outcome = match res {
                Ok(WalPublishResult {
                    receipt,
                    used_uploaded_run,
                }) => {
                    if used_uploaded_run {
                        admit_built_run_to_cache(&io, &built);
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
                    io.delete_best_effort(&built.run_ref.object_key).await;
                    Err(e)
                }
                Err(WalPublishError::Uncertain(e)) => Err(e),
            };
            catalog.reclaim_drained_retired().await;
            outcome
        })
        .await
        .map_err(|e| KuraError::Internal(format!("ingest task join: {e}")))?
    }

    /// Drain all uncompacted WAL runs (and coalesce fragmented small compacted runs) in bounded-RAM
    /// batches of at most `compact_batch_max_rows` spans per step.
    /// Already-full compacted runs are never rewritten, keeping RSS bounded even at 1M+ spans.
    pub async fn compact_all(&self) -> Result<CompactReport> {
        let io = self.io.clone();
        let catalog = self.catalog.clone();
        let compact_lock = self.compact_lock.clone();
        let cfg = self.cfg.clone();

        tokio::spawn(async move {
            let started = Instant::now();
            let mut total_runs_compacted = 0usize;
            let mut total_rows_compacted = 0usize;

            while let Some((runs_in, rows_in)) =
                compact_one_batch(&io, &catalog, &compact_lock, &cfg, true).await?
            {
                total_runs_compacted += runs_in;
                total_rows_compacted += rows_in;
            }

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
        let snap = self.catalog.pin();
        execute_trace_query(&self.io, &snap, trace_id).await
    }

    pub async fn query_thread(&self, thread_id: &ThreadId) -> Result<Vec<TraceSpan>> {
        let snap = self.catalog.pin();
        execute_thread_query(&self.io, &snap, thread_id).await
    }

    pub async fn query_filter(&self, filter: &MetadataFilter) -> Result<Vec<MetadataRow>> {
        let snap = self.catalog.pin();
        execute_filter_query(&self.io, &snap, filter).await
    }

    pub async fn query_fts_count_by_agent(&self, needle: &str) -> Result<Vec<AgentCount>> {
        let snap = self.catalog.pin();
        execute_fts_count_by_agent(&self.io, &snap, needle).await
    }

    pub async fn query_trace_detail(&self, trace_id: TraceId) -> Result<Vec<Span>> {
        let snap = self.catalog.pin();
        execute_trace_detail_query(&self.io, &snap, trace_id).await
    }

    pub async fn query_thread_detail(&self, thread_id: &ThreadId) -> Result<Vec<Span>> {
        let snap = self.catalog.pin();
        execute_thread_detail_query(&self.io, &snap, thread_id).await
    }

    pub async fn list_threads(
        &self,
        limit: usize,
        agent_filter: Option<&str>,
        status_filter: Option<&str>,
    ) -> Result<Vec<ThreadSummary>> {
        let snap = self.catalog.pin();
        execute_list_threads(&self.io, &snap, limit, agent_filter, status_filter).await
    }

    pub async fn search_spans(&self, needle: &str, limit: usize) -> Result<SearchSpansResponse> {
        let snap = self.catalog.pin();
        execute_fts_search_spans(&self.io, &snap, needle, limit).await
    }

    pub fn stats(&self) -> EngineStats {
        let snap = self.catalog.pin();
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
            total_rows: snap.live_runs.iter().map(|r| r.row_count as u64).sum(),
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
    } else if force_drain {
        // Coalesce fragmented small compacted runs whose sum fits within one bounded batch.
        let mut small: Vec<RunRef> = compacted_runs
            .into_iter()
            .filter(|r| (r.row_count as usize) < (max_batch_rows * 3) / 4)
            .collect();
        small.sort_by_key(|r| r.row_count);
        if small.len() >= 2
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
    let mut all_spans: Vec<Span> = Vec::with_capacity(acc_rows);
    for run in &input_runs {
        let mut spans = read_all_run_spans_uncached(io, run).await?;
        all_spans.append(&mut spans);
    }
    let total_rows = all_spans.len();

    let io_for_key = io.clone();
    let zstd_level = cfg.compact_zstd_level;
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
            let built = build_run(
                remaining,
                RunKind::Compacted,
                |id| io_for_key.prefixed_key(&format!("runs/{id}.krun")),
                zstd_level,
            )?;
            outputs.push(built);
            remaining = tail;
        }
        Ok::<_, KuraError>(outputs)
    })
    .await
    .map_err(|e| KuraError::Internal(format!("compact build join: {e}")))??;

    let mut uploaded_refs = Vec::with_capacity(built_runs.len());
    for built in &built_runs {
        match io
            .put_if_absent(&built.run_ref.object_key, built.object_bytes.clone())
            .await
        {
            Ok(PutOutcome::Stored { .. } | PutOutcome::PreconditionFailed) => {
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
    catalog.reclaim_drained_retired().await;
    Ok(Some((input_ids.len(), total_rows)))
}

fn batch_digest_hex(spans: &[Span]) -> Result<String> {
    let encoded = bincode::serialize(spans)
        .map_err(|e| KuraError::Internal(format!("batch digest encode: {e}")))?;
    Ok(blake3::hash(&encoded).to_hex().to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::SpanId;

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
        let engine = Kura::open_in_memory(Config::default()).await.unwrap();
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
        assert!(engine1.stats().disk_cache_entries > 0);
        drop(engine1);

        // Reopen a brand-new engine (empty RAM cache!) against the same S3 store + NVMe directory.
        let io2 = Arc::new(
            RunIo::with_shared_store(
                shared_store,
                &cfg.s3.prefix,
                cfg.cache_max_bytes,
                cfg.disk_cache_dir.clone(),
                cfg.disk_cache_max_bytes,
            )
            .unwrap(),
        );
        let cat2 = Arc::new(Catalog::open(io2.clone()).await.unwrap());
        let engine2 = Kura::from_parts(io2, cat2, cfg);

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
            if engine.stats().compacted_runs > 0 {
                saw_compacted = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(saw_compacted, "background compactor never ran automatically");

        // Drain any tail WALs via compact_all; verify bounded run sizes (~3 compacted runs).
        engine.compact_all().await.unwrap();
        let st = engine.stats();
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
}
