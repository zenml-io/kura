//! `Kura` engine handle coordinating ingest, compaction, recovery, and pinned queries.

use std::sync::Arc;
use std::time::Instant;

use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use crate::catalog::Catalog;
use crate::model::{
    AgentCount, CommitReceipt, KuraError, MetadataFilter, MetadataRow, Result, Span, SpanBatch,
    ThreadId, TraceId,
};
use crate::query::{
    execute_filter_query, execute_fts_count_by_agent, execute_thread_query, execute_trace_query,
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
    /// Zstd compression level for WAL runs (default 3 — fast ingest freshness).
    pub wal_zstd_level: i32,
    /// Zstd compression level for compacted runs (default 6 — tight S3 footprint).
    pub compact_zstd_level: i32,
    /// Max spans per compacted run before splitting on thread boundaries (default 100,000).
    pub max_spans_per_compacted_run: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            s3: S3Config::default(),
            cache_max_bytes: 512 * 1024 * 1024,
            wal_zstd_level: 3,
            compact_zstd_level: 6,
            max_spans_per_compacted_run: 100_000,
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
    pub total_rows: u64,
    pub total_object_bytes: u64,
    pub parquet_bytes: u64,
    pub routes_bytes: u64,
    pub filter_bytes: u64,
    pub fts_bytes: u64,
    pub cache_weighted_bytes: u64,
    pub cache_entries: u64,
}

pub struct Kura {
    io: Arc<RunIo>,
    catalog: Arc<Catalog>,
    compact_lock: Mutex<()>,
    cfg: Config,
}

impl Kura {
    /// Open Kura against S3, recovering and fencing `CURRENT` without preloading sidecars.
    pub async fn open(cfg: Config) -> Result<Self> {
        let io = Arc::new(RunIo::s3(&cfg.s3, cfg.cache_max_bytes)?);
        let catalog = Arc::new(Catalog::open(io.clone()).await?);
        Ok(Self {
            io,
            catalog,
            compact_lock: Mutex::new(()),
            cfg,
        })
    }

    /// In-memory constructor for fast deterministic unit tests.
    pub async fn open_in_memory(cfg: Config) -> Result<Self> {
        let io = Arc::new(RunIo::in_memory(&cfg.s3.prefix, cfg.cache_max_bytes));
        let catalog = Arc::new(Catalog::open(io.clone()).await?);
        Ok(Self {
            io,
            catalog,
            compact_lock: Mutex::new(()),
            cfg,
        })
    }

    /// Durable, atomic ingest of one span batch.
    /// Returns `Ok` ONLY after both the immutable WAL object AND `CURRENT` CAS succeed and
    /// the new snapshot is installed in-process.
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

        let digest_hex = batch_digest_hex(&batch.spans);
        if let Some(ref bid) = batch.batch_id {
            if let Some(existing) = self.catalog.check_receipt(bid, &digest_hex)? {
                return Ok(existing);
            }
        }

        let io_clone = self.io.clone();
        let wal_level = self.cfg.wal_zstd_level;
        let spans = batch.spans;
        let built = tokio::task::spawn_blocking(move || {
            build_run(
                spans,
                RunKind::Wal,
                |id| io_clone.prefixed_key(&format!("runs/{id}.krun")),
                wal_level,
            )
        })
        .await
        .map_err(|e| KuraError::Internal(format!("wal build join: {e}")))??;

        // 1. Upload immutable WAL object via conditional create (`If-None-Match: *`)
        match self
            .io
            .put_if_absent(&built.run_ref.object_key, built.object_bytes.clone())
            .await?
        {
            PutOutcome::Stored { .. } => {}
            PutOutcome::PreconditionFailed => {
                return Err(KuraError::StorageUnavailable(format!(
                    "unexpected key collision on {}",
                    built.run_ref.object_key
                )));
            }
        }

        // 2. Write-through cache admission so immediate freshness queries issue 0 S3 GETs
        admit_built_run_to_cache(&self.io, &built);

        // 3. Atomically publish into CURRENT via If-Match CAS & install new ArcSwap view
        let res = self
            .catalog
            .publish_wal(built.run_ref.clone(), batch.batch_id, digest_hex)
            .await;
        if res.is_err() {
            // Best-effort cleanup of unreferenced orphan WAL object
            self.io.delete_best_effort(&built.run_ref.object_key).await;
        }
        res
    }

    /// Compact all live runs into thread-sorted Zstd Parquet + split sidecar run(s),
    /// atomically swapping `CURRENT` and the in-process `ArcSwap` view BEFORE returning.
    pub async fn compact_all(&self) -> Result<CompactReport> {
        let _guard = self.compact_lock.lock().await;
        let started = Instant::now();
        let snap = self.catalog.pin();
        if snap.live_runs.is_empty() {
            return Ok(CompactReport {
                generation: snap.generation,
                runs_compacted: 0,
                rows_compacted: 0,
                output_runs: 0,
                total_object_bytes: 0,
                parquet_bytes: 0,
                routes_bytes: 0,
                filter_bytes: 0,
                fts_bytes: 0,
                elapsed_ms: 0,
            });
        }
        if snap.live_runs.len() == 1 && snap.live_runs[0].kind == RunKind::Compacted {
            let r = &snap.live_runs[0];
            return Ok(CompactReport {
                generation: snap.generation,
                runs_compacted: 0,
                rows_compacted: r.row_count as usize,
                output_runs: 1,
                total_object_bytes: r.object_bytes,
                parquet_bytes: r.parquet.len,
                routes_bytes: r.routes.len,
                filter_bytes: r.filter.len,
                fts_bytes: r.fts.len,
                elapsed_ms: 0,
            });
        }

        let input_runs: Vec<RunRef> = snap.live_runs.clone();
        let input_ids: Vec<String> = input_runs.iter().map(|r| r.id.clone()).collect();
        let mut all_spans: Vec<Span> = Vec::with_capacity(
            input_runs.iter().map(|r| r.row_count as usize).sum(),
        );
        for run in &input_runs {
            let mut spans = read_all_run_spans_uncached(&self.io, run).await?;
            all_spans.append(&mut spans);
        }
        let total_rows = all_spans.len();

        // Sort thread-major and split into bounded runs on thread boundaries
        let max_per_run = self.cfg.max_spans_per_compacted_run.max(1_000);
        let zstd_level = self.cfg.compact_zstd_level;
        let io_clone = self.io.clone();
        let built_runs = tokio::task::spawn_blocking(move || {
            all_spans.sort_by(|a, b| a.physical_sort_key().cmp(&b.physical_sort_key()));
            let mut outputs = Vec::new();
            let mut cursor = 0usize;
            while cursor < all_spans.len() {
                let mut end = (cursor + max_per_run).min(all_spans.len());
                // Never split a thread across compacted runs so Q(d) stays single-run!
                while end < all_spans.len()
                    && all_spans[end].thread_id == all_spans[end - 1].thread_id
                {
                    end += 1;
                }
                let slice_spans = all_spans[cursor..end].to_vec();
                let built = build_run(
                    slice_spans,
                    RunKind::Compacted,
                    |id| io_clone.prefixed_key(&format!("runs/{id}.krun")),
                    zstd_level,
                )?;
                outputs.push(built);
                cursor = end;
            }
            Ok::<_, KuraError>(outputs)
        })
        .await
        .map_err(|e| KuraError::Internal(format!("compact build join: {e}")))??;

        // Upload every new compacted run BEFORE touching CURRENT
        let mut uploaded_refs = Vec::with_capacity(built_runs.len());
        for built in &built_runs {
            match self
                .io
                .put_if_absent(&built.run_ref.object_key, built.object_bytes.clone())
                .await?
            {
                PutOutcome::Stored { .. } => uploaded_refs.push(built.run_ref.clone()),
                PutOutcome::PreconditionFailed => {
                    return Err(KuraError::StorageUnavailable(format!(
                        "unexpected collision uploading compacted run {}",
                        built.run_ref.object_key
                    )));
                }
            }
        }

        let total_object_bytes = uploaded_refs.iter().map(|r| r.object_bytes).sum();
        let parquet_bytes = uploaded_refs.iter().map(|r| r.parquet.len).sum();
        let routes_bytes = uploaded_refs.iter().map(|r| r.routes.len).sum();
        let filter_bytes = uploaded_refs.iter().map(|r| r.filter.len).sum();
        let fts_bytes = uploaded_refs.iter().map(|r| r.fts.len).sum();
        let output_runs = uploaded_refs.len();

        let (generation, retired_keys) = self
            .catalog
            .publish_compaction(&input_ids, uploaded_refs)
            .await?;

        // Best-effort reclaim retired WAL objects on S3
        for key in retired_keys {
            self.io.delete_best_effort(&key).await;
        }

        Ok(CompactReport {
            generation,
            runs_compacted: input_ids.len(),
            rows_compacted: total_rows,
            output_runs,
            total_object_bytes,
            parquet_bytes,
            routes_bytes,
            filter_bytes,
            fts_bytes,
            elapsed_ms: started.elapsed().as_millis() as u64,
        })
    }

    pub async fn query_trace(&self, trace_id: TraceId) -> Result<Vec<Span>> {
        let snap = self.catalog.pin();
        execute_trace_query(&self.io, &snap, trace_id).await
    }

    pub async fn query_thread(&self, thread_id: &ThreadId) -> Result<Vec<Span>> {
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

    pub fn stats(&self) -> EngineStats {
        let snap = self.catalog.pin();
        EngineStats {
            generation: snap.generation,
            live_runs: snap.live_runs.len(),
            total_rows: snap.live_runs.iter().map(|r| r.row_count as u64).sum(),
            total_object_bytes: snap.live_runs.iter().map(|r| r.object_bytes).sum(),
            parquet_bytes: snap.live_runs.iter().map(|r| r.parquet.len).sum(),
            routes_bytes: snap.live_runs.iter().map(|r| r.routes.len).sum(),
            filter_bytes: snap.live_runs.iter().map(|r| r.filter.len).sum(),
            fts_bytes: snap.live_runs.iter().map(|r| r.fts.len).sum(),
            cache_weighted_bytes: self.io.cache_weighted_bytes(),
            cache_entries: self.io.cache_entry_count(),
        }
    }
}

fn batch_digest_hex(spans: &[Span]) -> String {
    let mut hasher = blake3::Hasher::new();
    for s in spans {
        hasher.update(&s.trace_id.0.to_be_bytes());
        hasher.update(&s.span_id.0.to_be_bytes());
        hasher.update(&s.start_time_ms.to_be_bytes());
        hasher.update(s.name.as_bytes());
        if let Some(p) = &s.prompt {
            hasher.update(p.as_bytes());
        }
        if let Some(c) = &s.completion {
            hasher.update(c.as_bytes());
        }
        if let Some(t) = &s.tool_io_text {
            hasher.update(t.as_bytes());
        }
    }
    hasher.finalize().to_hex().to_string()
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
    }
}
