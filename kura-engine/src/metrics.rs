//! Lightweight, zero-dependency Prometheus metrics for Kura.

use std::sync::atomic::{AtomicU64, Ordering};

use crate::engine::EngineStats;

#[derive(Default)]
pub(crate) struct Metrics {
    pub ingest_batches: AtomicU64,
    pub ingest_spans: AtomicU64,
    pub ingest_errors: AtomicU64,
    pub compactions: AtomicU64,
    pub compacted_rows: AtomicU64,

    pub q_trace_count: AtomicU64,
    pub q_trace_us_sum: AtomicU64,
    pub q_thread_count: AtomicU64,
    pub q_thread_us_sum: AtomicU64,
    pub q_filter_count: AtomicU64,
    pub q_filter_us_sum: AtomicU64,
    pub q_fts_count: AtomicU64,
    pub q_fts_us_sum: AtomicU64,
    pub q_threads_list_count: AtomicU64,
    pub q_search_spans_count: AtomicU64,
    pub q_aggregate_count: AtomicU64,
    pub query_rejected_429: AtomicU64,
    pub query_timeouts: AtomicU64,

    pub cache_ram_hits: AtomicU64,
    pub cache_decoded_hits: AtomicU64,
    pub cache_nvme_hits: AtomicU64,
    pub s3_range_gets: AtomicU64,
    pub s3_range_bytes: AtomicU64,
    /// `409 Conflict` answers to conditional PUTs that `RunIo` retried (store.rs `retry_conflicts`).
    pub s3_put_conflicts: AtomicU64,
}

impl Metrics {
    pub(crate) fn inc_ram_hit(&self) {
        self.cache_ram_hits.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn inc_decoded_hit(&self) {
        self.cache_decoded_hits.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn inc_nvme_hit(&self) {
        self.cache_nvme_hits.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn inc_put_conflict(&self) {
        self.s3_put_conflicts.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_s3_range(&self, bytes: u64) {
        self.s3_range_gets.fetch_add(1, Ordering::Relaxed);
        self.s3_range_bytes.fetch_add(bytes, Ordering::Relaxed);
    }

    pub(crate) fn render_prometheus(&self, stats: &EngineStats, fenced_out: bool, read_only: bool) -> String {
        let g = |a: &AtomicU64| a.load(Ordering::Relaxed);
        let mut s = String::with_capacity(2048);
        s.push_str("# HELP kura_ingest_batches_total Total span batches committed to S3.\n");
        s.push_str("# TYPE kura_ingest_batches_total counter\n");
        s.push_str(&format!("kura_ingest_batches_total {}\n", g(&self.ingest_batches)));
        s.push_str("# HELP kura_ingest_spans_total Total spans committed to S3.\n");
        s.push_str("# TYPE kura_ingest_spans_total counter\n");
        s.push_str(&format!("kura_ingest_spans_total {}\n", g(&self.ingest_spans)));
        s.push_str("# HELP kura_ingest_errors_total Total failed ingest attempts.\n");
        s.push_str("# TYPE kura_ingest_errors_total counter\n");
        s.push_str(&format!("kura_ingest_errors_total {}\n", g(&self.ingest_errors)));

        s.push_str("# HELP kura_compactions_total Total bounded compaction batches published.\n");
        s.push_str("# TYPE kura_compactions_total counter\n");
        s.push_str(&format!("kura_compactions_total {}\n", g(&self.compactions)));
        s.push_str("# HELP kura_compacted_rows_total Total rows compacted.\n");
        s.push_str("# TYPE kura_compacted_rows_total counter\n");
        s.push_str(&format!("kura_compacted_rows_total {}\n", g(&self.compacted_rows)));

        s.push_str("# HELP kura_queries_total Total queries executed by type.\n");
        s.push_str("# TYPE kura_queries_total counter\n");
        s.push_str(&format!("kura_queries_total{{query=\"trace\"}} {}\n", g(&self.q_trace_count)));
        s.push_str(&format!("kura_queries_total{{query=\"thread\"}} {}\n", g(&self.q_thread_count)));
        s.push_str(&format!("kura_queries_total{{query=\"filter\"}} {}\n", g(&self.q_filter_count)));
        s.push_str(&format!("kura_queries_total{{query=\"fts\"}} {}\n", g(&self.q_fts_count)));
        s.push_str(&format!("kura_queries_total{{query=\"threads_list\"}} {}\n", g(&self.q_threads_list_count)));
        s.push_str(&format!("kura_queries_total{{query=\"search_spans\"}} {}\n", g(&self.q_search_spans_count)));
        s.push_str(&format!("kura_queries_total{{query=\"aggregate\"}} {}\n", g(&self.q_aggregate_count)));
        s.push_str("# HELP kura_query_rejected_429_total Read queries rejected by query_sem concurrency limit.\n");
        s.push_str("# TYPE kura_query_rejected_429_total counter\n");
        s.push_str(&format!("kura_query_rejected_429_total {}\n", g(&self.query_rejected_429)));
        s.push_str("# HELP kura_query_timeouts_total Read queries aborted by query timeout.\n");
        s.push_str("# TYPE kura_query_timeouts_total counter\n");
        s.push_str(&format!("kura_query_timeouts_total {}\n", g(&self.query_timeouts)));

        s.push_str("# HELP kura_query_duration_seconds_sum Cumulative query latency in seconds.\n");
        s.push_str("# TYPE kura_query_duration_seconds_sum counter\n");
        s.push_str(&format!("kura_query_duration_seconds_sum{{query=\"trace\"}} {:.6}\n", g(&self.q_trace_us_sum) as f64 / 1e6));
        s.push_str(&format!("kura_query_duration_seconds_sum{{query=\"thread\"}} {:.6}\n", g(&self.q_thread_us_sum) as f64 / 1e6));
        s.push_str(&format!("kura_query_duration_seconds_sum{{query=\"filter\"}} {:.6}\n", g(&self.q_filter_us_sum) as f64 / 1e6));
        s.push_str(&format!("kura_query_duration_seconds_sum{{query=\"fts\"}} {:.6}\n", g(&self.q_fts_us_sum) as f64 / 1e6));

        s.push_str("# HELP kura_cache_hits_total Range and decoded sidecar cache hits by tier.\n");
        s.push_str("# TYPE kura_cache_hits_total counter\n");
        s.push_str(&format!("kura_cache_hits_total{{tier=\"decoded\"}} {}\n", g(&self.cache_decoded_hits)));
        s.push_str(&format!("kura_cache_hits_total{{tier=\"ram\"}} {}\n", g(&self.cache_ram_hits)));
        s.push_str(&format!("kura_cache_hits_total{{tier=\"nvme\"}} {}\n", g(&self.cache_nvme_hits)));

        s.push_str("# HELP kura_s3_range_gets_total Total S3 range GETs issued on cache misses.\n");
        s.push_str("# TYPE kura_s3_range_gets_total counter\n");
        s.push_str(&format!("kura_s3_range_gets_total {}\n", g(&self.s3_range_gets)));
        s.push_str("# HELP kura_s3_range_bytes_total Total S3 bytes fetched on cache misses.\n");
        s.push_str("# TYPE kura_s3_range_bytes_total counter\n");
        s.push_str(&format!("kura_s3_range_bytes_total {}\n", g(&self.s3_range_bytes)));
        s.push_str("# HELP kura_s3_put_conflicts_total 409 Conflict answers to conditional PUTs (retried in place).\n");
        s.push_str("# TYPE kura_s3_put_conflicts_total counter\n");
        s.push_str(&format!("kura_s3_put_conflicts_total {}\n", g(&self.s3_put_conflicts)));

        s.push_str("# HELP kura_live_runs Current live runs in CURRENT manifest.\n");
        s.push_str("# TYPE kura_live_runs gauge\n");
        s.push_str(&format!("kura_live_runs {}\n", stats.live_runs));
        s.push_str(&format!("kura_wal_runs {}\n", stats.wal_runs));
        s.push_str(&format!("kura_compacted_runs {}\n", stats.compacted_runs));
        s.push_str(&format!("kura_total_rows {}\n", stats.total_rows));
        s.push_str(&format!("kura_storage_bytes {}\n", stats.total_object_bytes));
        s.push_str(&format!("kura_ram_cache_bytes {}\n", stats.cache_weighted_bytes));
        s.push_str(&format!("kura_disk_cache_bytes {}\n", stats.disk_cache_bytes));
        s.push_str(&format!("kura_manifest_generation {}\n", stats.generation));
        s.push_str(&format!("kura_fenced_out {}\n", if fenced_out { 1 } else { 0 }));
        s.push_str(&format!("kura_read_only {}\n", if read_only { 1 } else { 0 }));
        s
    }
}
