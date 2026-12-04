//! Per-ordinal lookups and small numeric helpers shared by `aggregate.rs` rollups.

use std::collections::BinaryHeap;

use crate::model::TraceId;
use crate::run::RoutesSidecar;

pub(crate) fn percentile_sorted(sorted: &[i64], q: f64) -> i64 {
    if sorted.is_empty() {
        return 0;
    }
    let idx = (((sorted.len() - 1) as f64) * q).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

pub(crate) fn build_ordinal_traces(routes: &RoutesSidecar, n_rows: usize) -> Vec<Option<TraceId>> {
    let mut out = vec![None; n_rows];
    for &(tid, ref intervals) in &routes.traces {
        for &(lo, hi) in intervals {
            let start = (lo as usize).min(n_rows);
            let end = (hi as usize).min(n_rows);
            for slot in &mut out[start..end] {
                *slot = Some(tid);
            }
        }
    }
    out
}

pub(crate) fn build_ordinal_threads<'a>(routes: &'a RoutesSidecar, n_rows: usize) -> Vec<&'a str> {
    let mut out = vec![""; n_rows];
    for (th, lo, hi) in &routes.threads {
        let start = (*lo as usize).min(n_rows);
        let end = (*hi as usize).min(n_rows);
        for slot in &mut out[start..end] {
            *slot = th.as_str();
        }
    }
    out
}

pub(crate) fn dict_val<'a>(dict: &'a [String], ids: &[u16], ord: usize) -> &'a str {
    ids.get(ord)
        .and_then(|&id| dict.get(id as usize))
        .map(String::as_str)
        .unwrap_or("")
}

pub(crate) fn dict_val_u32<'a>(dict: &'a [String], ids: &[u32], ord: usize) -> &'a str {
    ids.get(ord)
        .and_then(|&id| dict.get(id as usize))
        .map(String::as_str)
        .unwrap_or("")
}

/// Durations kept per group for p50/p95/p99 (the same cap as `attr_metrics` percentiles).
const MAX_DURATION_SAMPLES: usize = 4_096;

/// splitmix64 finalizer: spreads an entity hash so the bottom-k sample is uniform.
fn mix64(mut z: u64) -> u64 {
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

/// Percentile sample of one group's durations. Exact up to 4,096 values; above that it keeps the
/// 4,096 values whose entity (span, trace or thread) hashes lowest, the bottom-k rule of
/// `attr_metrics`. The kept set depends only on which `(entity, duration)` pairs the group holds,
/// never on the order rows arrive in, so compaction cannot move p50/p95/p99.
#[derive(Default)]
pub(crate) struct DurationSample {
    /// Max-heap of `(mixed key, duration)`: the top is the first to drop when a lower key arrives.
    heap: BinaryHeap<(u64, i64)>,
}

impl DurationSample {
    pub(crate) fn record(&mut self, entity_hash: u64, duration_ms: i64) {
        let s = (mix64(entity_hash), duration_ms);
        if self.heap.len() < MAX_DURATION_SAMPLES {
            self.heap.push(s);
        } else if self.heap.peek().is_some_and(|top| s < *top) {
            self.heap.pop();
            self.heap.push(s);
        }
    }

    /// Drain the kept durations, ascending.
    pub(crate) fn take_sorted(&mut self) -> Vec<i64> {
        let mut v: Vec<i64> = std::mem::take(&mut self.heap).into_iter().map(|(_, d)| d).collect();
        v.sort_unstable();
        v
    }
}

/// Entity hash of a trace for `DurationSample`: non-symmetric mix of both 64-bit halves.
pub(crate) fn trace_sample_key(tid: TraceId) -> u64 {
    mix64((tid.0 as u64) ^ mix64((tid.0 >> 64) as u64))
}

/// Entity hash of a span for `DurationSample`: combines `(trace_id, span_hash)` so repeated
/// `span_id`s across traces or zero hashes in legacy runs stay distinct.
pub(crate) fn span_sample_key(tid: Option<TraceId>, span_hash: u64) -> u64 {
    mix64(span_hash ^ tid.map_or(0, trace_sample_key))
}
