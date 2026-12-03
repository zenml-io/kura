//! Per-ordinal lookups and small numeric helpers shared by `aggregate.rs` rollups.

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
