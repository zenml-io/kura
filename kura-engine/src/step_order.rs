//! The one fixed step order for the spans of a trace, and the 1-based step numbers it gives.
//!
//! Order: `traj_span::step_sort_key` (`start_time_ms`, then tree depth so a parent comes before
//! its child inside one millisecond, then `span_hash`, the BLAKE3 prefix of the span id that the
//! `cols` sidecar stores), then the span id itself as a last tie-break on a 64-bit hash collision. Every input is span content, never run or file layout, so the numbers are the
//! same before and after compaction and on every read-only replica. `POST /v1/traces/diff`
//! (`step_index` = step - 1), `POST /v1/traces/query` step patterns (`step_match`), and the MCP
//! tools (`kura_get_trace`, `kura_get_thread`, `kura_annotate` with `step`) all use this order.
//! Step patterns read sidecars, which hold only the hash, so two spans of one trace with the same
//! start, depth and 64-bit hash (practically never) could be numbered apart there.

use std::collections::{HashMap, HashSet};

use crate::model::{Span, SpanId};
use crate::run::hash_span_id64;
use crate::traj_span::step_sort_key;

/// Tree depth of every node. `parent[i]` is the index of node i's parent when that parent is
/// among the nodes; `is_root[i]` is true when node i has no parent id at all. A node whose parent
/// id points outside the set starts at depth 1. Every node on a malformed parent cycle gets depth
/// 1 and the nodes leading into the cycle count up from 2, whichever node the walk starts from.
pub(crate) fn tree_depths(parent: &[Option<usize>], is_root: &[bool]) -> Vec<usize> {
    let n = parent.len();
    let mut depths = vec![0usize; n];
    let mut computed = vec![false; n];
    for i in 0..n {
        if computed[i] {
            continue;
        }
        let mut chain = Vec::new();
        let mut cur = i;
        let mut seen = HashSet::new();
        let mut cycle_start: Option<usize> = None;
        let base_depth = loop {
            if computed[cur] {
                break depths[cur];
            }
            if !seen.insert(cur) {
                cycle_start = chain.iter().position(|&n| n == cur);
                break 1;
            }
            chain.push(cur);
            match parent[cur] {
                Some(p) => cur = p,
                None => break if is_root[cur] { 0 } else { 1 },
            }
        };
        if let Some(cs) = cycle_start {
            for &node in &chain[cs..] {
                depths[node] = 1;
                computed[node] = true;
            }
            for (d, &node) in (2..).zip(chain[..cs].iter().rev()) {
                depths[node] = d;
                computed[node] = true;
            }
            continue;
        }
        let mut d = base_depth;
        if let Some(&top) = chain.last() {
            if parent[top].is_some_and(|p| computed[p]) {
                d += 1;
            }
        }
        for &node in chain.iter().rev() {
            depths[node] = d;
            computed[node] = true;
            d += 1;
        }
    }
    depths
}

/// Sort key of one span in step order: `traj_span::step_sort_key`, then the span id.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) struct StepKey {
    pub start_ms: i64,
    pub depth: u32,
    pub hash: u64,
    pub span: u128,
}

impl StepKey {
    fn order(&self) -> ((i64, usize, u64), u128) {
        (step_sort_key(self.start_ms, self.depth as usize, self.hash), self.span)
    }
}

impl Ord for StepKey {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.order().cmp(&other.order())
    }
}

impl PartialOrd for StepKey {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

/// Step keys of the spans of one trace (any input order).
pub(crate) fn step_keys(spans: &[Span]) -> Vec<StepKey> {
    keys_of(&spans.iter().collect::<Vec<_>>())
}

fn keys_of(spans: &[&Span]) -> Vec<StepKey> {
    let mut id_to_idx: HashMap<SpanId, usize> = HashMap::with_capacity(spans.len());
    for (i, s) in spans.iter().enumerate() {
        id_to_idx.entry(s.span_id).or_insert(i);
    }
    let parent: Vec<Option<usize>> = spans
        .iter()
        .enumerate()
        .map(|(i, s)| s.parent_span_id.and_then(|p| id_to_idx.get(&p).copied()).filter(|&p| p != i))
        .collect();
    let is_root: Vec<bool> = spans.iter().map(|s| s.parent_span_id.is_none()).collect();
    let hashes: Vec<u64> = spans.iter().map(|s| hash_span_id64(s.span_id)).collect();
    let depths = tree_depths(&parent, &is_root);
    spans
        .iter()
        .zip(depths)
        .zip(hashes)
        .map(|((s, d), hash)| StepKey {
            start_ms: s.start_time_ms,
            depth: u32::try_from(d).unwrap_or(u32::MAX),
            hash,
            span: s.span_id.0,
        })
        .collect()
}

/// One span of a trace with its step number.
pub(crate) struct Step {
    /// 1-based position in step order.
    pub step: u32,
    pub key: StepKey,
    pub span: Span,
}

/// The spans of one trace in step order, numbered from 1.
pub(crate) fn into_steps(spans: Vec<Span>) -> Vec<Step> {
    let keys = step_keys(&spans);
    let mut rows: Vec<(StepKey, Span)> = keys.into_iter().zip(spans).collect();
    rows.sort_by_key(|(k, _)| *k);
    rows.into_iter()
        .enumerate()
        .map(|(i, (key, span))| Step { step: u32::try_from(i + 1).unwrap_or(u32::MAX), key, span })
        .collect()
}

/// `(trace_id, span_id) -> step` for spans from any number of traces: each trace is numbered on
/// its own over the spans given.
pub(crate) fn step_numbers(spans: &[Span]) -> HashMap<(u128, u128), u32> {
    let mut by_trace: HashMap<u128, Vec<usize>> = HashMap::new();
    for (i, s) in spans.iter().enumerate() {
        by_trace.entry(s.trace_id.0).or_default().push(i);
    }
    let mut out = HashMap::with_capacity(spans.len());
    for (trace, idx) in by_trace {
        let group: Vec<&Span> = idx.iter().map(|&i| &spans[i]).collect();
        let mut keys = keys_of(&group);
        keys.sort();
        for (i, k) in keys.into_iter().enumerate() {
            out.insert((trace, k.span), u32::try_from(i + 1).unwrap_or(u32::MAX));
        }
    }
    out
}
