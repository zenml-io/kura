//! What the crash-after-every-write suite (`crash_tests.rs`) observes after a reopen, and how it
//! compares that with the plain in-memory reference: full query results (every span field,
//! every annotation field), bounded search hits, manifest row accounting, compaction
//! atomicity, the run range API, and storage / NVMe disk-cache contents.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;

use object_store::path::Path as ObjPath;
use object_store::ObjectStore;

use crate::engine::Kura;
use crate::model::{SearchCountMode, SearchRequest, SearchReturnMode, Span, SpanId, ThreadId, TraceId};

pub(crate) const PREFIX: &str = "crash";
/// `POST /v1/search` returns at most this many hits (`execute_complex_search_with_max_limit`'s cap in `Kura::search`).
const SEARCH_HIT_CAP: usize = 500;
/// Bytes read from the start of each run through the range API (`GET /v1/runs/{id}.krun`).
const RANGE_PROBE_LEN: u64 = 64;

/// One reference annotation, keyed by its `key` in `RefState::anns`.
#[derive(Clone, Debug)]
pub(crate) struct RefAnn {
    pub trace: Option<u128>,
    pub thread: Option<String>,
    pub score: Option<f64>,
    pub label: Option<String>,
    pub comment: Option<String>,
    pub source: String,
}

/// What the store must contain: the reference spans plus annotations by key.
#[derive(Clone, Default)]
pub(crate) struct RefState {
    pub spans: Vec<Span>,
    pub anns: BTreeMap<String, RefAnn>,
}

/// Every trace and thread a workload ever writes (so deleted ones are queried too).
#[derive(Default)]
pub(crate) struct Universe {
    pub traces: BTreeSet<u128>,
    pub threads: BTreeSet<String>,
}

/// Query results in a comparable form: spans as their full JSON (every field), sorted.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Obs {
    search_total: u64,
    trace_ids: BTreeMap<u128, Vec<u128>>,
    traces: BTreeMap<u128, Vec<String>>,
    threads: BTreeMap<String, Vec<String>>,
    anns: Vec<String>,
}

fn span_json(s: &Span) -> String {
    serde_json::to_string(s).expect("encode span")
}

fn sorted<T: Ord>(mut v: Vec<T>) -> Vec<T> {
    v.sort();
    v
}

fn ann_line(key: &str, trace: Option<String>, thread: Option<&str>, a: (Option<f64>, Option<&str>, Option<&str>, &str)) -> String {
    let (score, label, comment, source) = a;
    format!("key={key} trace={trace:?} thread={thread:?} score={score:?} label={label:?} comment={comment:?} source={source}")
}

pub(crate) fn expected(st: &RefState, u: &Universe) -> Obs {
    let spans = |f: &dyn Fn(&Span) -> bool| sorted(st.spans.iter().filter(|s| f(s)).map(span_json).collect());
    Obs {
        search_total: st.spans.len() as u64,
        trace_ids: u.traces.iter().map(|&t| (t, sorted(st.spans.iter().filter(|s| s.trace_id.0 == t).map(|s| s.span_id.0).collect()))).collect(),
        traces: u.traces.iter().map(|&t| (t, spans(&|s| s.trace_id.0 == t))).collect(),
        threads: u.threads.iter().map(|h| (h.clone(), spans(&|s| s.thread_id.0 == *h))).collect(),
        anns: st
            .anns
            .iter()
            .map(|(k, a)| {
                let trace = a.trace.map(|t| TraceId(t).to_ulid_string());
                ann_line(k, trace, a.thread.as_deref(), (a.score, a.label.as_deref(), a.comment.as_deref(), &a.source))
            })
            .collect(),
    }
}

fn search_req() -> SearchRequest {
    SearchRequest {
        q: String::new(),
        limit: SEARCH_HIT_CAP,
        count: SearchCountMode::Exact,
        group_by: None,
        return_mode: SearchReturnMode::Spans,
    }
}

pub(crate) async fn observe(k: &Kura, u: &Universe) -> Obs {
    let resp = k.search(&search_req()).await.expect("search");
    let mut obs = Obs { search_total: resp.total_matches, trace_ids: BTreeMap::new(), traces: BTreeMap::new(), threads: BTreeMap::new(), anns: Vec::new() };
    for &t in &u.traces {
        let rows = k.query_trace(TraceId(t)).await.expect("query_trace");
        obs.trace_ids.insert(t, sorted(rows.iter().map(|r| r.span_id.0).collect()));
        let full = k.query_trace_detail(TraceId(t)).await.expect("query_trace_detail");
        obs.traces.insert(t, sorted(full.iter().map(span_json).collect()));
    }
    for h in &u.threads {
        let full = k.query_thread_detail(&ThreadId(h.clone())).await.expect("query_thread_detail");
        obs.threads.insert(h.clone(), sorted(full.iter().map(span_json).collect()));
    }
    let anns = k.list_annotations(None, None, None).await.expect("annotations");
    obs.anns = sorted(
        anns.iter()
            .map(|a| ann_line(&a.key, a.trace_id.clone(), a.thread_id.as_deref(), (a.score, a.label.as_deref(), a.comment.as_deref(), &a.source)))
            .collect(),
    );
    obs
}

/// The bounded hit list of a match-all search: exactly `min(rows, cap)` distinct hits, each one a
/// reference span with matching trace, thread and status. (The full row comparison is `observe`.)
pub(crate) async fn check_search_hits(k: &Kura, st: &RefState, ctx: &str) {
    let resp = k.search(&search_req()).await.expect("search");
    assert_eq!(resp.total_matches, st.spans.len() as u64, "{ctx} search total_matches");
    assert!(resp.count_is_exact, "{ctx} search count not exact");
    assert_eq!(resp.hits.len(), st.spans.len().min(SEARCH_HIT_CAP), "{ctx} search returned the wrong number of hits");
    let by_id: BTreeMap<u128, &Span> = st.spans.iter().map(|s| (s.span_id.0, s)).collect();
    let mut seen = BTreeSet::new();
    for h in &resp.hits {
        let id = SpanId::parse(&h.span_id).unwrap().0;
        assert!(seen.insert(id), "{ctx} search returned span {id} twice");
        let s = by_id.get(&id).unwrap_or_else(|| panic!("{ctx} search hit {id} is not in the reference"));
        let want = (s.trace_id.to_ulid_string(), s.thread_id.0.as_str(), s.status.as_str());
        assert_eq!((h.trace_id.clone(), h.thread_id.as_str(), h.status.as_str()), want, "{ctx} search hit {id} fields");
    }
}

/// Row counts of the runs and annotation batches one `CURRENT` lists, by id. Plain data: holding
/// a pinned `Manifest` across the workload would stop the engine reclaiming retired objects.
pub(crate) struct Census {
    runs: BTreeMap<String, u64>,
    anns: BTreeMap<String, u64>,
}

pub(crate) fn census(k: &Kura) -> Census {
    let m = k.pin_manifest();
    Census {
        runs: m.live_runs.iter().map(|r| (r.id.clone(), u64::from(r.row_count))).collect(),
        anns: m.annotation_runs.iter().map(|a| (a.id.clone(), u64::from(a.count))).collect(),
    }
}

/// `CURRENT` holds exactly one row per reference span and one annotation per reference key,
/// so no publication both kept its inputs and installed their replacement, or dropped both.
pub(crate) fn check_row_accounting(c: &Census, st: &RefState, ctx: &str) {
    let rows: u64 = c.runs.values().sum();
    assert_eq!(rows, st.spans.len() as u64, "{ctx} live runs hold {rows} rows, reference has {}", st.spans.len());
    let anns: u64 = c.anns.values().sum();
    assert_eq!(anns, st.anns.len() as u64, "{ctx} annotation runs hold {anns} annotations, reference has {}", st.anns.len());
}

/// Rows in `a` under ids that `b` does not list.
fn only_in(a: &BTreeMap<String, u64>, b: &BTreeMap<String, u64>) -> u64 {
    a.iter().filter(|(id, _)| !b.contains_key(*id)).map(|(_, n)| n).sum()
}

/// Between `pre` (before the compaction) and `post` (after the reopen) every run and annotation
/// batch either stayed live or was replaced by outputs holding exactly as many rows: each
/// compaction publication preserved its inputs or installed its complete replacement.
pub(crate) fn check_compaction_atomic(pre: &Census, post: &Census, ctx: &str) {
    let (gone, new) = (only_in(&pre.runs, &post.runs), only_in(&post.runs, &pre.runs));
    assert_eq!(gone, new, "{ctx} compaction retired runs holding {gone} rows but published outputs holding {new}");
    let (gone, new) = (only_in(&pre.anns, &post.anns), only_in(&post.anns, &pre.anns));
    assert_eq!(gone, new, "{ctx} annotation compaction retired {gone} annotations but published {new}");
}

/// Read the first bytes of every live run through the range API, which puts them in the RAM and
/// NVMe caches; returns the run ids that served.
pub(crate) async fn warm_run_ranges(k: &Kura, ctx: &str) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    for r in &k.pin_manifest().live_runs {
        let size = k.run_object_size(&r.id).unwrap_or_else(|| panic!("{ctx} live run {} has no range size", r.id));
        let got = k.read_run_range(&r.id, 0, size.min(RANGE_PROBE_LEN)).await.expect("read_run_range");
        assert!(got.is_some(), "{ctx} live run {} refused a range read", r.id);
        out.insert(r.id.clone());
    }
    out
}

/// Every run that was live before a committed GDPR delete and is no longer live has been revoked:
/// the range API refuses it even though the NVMe cache frozen at the crash may still hold bytes.
pub(crate) async fn check_revoked_ranges(k: &Kura, pre_live: &BTreeSet<String>, ctx: &str) {
    let live: BTreeSet<String> = k.pin_manifest().live_runs.iter().map(|r| r.id.clone()).collect();
    let revoked: Vec<&String> = pre_live.difference(&live).collect();
    assert!(!revoked.is_empty(), "{ctx} a GDPR delete committed but no run left CURRENT");
    for id in revoked {
        assert_eq!(k.run_object_size(id), None, "{ctx} range HEAD still serves revoked run {id}");
        let got = k.read_run_range(id, 0, 1).await.expect("read_run_range");
        assert!(got.is_none(), "{ctx} range API still serves revoked run {id} before GC");
    }
}

/// Every object key under `runs/` and `annotations/`.
pub(crate) async fn stored_keys(store: &Arc<dyn ObjectStore>) -> BTreeSet<String> {
    use futures::TryStreamExt;
    let metas: Vec<_> = store.list(Some(&ObjPath::from(PREFIX))).try_collect().await.expect("list store");
    metas
        .into_iter()
        .map(|m| m.location.to_string())
        .filter(|k| k.starts_with(&format!("{PREFIX}/runs/")) || k.starts_with(&format!("{PREFIX}/annotations/")))
        .collect()
}

pub(crate) fn referenced_keys(k: &Kura) -> BTreeSet<String> {
    let m = k.pin_manifest();
    m.live_runs.iter().map(|r| r.object_key.clone()).chain(m.annotation_runs.iter().map(|a| a.object_key.clone())).collect()
}

/// Runs retired in `CURRENT` (not revoked) that the range API still serves inside their grace
/// window: `(run id, object key)`.
pub(crate) fn serveable_retired(k: &Kura) -> Vec<(String, String)> {
    let m = k.pin_manifest();
    m.retired_runs
        .iter()
        .filter(|r| r.parquet_http_len > 0 && !m.revoked_run_ids.contains(&r.id) && k.run_object_size(&r.id).is_some())
        .map(|r| (r.id.clone(), r.object_key.clone()))
        .collect()
}

pub(crate) fn files_in(dir: &Path) -> usize {
    std::fs::read_dir(dir).map_or(0, |rd| rd.flatten().count())
}

/// The object-key tags (first 16 hex chars of blake3(key), as `DiskRangeCache` names its files)
/// of every cached range on disk.
pub(crate) fn disk_cache_tags(dir: &Path) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    for shard in std::fs::read_dir(dir).into_iter().flatten().flatten() {
        if shard.file_name() == "tmp" || !shard.path().is_dir() {
            continue;
        }
        for f in std::fs::read_dir(shard.path()).into_iter().flatten().flatten() {
            let p = f.path();
            if p.extension().and_then(|e| e.to_str()) == Some("rng") {
                let stem = p.file_stem().and_then(|s| s.to_str()).unwrap_or_default();
                out.insert(stem.split('_').next().unwrap_or_default().to_string());
            }
        }
    }
    out
}

pub(crate) fn key_tag(key: &str) -> String {
    blake3::hash(key.as_bytes()).to_hex().as_str()[..16].to_string()
}
