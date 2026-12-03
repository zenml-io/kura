//! End-to-end checks for issue #16 (`attr.<path>:<cmp><number>` and promoted attributes):
//! 1. random data: a filter on a promoted attribute returns the same rows as reading the value
//!    out of `attributes_json` (an independent oracle below, not `promoted_attrs::lookup`);
//! 2. a mix of runs without the promoted column and runs with it answers identically;
//! 3. compacting runs written with different promoted lists answers identically;
//! plus a real `.krun` written by pre-#16 `main` (`tests/fixtures/pre16_wal_run.krun`).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use object_store::memory::InMemory;
use object_store::ObjectStore;
use serde_json::{json, Value};

use crate::catalog::SystemClock;
use crate::changes::ChangesRequest;
use crate::engine::{Config, Kura};
use crate::fuzz_tests::Rng;
use crate::model::{
    AggregateRequest, AttrMetricStats, ExportRequest, SearchCountMode, SearchRequest, SearchReturnMode, Span,
    SpanBatch, SpanId, ThreadId, TraceId,
};
use crate::paged_search::PagedSearchRequest;
use crate::promoted_attrs::PromotedAttrs;
use crate::run::{load_cols, read_all_run_spans_uncached, BuiltRun, RunRef};

pub(crate) const LAT: &str = "retrieval.latency_ms";

/// Random `attributes_json` covering every shape the lookup must handle: flat and nested keys,
/// mixed key case, ints, floats, negatives, strings, bools, null, arrays, and spans with more
/// than 64 attribute terms (past the FTS term cap) where the latency key sorts last.
pub(crate) fn random_attrs(rng: &mut Rng, i: usize) -> String {
    let lat = match rng.below(4) {
        0 => json!(rng.below(2000)),
        1 => json!(rng.below(2000) as f64 + 0.5),
        2 => json!(-(rng.below(50) as i64)),
        _ => json!(1000),
    };
    let mut obj = serde_json::Map::new();
    match rng.below(11) {
        0 => {}
        1 | 2 | 3 => drop(obj.insert(LAT.into(), lat)),
        4 => drop(obj.insert("retrieval".into(), json!({ "latency_ms": lat }))),
        5 => drop(obj.insert("Retrieval.Latency_MS".into(), lat)),
        6 => drop(obj.insert(LAT.into(), json!("slow"))),
        7 => drop(obj.insert(LAT.into(), json!(true))),
        8 => drop(obj.insert(LAT.into(), Value::Null)),
        9 => drop(obj.insert(LAT.into(), json!([1, 2]))),
        _ => {
            for f in 0..70 {
                obj.insert(format!("filler.k{f:03}"), json!(f));
            }
            obj.insert(LAT.into(), lat);
        }
    }
    obj.insert("customer.id".into(), json!(format!("cust-{}", i % 5)));
    obj.insert("config.version".into(), json!(1 + i % 3));
    Value::Object(obj).to_string()
}

/// Independent oracle for the latency attribute over the shapes `random_attrs` produces.
pub(crate) fn oracle_lat(attrs_json: &str) -> Option<f64> {
    let v: Value = serde_json::from_str(attrs_json).ok()?;
    for (k, val) in v.as_object()? {
        if k.eq_ignore_ascii_case(LAT) {
            return val.as_f64();
        }
        if k.eq_ignore_ascii_case("retrieval") {
            return val.get("latency_ms").and_then(Value::as_f64);
        }
    }
    None
}

pub(crate) fn random_spans(seed: u64, n: usize, trace_base: u128) -> Vec<Span> {
    let mut rng = Rng::new(seed);
    (0..n)
        .map(|i| {
            let start = 1_700_000_000_000 + (trace_base as i64) * 10_000 + i as i64 * 100;
            Span {
                trace_id: TraceId(trace_base + (i / 4) as u128),
                span_id: SpanId(trace_base * 1_000 + i as u128 + 1),
                parent_span_id: None,
                thread_id: ThreadId(format!("th-{}", (trace_base as usize + i / 12))),
                turn_index: (i % 4) as i32,
                agent: ["planner", "retriever", "writer"][i % 3].into(),
                name: "step".into(),
                span_type: "llm".into(),
                status: if i % 7 == 0 { "error".into() } else { "ok".into() },
                model: None,
                provider: None,
                tool_name: None,
                start_time_ms: start,
                end_time_ms: start + 50,
                arrival_time_ms: start + 60,
                input_tokens: 1,
                output_tokens: 1,
                cost_usd: 0.0,
                prompt: Some(format!("prompt {i}")),
                completion: None,
                tool_io_text: None,
                attributes_json: random_attrs(&mut rng, i),
                feed_ms: None,
            }
        })
        .collect()
}

pub(crate) async fn open(store: &Arc<dyn ObjectStore>, promote: &str) -> Kura {
    let cfg = Config {
        auto_compact_wal_runs: 0,
        auto_compact_wal_rows: 0,
        promoted_attrs: PromotedAttrs::parse(promote).unwrap(),
        ..Config::default()
    };
    Kura::open_with_store_and_clock(cfg, store.clone(), Arc::new(SystemClock)).await.unwrap()
}

pub(crate) async fn ingest(k: &Kura, spans: Vec<Span>) {
    for chunk in spans.chunks(60) {
        k.ingest(SpanBatch { batch_id: None, spans: chunk.to_vec() }).await.unwrap();
    }
}

fn key(s: &Span) -> (String, String) {
    (s.trace_id.to_ulid_string(), s.span_id.to_ulid_string())
}

pub(crate) async fn search_keys(k: &Kura, q: &str) -> BTreeSet<(String, String)> {
    let req = SearchRequest {
        q: q.into(),
        limit: 500,
        count: SearchCountMode::Exact,
        group_by: None,
        return_mode: SearchReturnMode::Spans,
    };
    let r = k.search(&req).await.unwrap();
    let keys: BTreeSet<_> = r.hits.iter().map(|h| (h.trace_id.clone(), h.span_id.clone())).collect();
    assert_eq!(r.total_matches as usize, keys.len(), "{q}: hits must cover every match");
    keys
}

type Pred = fn(Option<f64>, f64) -> bool;
const OPS: [(&str, Pred); 6] = [
    (">", |v, t| v.is_some_and(|v| v > t)),
    (">=", |v, t| v.is_some_and(|v| v >= t)),
    ("<", |v, t| v.is_some_and(|v| v < t)),
    ("<=", |v, t| v.is_some_and(|v| v <= t)),
    ("=", |v, t| v == Some(t)),
    ("!=", |v, t| v.is_some_and(|v| v != t)),
];
const THRESHOLDS: [f64; 7] = [-10.0, 0.0, 250.0, 999.5, 1000.0, 1500.5, 5000.0];

/// Every operator x threshold, plus boolean combinations, against the oracle.
pub(crate) async fn assert_matches_oracle(k: &Kura, spans: &[Span]) {
    for (op, pred) in OPS {
        for t in THRESHOLDS {
            let q = format!("attr.{LAT}:{op}{t}");
            let want: BTreeSet<_> = spans.iter().filter(|s| pred(oracle_lat(&s.attributes_json), t)).map(key).collect();
            assert_eq!(search_keys(k, &q).await, want, "{q}");
        }
    }
    fn gt(s: &Span) -> bool {
        oracle_lat(&s.attributes_json).is_some_and(|v| v > 500.0)
    }
    for (q, f) in [
        (format!("NOT attr.{LAT}:>500"), (|s: &Span| !gt(s)) as fn(&Span) -> bool),
        (format!("attr.{LAT}:>500 AND agent:planner"), |s| gt(s) && s.agent == "planner"),
        (format!("attr.{LAT}:>500 OR status:error"), |s| gt(s) || s.status == "error"),
        (format!("attr.RETRIEVAL.latency_ms:>500 prompt"), gt),
    ] {
        let want: BTreeSet<_> = spans.iter().filter(|s| f(s)).map(key).collect();
        assert_eq!(search_keys(k, &q).await, want, "{q}");
    }
}

/// Oracle `attr_metrics` for `LAT` grouped by agent.
fn oracle_metrics(spans: &[Span]) -> BTreeMap<String, (u64, f64, f64, f64)> {
    let mut by: BTreeMap<String, Vec<f64>> = BTreeMap::new();
    for s in spans {
        if let Some(v) = oracle_lat(&s.attributes_json) {
            by.entry(s.agent.clone()).or_default().push(v);
        }
    }
    by.into_iter()
        .map(|(a, mut v)| {
            v.sort_by(f64::total_cmp);
            let p95 = v[(((v.len() - 1) as f64) * 0.95).round() as usize];
            (a, (v.len() as u64, v.iter().sum::<f64>(), v[0], p95))
        })
        .collect()
}

pub(crate) async fn metrics_by_agent(k: &Kura, q: Option<&str>) -> BTreeMap<String, AttrMetricStats> {
    let req = AggregateRequest {
        q: q.map(str::to_string),
        group_by: vec!["agent".into()],
        attr_metrics: vec![format!("attr.{LAT}")],
        limit: 100,
        ..AggregateRequest::default()
    };
    let r = k.aggregate(&req).await.unwrap();
    r.rows.into_iter().filter_map(|row| Some((row.group["agent"].clone(), row.attr_metrics.get(LAT)?.clone()))).collect()
}

async fn assert_metrics_match_oracle(k: &Kura, spans: &[Span]) {
    let got = metrics_by_agent(k, None).await;
    let want = oracle_metrics(spans);
    assert_eq!(got.keys().collect::<Vec<_>>(), want.keys().collect::<Vec<_>>());
    for (agent, (count, sum, min, p95)) in want {
        let g = &got[&agent];
        assert_eq!((g.count, g.min, g.p95), (count, min, p95), "{agent}");
        assert!((g.sum - sum).abs() < 1e-6, "{agent}: {} vs {sum}", g.sum);
    }
}

/// Answers that must not change with the storage layout.
pub(crate) async fn fingerprint(k: &Kura) -> String {
    let mut out = String::new();
    for q in [format!("attr.{LAT}:>500"), format!("attr.{LAT}:=1000"), format!("NOT attr.{LAT}:<=0")] {
        out.push_str(&format!("{q}={:?}\n", search_keys(k, &q).await));
    }
    out.push_str(&format!("{:?}\n", metrics_by_agent(k, Some("status:ok")).await));
    let by_customer = AggregateRequest {
        group_by: vec!["attr.customer.id".into()],
        attr_metrics: vec![LAT.into()],
        ..AggregateRequest::default()
    };
    let mut rows: Vec<String> = k.aggregate(&by_customer).await.unwrap().rows.iter().map(|r| format!("{:?}{}{:?}", r.group, r.count, r.attr_metrics)).collect();
    rows.sort();
    out.push_str(&rows.join("\n"));
    out
}

async fn promoted_paths(k: &Kura, run: &RunRef) -> Vec<String> {
    let cols = load_cols(&k.io, run).await.unwrap().unwrap();
    cols.promoted.attrs().map(|a| format!("{}:{:?}", a.path, a.ty)).collect()
}

#[tokio::test]
async fn check1_random_promoted_filters_match_attributes_json() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let k = open(&store, &format!("{LAT}:f64,customer.id:string")).await;
    let spans = random_spans(16, 420, 10);
    ingest(&k, spans.clone()).await;
    for run in &k.pin_manifest().live_runs {
        let cols = load_cols(&k.io, run).await.unwrap().unwrap();
        assert!(cols.promoted.numbers(LAT).is_some(), "every run answers from its promoted numbers");
    }
    assert_matches_oracle(&k, &spans).await;
    assert_metrics_match_oracle(&k, &spans).await;

    // The same data with no promotion answers from `attributes_json` alone.
    let plain_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let plain = open(&plain_store, "").await;
    ingest(&plain, spans.clone()).await;
    assert_matches_oracle(&plain, &spans).await;
    assert_eq!(fingerprint(&plain).await, fingerprint(&k).await);
}

#[tokio::test]
async fn check2_mixed_old_and_promoted_runs_answer_identically() {
    let spans = random_spans(17, 420, 20);
    let (old, new) = spans.split_at(200);
    // Restart the same store: first without promotion (old runs), then with it (new runs).
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let k = open(&store, "").await;
    ingest(&k, old.to_vec()).await;
    k.shutdown().await;
    let k = open(&store, &format!("{LAT}:i64,config.version:i64")).await;
    ingest(&k, new.to_vec()).await;
    let runs = k.pin_manifest().live_runs.clone();
    let mut with = 0;
    for r in &runs {
        with += usize::from(!promoted_paths(&k, r).await.is_empty());
    }
    assert!(with > 0 && with < runs.len(), "a real mix of layouts ({with}/{})", runs.len());
    assert_matches_oracle(&k, &spans).await;
    assert_metrics_match_oracle(&k, &spans).await;

    let all_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let all_new = open(&all_store, &format!("{LAT}:f64")).await;
    ingest(&all_new, spans.clone()).await;
    assert_eq!(fingerprint(&k).await, fingerprint(&all_new).await);

    // The same expression works through the paged search, change feed, and export paths.
    let q = format!("attr.{LAT}:>500");
    let want: BTreeSet<_> = spans.iter().filter(|s| oracle_lat(&s.attributes_json).is_some_and(|v| v > 500.0)).map(key).collect();
    let mut paged = BTreeSet::new();
    let mut req = PagedSearchRequest::from(SearchRequest {
        q: q.clone(),
        limit: 37,
        count: SearchCountMode::Exact,
        group_by: None,
        return_mode: SearchReturnMode::Spans,
    });
    loop {
        let page = k.search_paged(&req).await.unwrap();
        paged.extend(page.page.hits.iter().map(|h| (h.trace_id.clone(), h.span_id.clone())));
        match page.next_cursor {
            Some(c) => req.cursor = Some(c),
            None => break,
        }
    }
    assert_eq!(paged, want, "paged search");
    let feed = k.changes(&ChangesRequest { q: Some(q.clone()), limit: Some(10_000), ..ChangesRequest::default() }).await.unwrap();
    let fed: BTreeSet<_> = feed.changes.iter().map(|c| (c.span.trace_id.clone(), c.span.span_id.clone())).collect();
    assert!(fed.is_subset(&want) && !fed.is_empty(), "change feed rows match the filter");
    let export = k.export_page(&ExportRequest { q: Some(q), limit: 1000, ..ExportRequest::default() }).await.unwrap();
    let want_traces: BTreeSet<String> = want.iter().map(|(t, _)| t.clone()).collect();
    let text = String::from_utf8(export.bytes).unwrap();
    let got_traces: BTreeSet<String> = text.lines().map(|l| serde_json::from_str::<Value>(l).unwrap()["trace_id"].as_str().unwrap().to_string()).collect();
    assert_eq!(got_traces, want_traces, "export selects the matching traces");
}

#[tokio::test]
async fn check3_compacting_different_promoted_sets_preserves_answers() {
    let spans = random_spans(18, 420, 30);
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    for (i, promote) in ["", &format!("{LAT}:f64") as &str, &format!("{LAT}:i64,customer.id:string")].into_iter().enumerate() {
        let k = open(&store, promote).await;
        ingest(&k, spans[i * 140..(i + 1) * 140].to_vec()).await;
        k.shutdown().await;
    }
    let k = open(&store, &format!("{LAT}:f64,config.version:i64,cache.hit:bool")).await;
    let before = fingerprint(&k).await;
    let sql_before = k.duckdb_view_sql("http", "http://127.0.0.1:1", "kura_spans").await.unwrap();
    assert!(sql_before.contains("union_by_name = true"), "{sql_before}");
    assert_matches_oracle(&k, &spans).await;
    k.compact_all().await.unwrap();
    let runs = k.pin_manifest().live_runs.clone();
    assert!(runs.iter().all(|r| r.kind == crate::run::RunKind::Compacted));
    for r in &runs {
        assert_eq!(
            promoted_paths(&k, r).await,
            vec![format!("{LAT}:F64"), "config.version:I64".into(), "cache.hit:Bool".into()],
            "compaction writes the current promoted list"
        );
    }
    assert_eq!(fingerprint(&k).await, before);
    assert_matches_oracle(&k, &spans).await;
    assert_metrics_match_oracle(&k, &spans).await;
}

fn fixture_run() -> BuiltRun {
    let bytes = include_bytes!("../tests/fixtures/pre16_wal_run.krun");
    let mut run_ref: RunRef = serde_json::from_str(include_str!("../tests/fixtures/pre16_wal_run_ref.json")).unwrap();
    run_ref.id = ulid::Ulid::new().to_string();
    run_ref.object_key = format!("kura/runs/{}.krun", run_ref.id);
    BuiltRun { run_ref, object_bytes: bytes::Bytes::from_static(bytes) }
}

/// A `.krun` written by pre-#16 `main` (416fbd0): 300 spans, `cols` v3, no promoted columns,
/// latency stored flat, nested, as a string, with mixed key case, and missing.
#[tokio::test]
async fn pre16_krun_fixture_reads_mixes_and_compacts_with_promoted_runs() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let k = open(&store, &format!("{LAT}:f64,customer.id:string")).await;
    k.publish_built_run_for_test(fixture_run()).await;
    let legacy = k.pin_manifest().live_runs[0].clone();
    let cols = load_cols(&k.io, &legacy).await.unwrap().unwrap();
    assert!(cols.promoted.is_empty() && cols.feed_ms.len() == 300, "fixture decodes as cols v3");
    let mut spans = read_all_run_spans_uncached(&k.io, &legacy).await.unwrap();
    assert_eq!(spans.len(), 300);
    assert_eq!(k.query_trace(TraceId(1000)).await.unwrap().len(), 6);
    let numeric = spans.iter().filter(|s| crate::promoted_attrs::lookup_number(&s.attributes_json, LAT).is_some()).count();
    assert_eq!(numeric, 240, "flat, nested, and mixed-case numbers all resolve (240 of 300)");

    let fresh = random_spans(19, 180, 5_000);
    ingest(&k, fresh.clone()).await;
    spans.extend(fresh);
    for (op, pred) in OPS {
        for t in [0.0, 999.5, 1000.0, 1500.25] {
            let q = format!("attr.{LAT}:{op}{t}");
            let want: BTreeSet<_> = spans
                .iter()
                .filter(|s| pred(crate::promoted_attrs::lookup_number(&s.attributes_json, LAT), t))
                .map(key)
                .collect();
            assert_eq!(search_keys(&k, &q).await, want, "{q}");
        }
    }
    let before = fingerprint(&k).await;
    let sql = k.duckdb_view_sql("http", "http://127.0.0.1:1", "kura_spans").await.unwrap();
    assert!(sql.contains("union_by_name = true") && sql.contains("COALESCE(\"attr.retrieval.latency_ms\", CASE WHEN json_valid"), "{sql}");
    k.compact_all().await.unwrap();
    assert_eq!(fingerprint(&k).await, before);
    for r in &k.pin_manifest().live_runs.clone() {
        assert_eq!(promoted_paths(&k, r).await, vec![format!("{LAT}:F64"), "customer.id:String".into()]);
    }
}

/// Default config (no promotion): the DuckDB view SQL keeps the plain 22-column read.
#[tokio::test]
async fn default_config_keeps_the_plain_duckdb_view() {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let k = open(&store, "").await;
    ingest(&k, random_spans(20, 60, 40)).await;
    let sql = k.duckdb_view_sql("http", "http://127.0.0.1:1", "kura_spans").await.unwrap();
    assert!(sql.contains("SELECT * FROM read_parquet([") && sql.contains("union_by_name = false") && !sql.contains("attr."), "{sql}");
    let empty_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let empty = open(&empty_store, &format!("{LAT}:f64")).await;
    let sql = empty.duckdb_view_sql("http", "http://127.0.0.1:1", "kura_spans").await.unwrap();
    assert!(sql.contains("CAST(NULL AS DOUBLE) AS \"attr.retrieval.latency_ms\""), "{sql}");
}

fn span_with(i: usize, attrs: &str) -> Span {
    let mut s = random_spans(21, i + 1, 60).pop().unwrap();
    s.attributes_json = attrs.into();
    s
}

/// Review regressions: non-ASCII paths, exact `1e-23`, trailing-dot keys, `ATTR.` prefixes,
/// and averages of values near `f64::MAX`, with and without promotion.
#[tokio::test]
async fn attr_edge_cases_answer_identically_with_and_without_promotion() {
    for promote in ["", "eps:f64,big:f64"] {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let k = open(&store, promote).await;
        let docs = [r#"{"ab": 1, "aé": 10}"#, r#"{"eps": 1e-23}"#, r#"{"foo.": 10}"#, r#"{"big": 1e308}"#, r#"{"big": 1e308}"#];
        let spans: Vec<Span> = docs.iter().enumerate().map(|(i, d)| span_with(i, d)).collect();
        ingest(&k, spans.clone()).await;
        for (q, want) in [("attr.aé:>5", 0), ("attr.eps:=1e-23", 1), ("attr.foo.:>5", 2)] {
            assert_eq!(search_keys(&k, q).await, BTreeSet::from([key(&spans[want])]), "{promote:?}: {q}");
        }
        let req = AggregateRequest { attr_metrics: vec!["ATTR.Big".into()], ..AggregateRequest::default() };
        let rows = k.aggregate(&req).await.unwrap().rows;
        let big = &rows[0].attr_metrics["big"];
        assert_eq!((big.count, big.avg, big.max, big.p50), (2, 1e308, 1e308, 1e308), "{promote:?}");
        assert_eq!(big.sum, f64::INFINITY, "the true sum is past f64::MAX");
    }
}

async fn lat_stats(k: &Kura) -> AttrMetricStats {
    let req = AggregateRequest { attr_metrics: vec![LAT.into()], ..AggregateRequest::default() };
    k.aggregate(&req).await.unwrap().rows[0].attr_metrics[LAT].clone()
}

/// Percentiles over more than 4,096 values depend only on which spans are in the group, not on
/// run layout or ingest order: compaction and a reversed ingest give identical stats.
#[tokio::test]
async fn attr_metrics_above_sample_cap_are_compaction_and_order_invariant() {
    let mut spans = random_spans(22, 9_000, 70);
    for (i, s) in spans.iter_mut().enumerate() {
        s.attributes_json = format!(r#"{{"retrieval.latency_ms": {}}}"#, (i * 7919) % 10_007);
    }
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let k = open(&store, "").await;
    for chunk in spans.chunks(1_500) {
        k.ingest(SpanBatch { batch_id: None, spans: chunk.to_vec() }).await.unwrap();
    }
    let before = lat_stats(&k).await;
    assert_eq!(before.count, 9_000);
    k.compact_all().await.unwrap();
    assert_eq!(k.pin_manifest().live_runs.len(), 1);
    assert_eq!(lat_stats(&k).await, before, "compaction keeps every statistic");

    let rev_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let rev = open(&rev_store, &format!("{LAT}:f64")).await;
    spans.reverse();
    for chunk in spans.chunks(1_000) {
        rev.ingest(SpanBatch { batch_id: None, spans: chunk.to_vec() }).await.unwrap();
    }
    assert_eq!(lat_stats(&rev).await, before, "reversed ingest order and promotion keep every statistic");
}
