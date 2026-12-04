//! Engine-level storage corruption tests: a corrupt section in one stored object must fail the
//! queries that need that object with `CorruptData` and leave every other query untouched, and
//! a section that decodes cleanly but disagrees with `CURRENT` (row counts, extents, annotation
//! counts) must be rejected instead of answering for rows that do not exist.
//! Decoder-level mutation and round-trip tests live in `storage_fuzz_tests`.

use std::collections::BTreeMap;
use std::sync::Arc;

use object_store::memory::InMemory;
use object_store::path::Path as ObjPath;
use object_store::ObjectStore;
use serde_json::Value;

use crate::catalog::SystemClock;
use crate::engine::{Config, Kura};
use crate::fuzz_api::{
    open_read_only, open_stored_run, query_corrupted_run, query_stored_run, seed_spans,
    valid_object_and_manifest, valid_run, ObjectRegion,
};
use crate::fuzz_tests::{budget, Rng};
use crate::index::build_fts_v3;
use crate::model::{
    AnnotationInput, KuraError, MetadataFilter, SearchCountMode, SearchRequest, SearchReturnMode,
    SpanBatch, ThreadId, TraceId,
};
use crate::annotation_order::{encode_annotations_zstd, load_all_annotations};
use crate::catalog::Manifest;
use crate::metrics::Metrics;
use crate::model::Annotation;
use crate::parquet_guard::tests::deep_schema_footer;
use crate::run::{
    build_cols_sidecar, build_run, decode_routes_sidecar, encode_routes_sidecar, load_cols, load_fts,
    load_routes, RunKind, RunRef,
};
use crate::store::RunIo;
use crate::storage_fuzz_tests::corrupt;

type Bucket = BTreeMap<String, Vec<u8>>;

fn is_corrupt<T: std::fmt::Debug>(what: &str, res: crate::model::Result<T>) {
    assert!(matches!(res, Err(KuraError::CorruptData(_))), "{what}: expected CorruptData, got {res:?}");
}

fn search(q: &str, group_by: Option<&str>) -> SearchRequest {
    SearchRequest {
        q: q.into(),
        limit: 10,
        count: SearchCountMode::Exact,
        group_by: group_by.map(str::to_string),
        return_mode: SearchReturnMode::Spans,
    }
}

/// Write two WAL runs (run A: traces 1-4 / threads `a-*`, run B: traces 1001-1004 / threads
/// `b-*`) plus one annotation batch on a B trace, then return every object in the bucket.
async fn two_run_bucket() -> Bucket {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    let mut cfg = Config { auto_compact_wal_runs: 0, auto_compact_wal_rows: 0, ..Config::default() };
    cfg.s3.prefix = String::new();
    let engine = Kura::open_with_store_and_clock(cfg, store.clone(), Arc::new(SystemClock)).await.unwrap();
    for (tag, trace_base) in [("a", 1u128), ("b", 1_001)] {
        let spans = seed_spans(16)
            .into_iter()
            .map(|mut s| {
                s.trace_id = TraceId(trace_base + (s.trace_id.0 - 1_000));
                s.thread_id = ThreadId(format!("{tag}-{}", s.thread_id.0));
                s
            })
            .collect();
        engine.ingest(SpanBatch { batch_id: Some(tag.into()), spans }).await.unwrap();
    }
    let ann: AnnotationInput = serde_json::from_value(serde_json::json!({
        "trace_id": TraceId(1_001).to_ulid_string(), "key": "correctness", "score": 0.5,
    }))
    .unwrap();
    engine.add_annotations(vec![ann]).await.unwrap();
    engine.shutdown().await;

    let get = |key: String| {
        let store = store.clone();
        async move { store.get(&ObjPath::from(key.as_str())).await.unwrap().bytes().await.unwrap().to_vec() }
    };
    let current = get("CURRENT".into()).await;
    let manifest: Value = serde_json::from_slice(&current).unwrap();
    let mut bucket = Bucket::from([("CURRENT".to_string(), current)]);
    let keys = manifest["live_runs"].as_array().unwrap().iter().chain(manifest["annotation_runs"].as_array().unwrap());
    for key in keys.map(|r| r["object_key"].as_str().unwrap().to_string()).collect::<Vec<_>>() {
        bucket.insert(key.clone(), get(key).await);
    }
    assert_eq!(bucket.len(), 4, "CURRENT, two runs, one annotation batch");
    bucket
}

fn manifest(bucket: &Bucket) -> Value {
    serde_json::from_slice(&bucket["CURRENT"]).unwrap()
}

/// The live run holding run A's traces.
fn run_a(bucket: &Bucket) -> Value {
    let m = manifest(bucket);
    let runs = m["live_runs"].as_array().unwrap();
    runs.iter().find(|r| r["max_thread_id"].as_str().unwrap().starts_with("a-")).unwrap().clone()
}

/// Flip bits across the middle of `[offset, offset+len)` in run A's object; length is unchanged.
fn corrupt_run_a(bucket: &Bucket, offset: u64, len: u64) -> Bucket {
    let mut out = bucket.clone();
    let obj = out.get_mut(run_a(bucket)["object_key"].as_str().unwrap()).unwrap();
    let (lo, hi) = (offset + len / 4, offset + (3 * len / 4).max(len / 4 + 1));
    obj[lo as usize..hi as usize].iter_mut().for_each(|b| *b ^= 0x5a);
    out
}

async fn open(bucket: Bucket) -> Kura {
    open_read_only(bucket.into_iter().collect()).await.expect("read-only engine opens")
}

/// Queries that only need run B (the Bloom filter / id ranges prune run A) keep working.
async fn assert_run_b_unaffected(engine: &Kura, what: &str) {
    let spans = engine.query_trace(TraceId(1_001)).await.unwrap_or_else(|e| panic!("{what}: {e}"));
    assert_eq!(spans.len(), 4, "{what}");
    assert!(spans.iter().all(|s| s.thread_id.0.starts_with("b-")), "{what}");
    let thread = engine.query_thread(&ThreadId("b-thread-01".into())).await;
    assert_eq!(thread.unwrap_or_else(|e| panic!("{what}: {e}")).len(), 8, "{what}");
    engine.query_trace_detail(TraceId(1_003)).await.unwrap_or_else(|e| panic!("{what}: {e}"));
}

#[tokio::test]
async fn corrupt_section_in_one_run_fails_only_the_queries_that_read_it() {
    let bucket = two_run_bucket().await;
    let healthy = open(bucket.clone()).await;
    assert_run_b_unaffected(&healthy, "healthy").await;
    assert_eq!(healthy.query_trace(TraceId(1)).await.unwrap().len(), 4);
    healthy.search(&search("agent:support-triage", Some("agent"))).await.unwrap();
    healthy.shutdown().await;

    let run = run_a(&bucket);
    let ext = |name: &str| (run[name]["offset"].as_u64().unwrap(), run[name]["len"].as_u64().unwrap());
    let filter = MetadataFilter {
        agent: "support-triage".into(),
        status: "ok".into(),
        window_start_ms: 0,
        window_end_ms: i64::MAX,
        top_k: 5,
    };
    let fts_dict = (ext("fts").0, run["fts_dict_len"].as_u64().unwrap());
    for (what, (offset, len)) in [("routes", ext("routes")), ("filter", ext("filter")), ("fts dict", fts_dict), ("cols", ext("cols"))] {
        let engine = open(corrupt_run_a(&bucket, offset, len)).await;
        assert_run_b_unaffected(&engine, what).await;
        match what {
            "routes" => {
                is_corrupt(what, engine.query_trace(TraceId(1)).await);
                is_corrupt(what, engine.query_thread(&ThreadId("a-thread-01".into())).await);
            }
            "filter" => is_corrupt(what, engine.query_filter(&filter).await),
            "fts dict" => is_corrupt(what, engine.search_spans("watchdog", 5).await),
            _ => is_corrupt(what, engine.search(&search("agent:support-triage", Some("agent"))).await),
        }
        // Run A's data itself is intact where the query does not need the corrupt section.
        if what != "routes" {
            assert_eq!(engine.query_trace(TraceId(1)).await.unwrap().len(), 4, "{what}");
        }
        engine.shutdown().await;
    }

    // Parquet row-group bytes: run A's trace fails cleanly, run B's still loads.
    let engine = open(corrupt_run_a(&bucket, 4, ext("routes").0 / 2)).await;
    assert_run_b_unaffected(&engine, "row groups").await;
    is_corrupt("row groups", engine.query_trace(TraceId(1)).await);
    engine.shutdown().await;
}

#[tokio::test]
async fn corrupt_or_miscounted_annotation_batch_fails_only_annotation_reads() {
    let bucket = two_run_bucket().await;
    let key = manifest(&bucket)["annotation_runs"][0]["object_key"].as_str().unwrap().to_string();
    let mut flipped = bucket.clone();
    let obj = flipped.get_mut(&key).unwrap();
    let mid = obj.len() / 2;
    obj[mid..].iter_mut().for_each(|b| *b ^= 0x5a);

    // Regression: a batch that decodes to fewer annotations than `CURRENT` recorded (a bincode
    // length prefix corrupted downwards) used to return the survivors silently.
    let mut miscounted = bucket.clone();
    let mut m = manifest(&bucket);
    m["annotation_runs"][0]["count"] = Value::from(2);
    miscounted.insert("CURRENT".into(), serde_json::to_vec(&m).unwrap());

    for (what, b) in [("flipped", flipped), ("miscounted", miscounted)] {
        let engine = open(b).await;
        is_corrupt(what, engine.list_annotations(None, None, None).await);
        assert_run_b_unaffected(&engine, what).await;
        assert_eq!(engine.query_trace(TraceId(1)).await.unwrap().len(), 4, "{what}");
        engine.shutdown().await;
    }
}

/// Regression: a cols sidecar with fewer rows than the run panicked `/v1/search` with
/// `group_by` (`search.rs: index out of bounds: the len is 40 but the index is 41`); one with
/// more rows, or an FTS dictionary with more rows, answered for rows that do not exist.
#[tokio::test]
async fn sections_whose_row_count_disagrees_with_the_manifest_are_corrupt() {
    let fts_64 = build_fts_v3(&seed_spans(64), 3).unwrap();
    let routes_40 = build_run(seed_spans(40), RunKind::Compacted, |_| "runs/R40.krun".into(), 3).unwrap();
    let r40 = &routes_40.run_ref.routes;
    let replacements = [
        (ObjectRegion::Routes, routes_40.object_bytes[r40.offset as usize..(r40.offset + r40.len) as usize].to_vec()),
        (ObjectRegion::Cols, build_cols_sidecar(&seed_spans(40), 3, &Default::default()).unwrap()),
        (ObjectRegion::Cols, build_cols_sidecar(&seed_spans(64), 3, &Default::default()).unwrap()),
        (ObjectRegion::FtsDict, fts_64.bytes[..fts_64.dict_len as usize].to_vec()),
    ];
    for (region, bytes) in replacements {
        let (object, current) = valid_run().assemble(region, &bytes);
        let engine = open_stored_run(object, current).await.unwrap();
        let grouped = engine.search(&search("watch* AND status:error", Some("model"))).await;
        is_corrupt(&format!("{region:?}"), grouped);
        if region == ObjectRegion::Routes {
            is_corrupt("routes", engine.query_trace(TraceId(1_001)).await);
        } else {
            assert_eq!(engine.query_trace(TraceId(1_001)).await.unwrap().len(), 4);
        }
        engine.shutdown().await;
        // Every other read path too (this is where the short cols sidecar used to panic).
        query_corrupted_run(region, &bytes).await;
    }
}

/// Regression: extents in `CURRENT` are added to offsets read from sidecars. With
/// `parquet.offset` near `u64::MAX` the uncached row-group and column-window reads overflowed
/// (`attempt to add with overflow` in debug builds); FTS extents that cut into the postings
/// blob made the reader decode another section's bytes as posting bitmaps.
#[tokio::test]
async fn hostile_extents_in_current_fail_cleanly() {
    let (object, current) = valid_run().assemble(ObjectRegion::Data, &valid_run().data);
    let base: Value = serde_json::from_slice(&current).unwrap();
    let dict_len = base["live_runs"][0]["fts_dict_len"].as_u64().unwrap();
    let edits: [(&str, &str, Value); 4] = [
        ("parquet", "offset", Value::from(u64::MAX - 8)),
        ("fts", "len", Value::from(dict_len + 16)),
        ("fts", "len", Value::from(dict_len - 1)),
        ("routes", "offset", Value::from(u64::MAX - 2)),
    ];
    for (extent, field, value) in edits {
        let mut m = base.clone();
        m["live_runs"][0][extent][field] = value.clone();
        let engine = open_stored_run(object.clone(), serde_json::to_vec(&m).unwrap()).await.unwrap();
        let what = format!("{extent}.{field}={value}");
        let phrase = engine.search(&search("\"cannot help\" OR *heck*", None)).await;
        let term = engine.search(&search("watchdog", Some("agent"))).await;
        let trace = engine.query_trace_detail(TraceId(1_001)).await;
        match extent {
            "fts" => {
                is_corrupt(&what, term);
                assert!(trace.is_ok(), "{what}: trace loads do not read the FTS index");
            }
            _ => {
                is_corrupt(&format!("{what} phrase"), phrase);
                is_corrupt(&format!("{what} term"), term);
                is_corrupt(&format!("{what} trace"), trace);
            }
        }
        engine.shutdown().await;
    }
}

#[tokio::test]
async fn mutated_run_regions_never_panic_any_query() {
    let mut rng = Rng::new(0x5801);
    let run = valid_run();
    for _ in 0..budget(6) {
        for region in ObjectRegion::ALL {
            let zstd = !matches!(region, ObjectRegion::Data | ObjectRegion::FtsPostings);
            let bytes = corrupt(&mut rng, run.region(region), zstd, &run.filter);
            query_corrupted_run(region, &bytes).await;
        }
    }
}

#[tokio::test]
async fn mutated_manifests_never_panic_any_query() {
    let mut rng = Rng::new(0x5802);
    let (object, current) = valid_run().assemble(ObjectRegion::Data, &valid_run().data);
    let base: Value = serde_json::from_slice(&current).unwrap();
    const FIELDS: [&str; 13] = [
        "routes", "filter", "fts", "cols", "parquet", "row_count", "fts_dict_len", "object_bytes",
        "min_trace_id", "max_thread_id", "trace_bloom", "thread_bloom", "routes_bloom_len",
    ];
    const VALUES: [u64; 7] = [0, 1, 7, 4_096, u32::MAX as u64, 1 << 40, u64::MAX];
    for _ in 0..budget(30) {
        let mut m = base.clone();
        let run = &mut m["live_runs"][0];
        for _ in 0..1 + rng.below(2) {
            let field = *rng.pick(&FIELDS);
            let value = Value::from(*rng.pick(&VALUES));
            match &mut run[field] {
                Value::Object(ext) if ext.contains_key("offset") => {
                    ext[*rng.pick(&["offset", "len"])] = value;
                }
                Value::Object(bloom) => {
                    bloom["bits"] = Value::from(*rng.pick(&["", "AAAA", "//////////8="]));
                    bloom["num_hashes"] = Value::from(rng.below(256));
                }
                slot => *slot = value,
            }
        }
        query_stored_run(object.clone(), serde_json::to_vec(&m).unwrap()).await;
    }
}

/// Regression: the footer cached in the routes sidecar reached `ParquetRecordBatchReaderBuilder`
/// (trace/thread loads, trace detail, FTS fallback, compaction) without `parquet_guard`, and a
/// footer whose length field covered only its tail let a validated prefix hide a second footer.
#[tokio::test]
async fn hostile_footer_cached_in_routes_fails_every_reader_cleanly() {
    let run = valid_run();
    let (routes, _) = decode_routes_sidecar(&run.routes).unwrap();
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/fuzz/regressions/krun_sidecars/parquet-thrift-footer-type-confusion-alloc");
    let mut confused = std::fs::read(path).unwrap()[2..].to_vec();
    let meta_len = (confused.len() - 8) as u32;
    confused[meta_len as usize..meta_len as usize + 4].copy_from_slice(&meta_len.to_le_bytes());
    let deep = deep_schema_footer(200_000);
    let good_meta = &routes.parquet_footer_bytes[..routes.parquet_footer_bytes.len() - 8];
    // `[valid metadata | deep metadata | len(deep) | PAR1]`: `parquet` reads only the tail.
    let split = [good_meta, &deep[..deep.len() - 8], &deep[deep.len() - 8..]].concat();
    for (what, footer) in [("type confusion", confused), ("deep schema", deep), ("split footer", split)] {
        let mut r = routes.clone();
        r.parquet_len = r.parquet_footer_offset + footer.len() as u64;
        r.parquet_footer_bytes = footer;
        let (object, current) = run.assemble(ObjectRegion::Routes, &encode_routes_sidecar(&r, 3).unwrap());
        let engine = open_stored_run(object, current).await.unwrap();
        is_corrupt(what, engine.query_trace(TraceId(1_001)).await);
        is_corrupt(what, engine.query_trace_detail(TraceId(1_001)).await);
        is_corrupt(what, engine.query_thread(&ThreadId("thread-01".into())).await);
        engine.shutdown().await;
    }
}

/// Regression: count checks ran inside the decode closure, so only a cold cache saw them. A warm
/// entry read under a `CURRENT` whose counts changed (replica refresh) must still fail.
#[tokio::test]
async fn count_checks_hold_on_a_warm_cache() {
    let (object, current) = valid_object_and_manifest();
    let mut run: RunRef = serde_json::from_value(manifest(&Bucket::from([("CURRENT".into(), current)]))["live_runs"][0].clone()).unwrap();
    let anns: Vec<Annotation> = serde_json::from_value(serde_json::json!([
        {"id": "01A", "trace_id": TraceId(1_001).to_ulid_string(), "key": "k", "score": 0.5, "source": "api", "created_at_ms": 1},
    ]))
    .unwrap();
    let kannot = encode_annotations_zstd(&anns, 3).unwrap();
    let mut m: Manifest = serde_json::from_value(serde_json::json!({
        "version": 2, "generation": 1, "fence_nonce": "n", "live_runs": [], "recent_receipts": [],
        "annotation_runs": [{"id": "A", "object_key": "annotations/A.kannot", "object_bytes": kannot.len(), "count": 1, "created_at_ms": 1}],
    }))
    .unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    store.put(&ObjPath::from(run.object_key.as_str()), object.into()).await.unwrap();
    store.put(&ObjPath::from("annotations/A.kannot"), kannot.into()).await.unwrap();
    let io = RunIo::with_shared_store(store, "", 64 << 20, None, 0, Arc::new(Metrics::default())).unwrap();
    load_routes(&io, &run).await.unwrap();
    load_cols(&io, &run).await.unwrap();
    load_fts(&io, &run).await.unwrap();
    assert_eq!(load_all_annotations(&io, &m).await.unwrap().len(), 1);

    run.row_count += 1;
    m.annotation_runs[0].count = 2;
    is_corrupt("routes", load_routes(&io, &run).await);
    is_corrupt("cols", load_cols(&io, &run).await);
    is_corrupt("fts", load_fts(&io, &run).await.map(|idx| idx.row_count()));
    is_corrupt("annotations", load_all_annotations(&io, &m).await);
}
