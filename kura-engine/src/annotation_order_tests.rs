//! Property and regression tests for commit-order "latest wins" on annotations.
//!
//! - Merge-order invariance: any split of a commit history into `.kannot` objects, merged in any
//!   tree and any order (through the real v3 codec), picks the same winners as applying every
//!   batch one by one in commit order.
//! - Idempotence: re-merging merged objects, or applying the same batch twice, changes nothing.
//! - Clock independence: a later commit wins even when its writer's clock is behind.
//! - Backward compatibility: `.kannot` v1/v2 bytes written before commit positions still decode
//!   and merge with v3 objects.
//! - `source`: different sources never replace each other; search and trajectory match if any
//!   source matches, aggregate uses the newest commit across sources.
//!
//! Raise the budget with `KURA_FUZZ_ITERS=<n>` and pick a seed with `KURA_FUZZ_SEED=<u64>`.

use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

use crate::annotation_order::{
    apply_commit_gen, decode_annotations_zstd, effective_annotations, encode_annotations_zstd,
    encode_stamped_annotations_zstd,
};
use crate::catalog::{AnnotationRunRef, Clock, Manifest};
use crate::engine::{Config, Kura};
use crate::gdpr_delete_tests::{span, CurrentPut, HoldingStore, PREFIX as GDPR_PREFIX};
use crate::model::{
    AggregateGrain, AggregateRequest, Annotation, AnnotationInput, KuraError, ScoreCmp,
    ScoreFilter, SearchCountMode, SearchRequest, SearchReturnMode, SpanBatch, TraceId,
    TracePatternQuery,
};

struct Rng(u64);

impl Rng {
    fn new(salt: u64) -> Self {
        let seed = std::env::var("KURA_FUZZ_SEED")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(0x4b55_5241_2026_1203);
        Rng((seed ^ salt.wrapping_mul(0x9E37_79B9_7F4A_7C15)) | 1)
    }
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n.max(1) as u64) as usize
    }
    fn pick<T: Copy>(&mut self, xs: &[T]) -> T {
        xs[self.below(xs.len())]
    }
    fn shuffle<T>(&mut self, xs: &mut [T]) {
        for i in (1..xs.len()).rev() {
            xs.swap(i, self.below(i + 1));
        }
    }
}

fn budget(default: usize) -> usize {
    let mult = std::env::var("KURA_FUZZ_ITERS").ok().and_then(|v| v.parse().ok()).unwrap_or(1usize);
    default * mult.max(1)
}

const TRACE_A: &str = "01JDQ7Z8M0000000000000TRCA";
const TRACE_B: &str = "01JDQ7Z8M0000000000000TRCB";

fn ann(id: &str, trace: Option<&str>, span: Option<&str>, thread: Option<&str>, key: &str, source: &str, score: f64, ts: i64) -> Annotation {
    Annotation {
        id: id.into(),
        trace_id: trace.map(Into::into),
        span_id: span.map(Into::into),
        thread_id: thread.map(Into::into),
        key: key.into(),
        score: Some(score),
        label: None,
        comment: None,
        source: source.into(),
        created_at_ms: ts,
        commit_gen: 0,
        batch_index: 0,
    }
}

/// Comparable projection: everything that identifies a record and its position.
type Proj = (String, u64, u32, i64, Option<u64>, String, String);

fn proj(v: &[Annotation]) -> Vec<Proj> {
    v.iter()
        .map(|a| (a.id.clone(), a.commit_gen, a.batch_index, a.created_at_ms, a.score.map(f64::to_bits), a.key.clone(), a.source.clone()))
        .collect()
}

fn concat(objs: &[Vec<Annotation>]) -> Vec<Annotation> {
    objs.iter().flatten().cloned().collect()
}

/// What the engine does for a raw `POST /v1/annotations` batch: encode v1/v2, then (on load)
/// decode and stamp the generation `publish_annotations` recorded in the ref.
fn publish_raw(items: &[Annotation], commit_gen: Option<u64>) -> Vec<Annotation> {
    let bytes = encode_annotations_zstd(items, 3).unwrap();
    let (mut out, _) = decode_annotations_zstd(&bytes).unwrap();
    let ann_ref = AnnotationRunRef {
        id: "r".into(),
        object_key: "k".into(),
        object_bytes: bytes.len() as u64,
        count: out.len() as u32,
        created_at_ms: 0,
        commit_gen,
    };
    apply_commit_gen(&mut out, &ann_ref);
    out
}

/// What compaction does: keep the winners and write them back through the v3 codec.
fn compact(objs: &[Vec<Annotation>]) -> Vec<Annotation> {
    let merged = effective_annotations(&concat(objs));
    let bytes = encode_stamped_annotations_zstd(&merged, 3).unwrap();
    decode_annotations_zstd(&bytes).unwrap().0
}

/// Independent oracle: walk every record in commit order (legacy first by
/// `(created_at_ms, batch_index, id)`, then `(commit_gen, batch_index)`) and overwrite per
/// `(target, lowercase key, lowercase source)`.
fn apply_in_commit_order(all: &[Annotation]) -> Vec<Annotation> {
    let mut sorted: Vec<&Annotation> = all.iter().collect();
    sorted.sort_by(|x, y| {
        let k = |a: &Annotation| (a.commit_gen, if a.commit_gen == 0 { a.created_at_ms } else { 0 }, a.batch_index, a.id.clone());
        k(x).cmp(&k(y))
    });
    let mut state: HashMap<_, (usize, Annotation)> = HashMap::new();
    for (pos, a) in sorted.into_iter().enumerate() {
        let ident = (
            a.trace_id.clone(),
            a.span_id.clone(),
            a.thread_id.clone(),
            a.key.to_ascii_lowercase(),
            a.source.to_ascii_lowercase(),
        );
        state.insert(ident, (pos, a.clone()));
    }
    let mut winners: Vec<(usize, Annotation)> = state.into_values().collect();
    winners.sort_by_key(|(pos, _)| *pos);
    winners.into_iter().map(|(_, a)| a).collect()
}

/// A random commit history: optional legacy batches (no `commit_gen`), then positioned batches
/// at strictly increasing generations with gaps. Writer clocks tie and run backwards.
fn random_history(rng: &mut Rng, iter: usize) -> Vec<Vec<Annotation>> {
    let targets: [(Option<&str>, Option<&str>, Option<&str>); 6] = [
        (Some(TRACE_A), None, None),
        (Some(TRACE_A), Some("01JDQ7Z8M0000000000000SPN1"), None),
        (Some(TRACE_B), None, Some("th-1")),
        (Some(TRACE_B), Some("01JDQ7Z8M0000000000000SPN2"), None),
        (None, None, Some("th-1")),
        (None, None, Some("th-2")),
    ];
    let keys = ["correctness", "Correctness", "tone"];
    let sources = ["judge", "JUDGE", "human"];
    let clocks = [5_000i64, 5_000, 4_997, 5_003, 1_000];
    let mut g = rng.below(4) as u64 + 1;
    let n_legacy = if rng.below(3) == 0 { 1 + rng.below(3) } else { 0 };
    let n_batches = 1 + rng.below(8);
    let mut out = Vec::new();
    for b in 0..n_legacy + n_batches {
        let ts = rng.pick(&clocks);
        let items: Vec<Annotation> = (0..1 + rng.below(5))
            .map(|i| {
                let (t, s, th) = rng.pick(&targets);
                let id = format!("01JDQ7Z8M0{iter:04}{b:03}{i:03}{:06}", rng.below(1_000_000));
                ann(&id, t, s, th, rng.pick(&keys), rng.pick(&sources), rng.below(100) as f64 / 100.0, ts)
            })
            .collect();
        let commit = (b >= n_legacy).then(|| {
            g += 1 + rng.below(3) as u64;
            g
        });
        out.push(publish_raw(&items, commit));
    }
    out
}

#[test]
fn merge_order_compaction_and_duplicates_never_change_winners() {
    let mut rng = Rng::new(19);
    for iter in 0..budget(400) {
        let mut pool = random_history(&mut rng, iter);
        let expected = proj(&apply_in_commit_order(&concat(&pool)));
        let check = |pool: &[Vec<Annotation>], rng: &mut Rng, what: &str| {
            let mut objs = pool.to_vec();
            rng.shuffle(&mut objs);
            assert_eq!(proj(&effective_annotations(&concat(&objs))), expected, "iter {iter}: {what}");
        };
        check(&pool, &mut rng, "initial, shuffled");
        if pool.len() == 1 {
            pool[0] = compact(&pool); // a single raw batch can hold duplicate keys
        }
        while pool.len() > 1 {
            // Sometimes apply a batch twice (a duplicate reference to the same records).
            if rng.below(4) == 0 {
                let dup = pool[rng.below(pool.len())].clone();
                pool.push(dup);
                check(&pool, &mut rng, "duplicate batch");
            }
            // Merge a random subset, in random order, through the v3 codec.
            rng.shuffle(&mut pool);
            let take = 2 + rng.below(pool.len() - 1);
            let mut group: Vec<Vec<Annotation>> = pool.drain(..take).collect();
            rng.shuffle(&mut group);
            let merged = compact(&group);
            let at = rng.below(pool.len() + 1);
            pool.insert(at, merged);
            check(&pool, &mut rng, "after merge");
        }
        assert_eq!(proj(&pool[0]), expected, "iter {iter}: fully compacted object holds exactly the winners");
        let again = compact(&[pool[0].clone(), pool[0].clone()]);
        assert_eq!(proj(&again), expected, "iter {iter}: re-merging merged data is a no-op");
    }
}

#[test]
fn same_millisecond_batches_keep_their_winner_through_any_compaction() {
    // Two batches stamped in the same millisecond score the same trace; B committed later.
    let a = publish_raw(&[ann("01JDQ7Z8M0AAAAAAAAAAAAAAAZ", Some(TRACE_A), None, None, "correctness", "judge", 0.81, 7_000)], Some(7));
    let b = publish_raw(&[ann("01JDQ7Z8M0AAAAAAAAAAAAAAA0", Some(TRACE_A), None, None, "correctness", "judge", 0.79, 7_000)], Some(8));
    let winner = |objs: &[Vec<Annotation>]| effective_annotations(&concat(objs))[0].score;
    for objs in [vec![a.clone(), b.clone()], vec![b.clone(), a.clone()]] {
        assert_eq!(winner(&objs), Some(0.79));
        assert_eq!(compact(&objs)[0].score, Some(0.79));
    }
    let (ca, cb) = (compact(&[a.clone()]), compact(&[b.clone()]));
    assert_eq!(winner(&[cb.clone(), ca.clone()]), Some(0.79));
    assert_eq!(winner(&[compact(&[cb, a]), ca]), Some(0.79));
}

#[test]
fn later_commit_wins_even_when_its_writer_clock_is_behind() {
    // Writer A scores at its 12:00:05 (gen 5); writer B, 3s behind, re-scores at 12:00:02 (gen 9).
    let (t5, t2) = (1_700_000_005_000, 1_700_000_002_000);
    let a = publish_raw(&[ann("01JDQ7Z8M0AAAAAAAAAAAAAAA1", Some(TRACE_A), None, None, "correctness", "judge", 0.2, t5)], Some(5));
    let b = publish_raw(&[ann("01JDQ7Z8M0AAAAAAAAAAAAAAA2", Some(TRACE_A), None, None, "Correctness", "Judge", 0.9, t2)], Some(9));
    for objs in [vec![a.clone(), b.clone()], vec![b.clone(), a.clone()], vec![compact(&[b.clone(), a.clone()])]] {
        let eff = effective_annotations(&concat(&objs));
        assert_eq!(eff.len(), 1);
        assert_eq!((eff[0].score, eff[0].commit_gen), (Some(0.9), 9));
    }
}

#[test]
fn different_sources_never_replace_each_other() {
    let human = publish_raw(&[ann("01JDQ7Z8M0AAAAAAAAAAAAAAA1", Some(TRACE_A), None, None, "correctness", "human", 0.9, 1)], Some(2));
    let judge = publish_raw(&[ann("01JDQ7Z8M0AAAAAAAAAAAAAAA2", Some(TRACE_A), None, None, "correctness", "llm-judge", 0.3, 1)], Some(3));
    let eff = effective_annotations(&concat(&[judge, human]));
    let got: Vec<(&str, Option<f64>)> = eff.iter().map(|a| (a.source.as_str(), a.score)).collect();
    assert_eq!(got, vec![("human", Some(0.9)), ("llm-judge", Some(0.3))], "oldest commit first");
}

// `.kannot` objects captured from the encoder before commit positions existed (commit c095502).
// v1: two trace items (judge 0.2 "bad", human 0.4), both at 1_700_000_005_000.
const LEGACY_V1_HEX: &str = "28b52ffd600b00650300c4044b52414e0001000002001a0030314a4451375a384d30413154524345000b00636f72726563746e657373019a99c93f0103006261640005006a75646765887be5cf8b0132d93f0068756d616e0d0040f41e8a114897c1100f7001a381a0c0608083a2bc0ba407180f0009";
// v2: "Correctness"/"Judge" 0.9 "good" on the same trace (same ms), plus a thread label.
const LEGACY_V2_HEX: &str = "28b52ffd600200ed040054074b52414e0002001a0030314a4451375a384d304231015452434500000b00436f72726563746e65737301cdccec3f010400676f6f640005004a75646765887be5cf8b010000424232000001090074682d6c65676163796672757374726174696f6e00010300796573737761726da077e5cf8b01000010006f28c4cd503826e8e860073b0033f80f8601a381a0c0c0800b467918480f104107576704";

fn unhex(s: &str) -> Vec<u8> {
    (0..s.len()).step_by(2).map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap()).collect()
}

fn magic_of(bytes: &[u8]) -> Vec<u8> {
    zstd::stream::decode_all(bytes).unwrap()[..8].to_vec()
}

#[test]
fn legacy_v1_v2_objects_decode_and_merge_with_v3() {
    let (v1, _) = decode_annotations_zstd(&unhex(LEGACY_V1_HEX)).unwrap();
    let (v2, _) = decode_annotations_zstd(&unhex(LEGACY_V2_HEX)).unwrap();
    let trace = "01JDQ7Z8M0000000000000TRCE";
    assert_eq!(v1.len(), 2);
    assert_eq!((v1[0].trace_id.as_deref(), v1[0].thread_id.as_deref()), (Some(trace), None));
    assert_eq!((v1[0].score, v1[0].label.as_deref(), v1[0].source.as_str()), (Some(0.2), Some("bad"), "judge"));
    assert_eq!((v1[1].score, v1[1].source.as_str()), (Some(0.4), "human"));
    assert_eq!(v2.len(), 2);
    assert_eq!((v2[0].key.as_str(), v2[0].score, v2[0].label.as_deref()), ("Correctness", Some(0.9), Some("good")));
    assert_eq!((v2[1].trace_id.as_deref(), v2[1].thread_id.as_deref()), (None, Some("th-legacy")));
    let positions: Vec<(u64, u32)> = v1.iter().chain(&v2).map(|a| (a.commit_gen, a.batch_index)).collect();
    assert_eq!(positions, vec![(0, 0), (0, 1), (0, 0), (0, 1)], "legacy records: gen 0, index in object");

    // Legacy refs carry no `commit_gen`, so loading leaves them at gen 0.
    let ann_ref = AnnotationRunRef { id: "r".into(), object_key: "k".into(), object_bytes: 0, count: 2, created_at_ms: 0, commit_gen: None };
    let mut loaded = v1.clone();
    apply_commit_gen(&mut loaded, &ann_ref);
    assert_eq!(proj(&loaded), proj(&v1));

    // Same identity (key/source are case-insensitive), same millisecond, same index: the id
    // decides deterministically, in any order and after any compaction.
    let legacy_eff = |objs: &[Vec<Annotation>]| {
        let eff = effective_annotations(&concat(objs));
        eff.iter().find(|a| a.source.eq_ignore_ascii_case("judge")).map(|a| a.score)
    };
    assert_eq!(legacy_eff(&[v1.clone(), v2.clone()]), Some(Some(0.9)));
    assert_eq!(legacy_eff(&[v2.clone(), v1.clone()]), Some(Some(0.9)));
    assert_eq!(legacy_eff(&[compact(&[v2.clone()]), compact(&[v1.clone()])]), Some(Some(0.9)));

    // A post-upgrade batch wins over every legacy record even with an older wall clock.
    let new = publish_raw(&[ann("01AAAAAAAAAAAAAAAAAAAAAAAA", Some(trace), None, None, "correctness", "judge", 0.5, 1)], Some(3));
    let history = [v1.clone(), v2.clone(), new.clone()];
    let expected = proj(&apply_in_commit_order(&concat(&history)));
    for objs in [history.to_vec(), vec![new.clone(), compact(&[v2.clone(), v1.clone()])], vec![compact(&[new, v1, v2])]] {
        let eff = effective_annotations(&concat(&objs));
        assert_eq!(proj(&eff), expected);
        assert_eq!(eff.iter().filter(|a| a.source.eq_ignore_ascii_case("judge")).map(|a| a.score).collect::<Vec<_>>(), vec![Some(0.5)]);
        assert_eq!(eff.len(), 3, "human 0.4, thread label, judge 0.5");
    }

    // Raw batches keep writing v1/v2 (readable by older replicas); only rewrites use v3.
    let trace_only = [ann("01A", Some(trace), None, None, "k", "s", 1.0, 1)];
    let with_thread = [ann("01B", None, None, Some("th"), "k", "s", 1.0, 1)];
    assert_eq!(magic_of(&encode_annotations_zstd(&trace_only, 3).unwrap()), b"KRAN\x00\x01\x00\x00");
    assert_eq!(magic_of(&encode_annotations_zstd(&with_thread, 3).unwrap()), b"KRAN\x00\x02\x00\x00");
    assert_eq!(magic_of(&encode_stamped_annotations_zstd(&trace_only, 3).unwrap()), b"KRAN\x00\x03\x00\x00");
}

struct FakeClock(AtomicI64);

impl Clock for FakeClock {
    fn now_ms(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }
}

fn config(prefix: &str) -> Config {
    let mut cfg = Config::default();
    cfg.s3.prefix = prefix.into();
    cfg.auto_compact_wal_runs = 0;
    cfg
}

fn score(trace: u128, span: Option<u128>, key: &str, value: f64, source: &str) -> AnnotationInput {
    AnnotationInput {
        trace_id: Some(TraceId(trace).to_ulid_string()),
        span_id: span.map(|s| crate::model::SpanId(s).to_ulid_string()),
        key: key.into(),
        score: Some(value),
        source: source.into(),
        ..Default::default()
    }
}

async fn search_count(kura: &Kura, q: &str) -> u64 {
    let req = SearchRequest { q: q.into(), limit: 10, count: SearchCountMode::Exact, group_by: None, return_mode: SearchReturnMode::Traces };
    kura.search(&req).await.unwrap().total_matches
}

/// Trace-grain average of `key` over every trace that has it.
async fn trace_avg(kura: &Kura, key: &str) -> Option<f64> {
    let req = AggregateRequest { grain: AggregateGrain::Traces, score_keys: vec![key.into()], limit: 100, ..Default::default() };
    let res = kura.aggregate(&req).await.unwrap();
    assert_eq!(res.rows.len(), 1);
    res.rows[0].avg_scores.get(key).copied()
}

/// End to end: writer A scores, fails over to writer B whose clock is 3s behind, B re-scores.
/// B's score wins everywhere, before and after compaction.
#[tokio::test]
async fn failover_to_writer_with_slower_clock_rescore_wins() {
    let store: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let clock_a = Arc::new(FakeClock(AtomicI64::new(1_700_000_005_000)));
    let a = Kura::open_with_store_and_clock(config("ann-order"), store.clone(), clock_a).await.unwrap();
    a.ingest(SpanBatch { batch_id: Some("t1".into()), spans: vec![span(1, 1)] }).await.unwrap();
    let rec_a = a.add_annotations(vec![score(1, None, "correctness", 0.2, "judge")]).await.unwrap();
    assert_eq!(a.pin_manifest().annotation_runs[0].commit_gen, Some(rec_a.generation));

    let clock_b = Arc::new(FakeClock(AtomicI64::new(1_700_000_002_000)));
    let b = Kura::open_with_store_and_clock(config("ann-order"), store.clone(), clock_b).await.unwrap();
    let rec_b = b.add_annotations(vec![score(1, None, "Correctness", 0.9, "Judge")]).await.unwrap();
    assert!(rec_b.generation > rec_a.generation);
    let raw = b.pin_manifest().annotation_runs.clone();
    assert_eq!(raw.iter().map(|r| r.commit_gen).collect::<Vec<_>>(), vec![Some(rec_a.generation), Some(rec_b.generation)]);

    for phase in ["before compaction", "after compaction"] {
        let listed = b.list_annotations(None, None, None).await.unwrap();
        assert_eq!(listed.len(), 1, "{phase}");
        assert_eq!((listed[0].score, listed[0].created_at_ms), (Some(0.9), 1_700_000_002_000), "{phase}");
        assert_eq!(search_count(&b, "score.correctness:>0.8").await, 1, "{phase}");
        assert_eq!(search_count(&b, "score.correctness:<0.5").await, 0, "{phase}");
        assert_eq!(trace_avg(&b, "correctness").await, Some(0.9), "{phase}");
        b.compact_all().await.unwrap();
        assert_eq!(b.pin_manifest().annotation_runs.len(), 1);
        assert_eq!(b.pin_manifest().annotation_runs[0].commit_gen, None, "rewrites carry per-record positions");
    }
    b.shutdown().await;
}

/// `source` rule across every reader: identity is `(target, key, source)`; search and trajectory
/// match if any source's current annotation matches; aggregate uses the newest commit across
/// sources (span roll-ups count each span once); the DuckDB snapshot has one row per source.
#[tokio::test]
async fn multi_source_rule_agrees_across_search_aggregate_trajectory_and_duckdb() {
    let store: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let clock = Arc::new(FakeClock(AtomicI64::new(1_700_000_000_000)));
    let k = Kura::open_with_store_and_clock(config("ann-src"), store, clock).await.unwrap();
    k.ingest(SpanBatch { batch_id: Some("b".into()), spans: vec![span(1, 1), span(2, 21), span(2, 22)] }).await.unwrap();

    k.add_annotations(vec![score(1, None, "correctness", 0.9, "human")]).await.unwrap();
    k.add_annotations(vec![score(1, None, "correctness", 0.3, "llm-judge")]).await.unwrap();
    // Trace 2: span 21 scored by human 1.0 then judge 0.0; span 22 by judge 0.5.
    k.add_annotations(vec![score(2, Some(21), "helpfulness", 1.0, "human")]).await.unwrap();
    k.add_annotations(vec![score(2, Some(21), "helpfulness", 0.0, "judge"), score(2, Some(22), "helpfulness", 0.5, "judge")]).await.unwrap();

    let trace1 = TraceId(1).to_ulid_string();
    let listed = k.list_annotations(Some(&trace1), None, None).await.unwrap();
    let got: Vec<(&str, Option<f64>)> = listed.iter().map(|a| (a.source.as_str(), a.score)).collect();
    assert_eq!(got, vec![("llm-judge", Some(0.3)), ("human", Some(0.9))], "both sources survive, newest first");

    assert_eq!(search_count(&k, "score.correctness:<0.5").await, 1, "llm-judge matches");
    assert_eq!(search_count(&k, "score.correctness:>0.8").await, 1, "human matches");
    assert_eq!(trace_avg(&k, "correctness").await, Some(0.3), "aggregate: newest commit across sources");
    assert_eq!(trace_avg(&k, "helpfulness").await, Some(0.25), "span roll-up: (0.0 + 0.5) / 2, each span once");

    let traj = |cmp: ScoreCmp, value: f64| TracePatternQuery {
        score_filter: Some(ScoreFilter { key: Some("correctness".into()), cmp: Some(cmp), value: Some(value), label: None }),
        limit: 10,
        ..Default::default()
    };
    let hits = |r: crate::model::TracePatternResponse| r.hits.into_iter().map(|h| h.trace_id).collect::<Vec<_>>();
    assert!(hits(k.query_traces(&traj(ScoreCmp::Lt, 0.5)).await.unwrap()).contains(&trace1));
    assert!(hits(k.query_traces(&traj(ScoreCmp::Gt, 0.8)).await.unwrap()).contains(&trace1));

    let parquet = k.export_annotations_parquet().await.unwrap();
    let reader = parquet::file::reader::SerializedFileReader::new(bytes::Bytes::from(parquet)).unwrap();
    use parquet::file::reader::FileReader;
    assert_eq!(reader.metadata().file_metadata().num_rows(), 5, "one row per (target, key, source)");

    // The human re-scores trace 1: now the newest commit, so aggregate follows it.
    k.add_annotations(vec![score(1, None, "correctness", 0.95, "human")]).await.unwrap();
    assert_eq!(trace_avg(&k, "correctness").await, Some(0.95));

    // A later label-only annotation from another source does not clear an earlier source's score:
    // aggregate picks the newest commit that carries a score for `avg_scores` and the newest commit
    // that carries a label for `group_by: ["label.<key>"]`.
    k.add_annotations(vec![AnnotationInput {
        trace_id: Some(trace1.clone()),
        key: "correctness".into(),
        score: None,
        label: Some("reviewed".into()),
        source: "qa".into(),
        ..Default::default()
    }])
    .await
    .unwrap();
    let agg = k
        .aggregate(&AggregateRequest {
            grain: AggregateGrain::Traces,
            group_by: vec!["label.correctness".into()],
            score_keys: vec!["correctness".into()],
            limit: 100,
            ..Default::default()
        })
        .await
        .unwrap();
    let reviewed = agg
        .rows
        .iter()
        .find(|r| r.group.get("label.correctness").map(String::as_str) == Some("reviewed"))
        .expect("trace 1 should group under label.correctness=reviewed");
    assert_eq!(reviewed.avg_scores.get("correctness").copied(), Some(0.95));

    k.compact_all().await.unwrap();
    assert_eq!(trace_avg(&k, "correctness").await, Some(0.95));
    assert_eq!(trace_avg(&k, "helpfulness").await, Some(0.25));
    assert_eq!(k.list_annotations(Some(&trace1), None, None).await.unwrap().len(), 3);
    k.shutdown().await;
}

/// Upgrading with pre-#19 legacy batches (`commit_gen: None`) at the same millisecond must keep
/// the later manifest batch's winner even when it sits at a smaller batch-local index and smaller
/// ULID, both before and after v3 compaction and reload.
#[tokio::test]
async fn legacy_same_ms_batches_preserve_manifest_order_before_and_after_compaction() {
    use object_store::path::Path as ObjPath;
    use object_store::{ObjectStore, PutPayload};

    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let prefix = "ann-legacy-tie";
    let clock = Arc::new(FakeClock(AtomicI64::new(1_700_000_000_000)));
    let k = Kura::open_with_store_and_clock(config(prefix), store.clone(), clock.clone()).await.unwrap();
    k.ingest(SpanBatch { batch_id: Some("b".into()), spans: vec![span(1, 1), span(2, 2)] }).await.unwrap();
    k.shutdown().await;

    let t1 = TraceId(1).to_ulid_string();
    let t2 = TraceId(2).to_ulid_string();
    // Earlier batch: trace 1 sits at index 1 with a larger ULID and score 0.81.
    let batch1 = encode_annotations_zstd(
        &[
            ann("01JDQ7Z8M00000000000000001", Some(&t2), None, None, "other", "judge", 0.5, 5_000),
            ann("01JDQ7Z8M0ZZZZZZZZZZZZZZZZ", Some(&t1), None, None, "correctness", "judge", 0.81, 5_000),
        ],
        3,
    )
    .unwrap();
    // Later batch: trace 1 sits at index 0 with a smaller ULID and score 0.79 (same ms).
    // Include an earlier-ms record at a higher legacy ordinal so v3 stores it before trace 1.
    let batch2 = encode_annotations_zstd(
        &[
            ann("01JDQ7Z8M00000000000000000", Some(&t1), None, None, "correctness", "judge", 0.79, 5_000),
            ann("01JDQ7Z8M00000000000000002", Some(&t2), None, None, "early", "judge", 0.1, 1_000),
        ],
        3,
    )
    .unwrap();
    let key1 = format!("{prefix}/annotations/legacy-1.kannot");
    let key2 = format!("{prefix}/annotations/legacy-2.kannot");
    store.put(&ObjPath::from(key1.as_str()), PutPayload::from(batch1.clone())).await.unwrap();
    store.put(&ObjPath::from(key2.as_str()), PutPayload::from(batch2.clone())).await.unwrap();

    let cur_path = ObjPath::from(format!("{prefix}/CURRENT"));
    let raw = store.get(&cur_path).await.unwrap().bytes().await.unwrap();
    let mut manifest: Manifest = serde_json::from_slice(&raw).unwrap();
    manifest.annotation_runs = vec![
        AnnotationRunRef {
            id: "legacy-1".into(),
            object_key: key1,
            object_bytes: batch1.len() as u64,
            count: 2,
            created_at_ms: 5_000,
            commit_gen: None,
        },
        AnnotationRunRef {
            id: "legacy-2".into(),
            object_key: key2,
            object_bytes: batch2.len() as u64,
            count: 2,
            created_at_ms: 5_000,
            commit_gen: None,
        },
    ];
    let updated = serde_json::to_vec(&manifest).unwrap();
    store.put(&cur_path, PutPayload::from(updated)).await.unwrap();

    let k2 = Kura::open_with_store_and_clock(config(prefix), store.clone(), clock.clone()).await.unwrap();
    let check_winner = |listed: &[Annotation], phase: &str| {
        let w = listed.iter().find(|a| a.key == "correctness").expect(phase);
        assert_eq!(w.score, Some(0.79), "{phase}: later legacy batch must keep winning");
    };
    check_winner(&k2.list_annotations(Some(&t1), None, None).await.unwrap(), "before compaction");
    assert_eq!(trace_avg(&k2, "correctness").await, Some(0.79));
    k2.compact_all().await.unwrap();
    check_winner(&k2.list_annotations(Some(&t1), None, None).await.unwrap(), "after compaction");
    k2.shutdown().await;

    // Reopen fresh from the compacted v3 object: persisted legacy ordinals must stay intact.
    let k3 = Kura::open_with_store_and_clock(config(prefix), store, clock).await.unwrap();
    check_winner(&k3.list_annotations(Some(&t1), None, None).await.unwrap(), "after reopen");
    assert_eq!(trace_avg(&k3, "correctness").await, Some(0.79));
    k3.shutdown().await;
}

/// If `publish_annotations` hits a 412 (`SameOwnerAdvanced`) and retries at a higher generation,
/// the manifest ref must record the generation that actually committed, not the failed attempt.
#[tokio::test]
async fn publish_annotations_records_final_generation_after_412_retry() {
    let store = Arc::new(HoldingStore::default());
    let clock = Arc::new(FakeClock(AtomicI64::new(1_700_000_000_000)));
    let k = Kura::open_with_store_and_clock(config(GDPR_PREFIX), store.clone(), clock).await.unwrap();
    k.ingest(SpanBatch { batch_id: Some("b1".into()), spans: vec![span(1, 1)] }).await.unwrap();
    let gen_before = k.pin_manifest().generation;

    // Hold a same-owner CURRENT PUT in flight so it advances CURRENT right before our annotation CAS.
    store.queue(CurrentPut::Hold);
    assert!(
        k.ingest(SpanBatch { batch_id: Some("b2".into()), spans: vec![span(2, 2)] }).await.is_err(),
        "held ingest should surface timeout"
    );
    assert_eq!(store.held_count(), 1);
    assert_eq!(k.pin_manifest().generation, gen_before);

    // Next CURRENT PUT delivers the held same-owner PUT first, forcing publish_annotations into a
    // 412 SameOwnerAdvanced retry at gen_before + 2.
    store.queue(CurrentPut::ReleaseHeldFirst);
    let rec = k.add_annotations(vec![score(1, None, "correctness", 0.88, "judge")]).await.unwrap();
    assert_eq!(rec.generation, gen_before + 2, "retried CAS should land one generation after held PUT");
    let refs = k.pin_manifest().annotation_runs.clone();
    assert_eq!(refs.len(), 1);
    assert_eq!(refs[0].commit_gen, Some(rec.generation));
    let listed = k.list_annotations(None, None, None).await.unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!((listed[0].score, listed[0].commit_gen), (Some(0.88), rec.generation));
    k.shutdown().await;
}

/// Corrupt magic, truncated payloads, and oversized zstd bombs must return `CorruptData`.
#[test]
fn corrupt_truncated_and_oversized_kannot_are_rejected() {
    let bad_magic = zstd::stream::encode_all(b"NOPE\x00\x01\x00\x00".as_slice(), 1).unwrap();
    assert!(matches!(decode_annotations_zstd(&bad_magic), Err(KuraError::CorruptData(_))));

    let truncated_v3 = zstd::stream::encode_all(b"KRAN\x00\x03\x00\x00\xff\xff".as_slice(), 1).unwrap();
    assert!(matches!(decode_annotations_zstd(&truncated_v3), Err(KuraError::CorruptData(_))));

    assert!(matches!(decode_annotations_zstd(b"not zstd"), Err(KuraError::CorruptData(_))));

    // Build a tiny zstd frame that expands past MAX_SIDECAR_DECODED_BYTES (64 MiB).
    let mut enc = zstd::stream::Encoder::new(Vec::new(), 1).unwrap();
    let zeros = vec![0u8; 1024 * 1024];
    for _ in 0..65 {
        std::io::Write::write_all(&mut enc, &zeros).unwrap();
    }
    let bomb = enc.finish().unwrap();
    assert!(bomb.len() < 16 * 1024, "sanity: bomb input is tiny ({} bytes)", bomb.len());
    assert!(matches!(decode_annotations_zstd(&bomb), Err(KuraError::CorruptData(_))));
}

/// Compaction and GDPR rewrites split survivors that would encode past the object limit into
/// several v3 objects (so none exceeds what `decode_sidecar_zstd` accepts), and the split changes
/// no winner: the objects load back through `load_all_annotations` to the same effective set.
#[tokio::test]
async fn oversized_rewrites_split_into_several_readable_v3_objects() {
    use crate::annotation_order::{
        load_all_annotations, stamped_annotation_batches, stamped_batches_with_limit,
    };
    let io = crate::store::RunIo::with_shared_store(
        Arc::new(object_store::memory::InMemory::new()), "", 64 << 20, None, 0, Arc::new(crate::metrics::Metrics::default()),
    )
    .unwrap();
    let mut anns: Vec<Annotation> = (0..300u32)
        .map(|i| {
            let trace = format!("{:026}", i % 40);
            let mut a = ann(&format!("01ANN{i:05}"), Some(&trace), None, None, ["k1", "k2"][i as usize % 2], "judge", f64::from(i), 1);
            (a.commit_gen, a.batch_index) = (u64::from(1 + i / 7), i % 7);
            a
        })
        .collect();
    anns = effective_annotations(&anns);
    let limit = 1_024u64;
    let batches = stamped_batches_with_limit(&io, &anns, 3, 1, limit).unwrap();
    assert!(batches.len() > 2, "{} objects", batches.len());
    let mut m: Manifest = serde_json::from_value(serde_json::json!({
        "version": 2, "generation": 99, "fence_nonce": "n", "live_runs": [], "recent_receipts": [],
    }))
    .unwrap();
    for (r, bytes) in &batches {
        let body = zstd::stream::decode_all(&bytes[..]).unwrap();
        assert!(body.len() as u64 <= limit, "{} byte object body over the {limit} byte limit", body.len());
        assert_eq!((&body[..8], r.commit_gen), (&b"KRAN\x00\x03\x00\x00"[..], None));
        io.put_if_absent(&r.object_key, bytes.clone()).await.unwrap();
        m.annotation_runs.push(r.clone());
    }
    assert_eq!(m.annotation_runs.iter().map(|r| r.count as usize).sum::<usize>(), anns.len());
    let loaded = load_all_annotations(&io, &m).await.unwrap();
    assert_eq!(proj(&effective_annotations(&loaded)), proj(&anns));
    assert_eq!(stamped_annotation_batches(&io, &anns, 3, 1).unwrap().len(), 1, "default limit: one object");
}
