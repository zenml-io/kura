//! Property tests for paging cursors, the change feed and seeded sampling (issue #10).
//!
//! Each property runs on small seeded random datasets whose start times collide often (many
//! spans share one millisecond), with compaction, annotation writes, GDPR deletes, restarts
//! and a writer failover to a clock 10 s behind thrown in between pages.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::Arc;

use object_store::memory::InMemory;

use crate::catalog::Clock;
use crate::changes::{ChangesRequest, ChangesResponse};
use crate::cursor::SampleSpec;
use crate::dst::FakeClock;
use crate::engine::{Config, Kura};
use crate::model::{
    AnnotationInput, DeleteRequest, ExportFormat, ExportRequest, KuraError, SearchCountMode,
    SearchRequest, SearchReturnMode, Span, SpanBatch, SpanId, ThreadId, ThreadPatternQuery,
    TraceId, TracePatternQuery,
};
use crate::paged_search::PagedSearchRequest;

const WORDS: [&str; 4] = ["alpha", "beta", "gamma", "delta"];
const QUERIES: [&str; 4] = ["", "alpha", "status:error OR beta", "agent:a1 AND NOT gamma"];
const BASE_MS: i64 = 1_800_000_000_000;

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn chance(&mut self, pct: u64) -> bool {
        self.below(100) < pct
    }
}

fn config() -> Config {
    let mut cfg = Config::default();
    cfg.auto_compact_wal_runs = 0;
    cfg.compact_batch_max_rows = 13;
    cfg.max_spans_per_compacted_run = 13;
    cfg.cache_max_bytes = 8 * 1024 * 1024;
    cfg.replica_poll_ms = 60_000;
    cfg
}

fn span(trace: u128, span: u128, start_ms: i64, rng: &mut Rng) -> Span {
    let words: Vec<&str> = (0..1 + rng.below(3)).map(|_| WORDS[rng.below(4) as usize]).collect();
    Span {
        trace_id: TraceId(trace),
        span_id: SpanId(span),
        parent_span_id: None,
        thread_id: ThreadId(format!("th-{}", trace % 5)),
        turn_index: (trace % 3) as i32,
        agent: format!("a{}", rng.below(3)),
        name: "step".into(),
        span_type: if rng.chance(30) { "tool".into() } else { "llm".into() },
        status: if rng.chance(25) { "error".into() } else { "ok".into() },
        model: None,
        provider: None,
        tool_name: None,
        start_time_ms: start_ms,
        end_time_ms: start_ms + 5,
        arrival_time_ms: start_ms,
        input_tokens: 1,
        output_tokens: 1,
        cost_usd: 0.0,
        prompt: Some(words.join(" ")),
        completion: None,
        tool_io_text: None,
        attributes_json: "{}".into(),
        feed_ms: None,
    }
}

/// Random spans: traces 1..=n_traces (offset by `trace_base`), start times inside a narrow
/// window so many spans share one millisecond.
fn dataset(rng: &mut Rng, trace_base: u128, n_traces: u128, start_base: i64) -> Vec<Span> {
    let mut out = Vec::new();
    let mut next_span = trace_base * 1_000;
    for t in 1..=n_traces {
        for _ in 0..1 + rng.below(5) {
            next_span += 1;
            out.push(span(trace_base + t, next_span, start_base + rng.below(8) as i64, rng));
        }
    }
    out
}

async fn ingest_random_batches(engine: &Kura, rng: &mut Rng, mut spans: Vec<Span>) {
    while !spans.is_empty() {
        let n = (1 + rng.below(9) as usize).min(spans.len());
        let batch: Vec<Span> = spans.drain(..n).collect();
        engine.ingest(SpanBatch { batch_id: None, spans: batch }).await.unwrap();
    }
}

fn key(trace_id: &str, span_id: &str) -> (u128, u128) {
    (TraceId::parse(trace_id).unwrap().0, SpanId::parse(span_id).unwrap().0)
}

fn search_req(q: &str, limit: usize, mode: SearchReturnMode, count: SearchCountMode) -> PagedSearchRequest {
    PagedSearchRequest::from(SearchRequest { q: q.into(), limit, count, group_by: None, return_mode: mode })
}

/// All hits of an unpaged search (datasets stay below the 500-hit cap).
async fn reference(engine: &Kura, q: &str, mode: SearchReturnMode) -> Vec<(u128, u128)> {
    let resp = engine.search(&search_req(q, 500, mode, SearchCountMode::Exact).search).await.unwrap();
    assert!(resp.hits.len() < 500);
    resp.hits.iter().map(|h| key(&h.trace_id, &h.span_id)).collect()
}

#[tokio::test]
async fn search_paging_visits_every_hit_exactly_once_across_compaction() {
    for seed in 1..=6u64 {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        let engine = Kura::open_in_memory(config()).await.unwrap();
        let ds = dataset(&mut rng, 0, 30, BASE_MS);
        ingest_random_batches(&engine, &mut rng, ds).await;
        let mut late_round = 0u128;
        for q in QUERIES {
            for mode in [SearchReturnMode::Spans, SearchReturnMode::Traces] {
                let want = reference(&engine, q, mode).await;
                let count = if rng.chance(50) { SearchCountMode::None } else { SearchCountMode::Exact };
                let limit = [1usize, 2, 3, 7][rng.below(4) as usize];
                let mut req = search_req(q, limit, mode, count);
                let mut got: Vec<(u128, u128)> = Vec::new();
                for page in 0.. {
                    assert!(page < 1_000, "paging did not terminate");
                    let resp = engine.search_paged(&req).await.unwrap();
                    assert!(resp.page.hits.len() <= limit);
                    got.extend(resp.page.hits.iter().map(|h| key(&h.trace_id, &h.span_id)));
                    let Some(c) = resp.next_cursor else { break };
                    req.cursor = Some(c);
                    if rng.chance(30) {
                        engine.compact_all().await.unwrap();
                    }
                    if mode == SearchReturnMode::Spans && rng.chance(20) {
                        // Newer rows arriving mid-pass sort before the cursor and are skipped.
                        late_round += 1;
                        let late = dataset(&mut rng, 10_000 + late_round * 100, 2, BASE_MS + late_round as i64 * 1_000);
                        ingest_random_batches(&engine, &mut rng, late).await;
                    }
                }
                let ctx = format!("seed={seed} q={q:?} mode={mode:?} limit={limit} count={count:?}");
                if mode == SearchReturnMode::Spans {
                    let set: BTreeSet<_> = got.iter().copied().collect();
                    assert_eq!(set.len(), got.len(), "{ctx}: repeated span");
                    assert_eq!(set, want.iter().copied().collect(), "{ctx}");
                } else {
                    let traces: Vec<u128> = got.iter().map(|k| k.0).collect();
                    let set: BTreeSet<u128> = traces.iter().copied().collect();
                    assert_eq!(set.len(), traces.len(), "{ctx}: repeated trace");
                    assert_eq!(set, want.iter().map(|k| k.0).collect(), "{ctx}");
                }
            }
        }
    }
}

#[tokio::test]
async fn pattern_query_paging_visits_every_hit_exactly_once() {
    for seed in 1..=4u64 {
        let mut rng = Rng(seed.wrapping_mul(0xD1B5_4A32_D192_ED03));
        let engine = Kura::open_in_memory(config()).await.unwrap();
        let ds = dataset(&mut rng, 0, 40, BASE_MS);
        ingest_random_batches(&engine, &mut rng, ds).await;

        let all_traces = engine.query_traces(&TracePatternQuery { limit: 500, ..Default::default() }).await.unwrap();
        assert!(!all_traces.hits.is_empty() && all_traces.next_cursor.is_none());
        let mut req = TracePatternQuery { limit: 1 + rng.below(6) as usize, ..Default::default() };
        let mut got = Vec::new();
        loop {
            let resp = engine.query_traces(&req).await.unwrap();
            assert_eq!(resp.total_matched_traces, all_traces.total_matched_traces);
            got.extend(resp.hits.into_iter().map(|h| h.trace_id));
            let Some(c) = resp.next_cursor else { break };
            req.cursor = Some(c);
            if rng.chance(40) {
                engine.compact_all().await.unwrap();
            }
        }
        let want: Vec<String> = all_traces.hits.into_iter().map(|h| h.trace_id).collect();
        assert_eq!(got, want, "seed={seed}: trace pages must equal the unpaged order");

        let all_threads = engine.query_threads(&ThreadPatternQuery { limit: 500, ..Default::default() }).await.unwrap();
        let mut req = ThreadPatternQuery { limit: 1 + rng.below(2) as usize, ..Default::default() };
        let mut got = Vec::new();
        loop {
            let resp = engine.query_threads(&req).await.unwrap();
            got.extend(resp.hits.into_iter().map(|h| h.thread_id));
            let Some(c) = resp.next_cursor else { break };
            req.cursor = Some(c);
            engine.compact_all().await.unwrap();
        }
        let want: Vec<String> = all_threads.hits.into_iter().map(|h| h.thread_id).collect();
        assert_eq!(got, want, "seed={seed}: thread pages must equal the unpaged order");
    }
}

fn is_invalid(r: Result<impl std::fmt::Debug, KuraError>) -> bool {
    matches!(r, Err(KuraError::InvalidInput(_)))
}

#[tokio::test]
async fn cursors_are_rejected_for_other_queries_and_when_malformed() {
    let mut rng = Rng(77);
    let engine = Kura::open_in_memory(config()).await.unwrap();
    let ds = dataset(&mut rng, 0, 20, BASE_MS);
        ingest_random_batches(&engine, &mut rng, ds).await;

    let first = engine.search_paged(&search_req("", 2, SearchReturnMode::Spans, SearchCountMode::Exact)).await.unwrap();
    let c = first.next_cursor.expect("more than two spans");
    let mut other = search_req("alpha", 2, SearchReturnMode::Spans, SearchCountMode::Exact);
    other.cursor = Some(c.clone());
    assert!(is_invalid(engine.search_paged(&other).await), "cursor reused with another q");
    let mut traces_mode = search_req("", 2, SearchReturnMode::Traces, SearchCountMode::Exact);
    traces_mode.cursor = Some(c.clone());
    assert!(is_invalid(engine.search_paged(&traces_mode).await), "cursor reused with another return mode");
    let mut bigger = search_req("", 9, SearchReturnMode::Spans, SearchCountMode::Exact);
    bigger.cursor = Some(c.clone());
    assert!(engine.search_paged(&bigger).await.is_ok(), "limit may change between pages");
    let mut garbage = search_req("", 2, SearchReturnMode::Spans, SearchCountMode::Exact);
    garbage.cursor = Some("kc1deadbeef".into());
    assert!(is_invalid(engine.search_paged(&garbage).await));

    let tq = engine.query_traces(&TracePatternQuery { limit: 1, ..Default::default() }).await.unwrap();
    let tc = tq.next_cursor.unwrap();
    let wrong = TracePatternQuery { limit: 1, agent: Some("a1".into()), cursor: Some(tc.clone()), ..Default::default() };
    assert!(is_invalid(engine.query_traces(&wrong).await));
    let threads = ThreadPatternQuery { limit: 1, cursor: Some(tc), ..Default::default() };
    assert!(is_invalid(engine.query_threads(&threads).await), "trace cursor sent to threads");
    assert!(is_invalid(engine.search_paged(&PagedSearchRequest { sample: Some(SampleSpec { n: 0, seed: 1 }), ..search_req("", 5, SearchReturnMode::Spans, SearchCountMode::Exact) }).await));
}

fn jsonl_traces(bytes: &[u8]) -> BTreeMap<u128, usize> {
    let mut out = BTreeMap::new();
    for line in std::str::from_utf8(bytes).unwrap().lines() {
        let v: serde_json::Value = serde_json::from_str(line).unwrap();
        *out.entry(TraceId::parse(v["trace_id"].as_str().unwrap()).unwrap().0).or_insert(0) += 1;
    }
    out
}

async fn export_all_pages(engine: &Kura, mut req: ExportRequest, rng: &mut Rng) -> Vec<BTreeMap<u128, usize>> {
    req.cursor = Some(String::new());
    let mut pages = Vec::new();
    loop {
        let page = engine.export_page(&req).await.unwrap();
        pages.push(jsonl_traces(&page.bytes));
        let Some(c) = page.next_cursor else { return pages };
        req.cursor = Some(c);
        if rng.chance(50) {
            engine.compact_all().await.unwrap();
        }
    }
}

fn span_counts(spans: &[Span]) -> BTreeMap<u128, usize> {
    let mut out = BTreeMap::new();
    for s in spans {
        *out.entry(s.trace_id.0).or_insert(0) += 1;
    }
    out
}

#[tokio::test]
async fn export_paging_returns_every_matching_trace_once_and_whole() {
    for seed in 1..=4u64 {
        let mut rng = Rng(seed.wrapping_mul(0xA076_1D64_78BD_642F));
        let engine = Kura::open_in_memory(config()).await.unwrap();
        let spans = dataset(&mut rng, 0, 25, BASE_MS);
        let counts = span_counts(&spans);
        ingest_random_batches(&engine, &mut rng, spans).await;
        for q in ["alpha", "status:error"] {
            let want: BTreeSet<u128> = reference(&engine, q, SearchReturnMode::Traces).await.into_iter().map(|k| k.0).collect();
            let req = ExportRequest { q: Some(q.into()), format: ExportFormat::Jsonl, limit: 1 + rng.below(4) as usize, ..Default::default() };
            let pages = export_all_pages(&engine, req, &mut rng).await;
            let mut seen = BTreeSet::new();
            for page in &pages {
                for (t, n) in page {
                    assert!(seen.insert(*t), "seed={seed} q={q}: trace {t} exported twice");
                    assert_eq!(*n, counts[t], "trace {t} exported partially");
                }
            }
            assert_eq!(seen, want, "seed={seed} q={q}");
        }
        let ids: Vec<String> = counts.keys().rev().map(|t| TraceId(*t).to_ulid_string()).collect();
        let req = ExportRequest { trace_ids: ids, format: ExportFormat::Jsonl, limit: 4, ..Default::default() };
        let pages = export_all_pages(&engine, req, &mut rng).await;
        let all: Vec<u128> = pages.iter().flat_map(|p| p.keys().copied()).collect();
        assert_eq!(all.iter().copied().collect::<BTreeSet<_>>().len(), all.len());
        assert_eq!(all.len(), counts.len());
    }
}

async fn sample_traces(engine: &Kura, spec: SampleSpec) -> Vec<u128> {
    let mut req = PagedSearchRequest { sample: Some(spec), ..search_req("", 3, SearchReturnMode::Spans, SearchCountMode::Exact) };
    let mut out = Vec::new();
    loop {
        let resp = engine.search_paged(&req).await.unwrap();
        out.extend(resp.page.hits.iter().map(|h| key(&h.trace_id, &h.span_id).0));
        let Some(c) = resp.next_cursor else { return out };
        req.cursor = Some(c);
    }
}

#[tokio::test]
async fn seeded_sample_survives_compaction_and_restart() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config();
    cfg.data_dir = Some(dir.path().to_path_buf());
    let mut rng = Rng(4242);
    let spec = SampleSpec { n: 8, seed: 42 };
    let (before, other_seed, exported) = {
        let engine = Kura::open(cfg.clone()).await.unwrap();
        let ds = dataset(&mut rng, 0, 60, BASE_MS);
        ingest_random_batches(&engine, &mut rng, ds).await;
        let before = sample_traces(&engine, spec).await;
        assert_eq!(before.len(), 8);
        assert_eq!(before.iter().collect::<HashSet<_>>().len(), 8);
        let other_seed = sample_traces(&engine, SampleSpec { n: 8, seed: 43 }).await;
        let req = ExportRequest { q: Some("alpha OR beta OR gamma OR delta".into()), sample: Some(spec), limit: 3, ..Default::default() };
        let exported: BTreeSet<u128> = export_all_pages(&engine, req, &mut rng).await.iter().flat_map(|p| p.keys().copied()).collect();
        engine.compact_all().await.unwrap();
        assert_eq!(sample_traces(&engine, spec).await, before, "sample changed after compaction");
        engine.shutdown().await;
        (before, other_seed, exported)
    };
    assert_ne!(before, other_seed, "different seeds must pick different samples");
    assert_eq!(exported, before.iter().copied().collect(), "export sample = search sample");
    let engine = Kura::open(cfg).await.unwrap();
    assert_eq!(sample_traces(&engine, spec).await, before, "sample changed after restart");
    engine.shutdown().await;
}

async fn drain_feed(engine: &Kura, after: &mut Option<String>, limit: usize, settled: Option<i64>) -> Vec<ChangesResponse> {
    let mut pages = Vec::new();
    loop {
        let req = ChangesRequest { after: after.clone(), q: None, limit: Some(limit), settled_for_ms: settled };
        let resp = engine.changes(&req).await.unwrap();
        *after = Some(resp.next_position.clone());
        let more = resp.has_more;
        pages.push(resp);
        if !more {
            return pages;
        }
    }
}

fn feed_keys(pages: &[ChangesResponse]) -> Vec<(u128, u128)> {
    pages.iter().flat_map(|p| p.changes.iter().map(|c| key(&c.span.trace_id, &c.span.span_id))).collect()
}

fn writer_config() -> Config {
    let mut cfg = config();
    cfg.s3.prefix = "feed".into();
    cfg
}

#[tokio::test]
async fn change_feed_is_complete_and_never_repeats_across_compaction_and_failover() {
    for seed in 1..=4u64 {
        let mut rng = Rng(seed.wrapping_mul(0x2545_F491_4F6C_DD1D));
        let store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
        let clock_a = Arc::new(FakeClock::new(BASE_MS));
        let mut writer = Kura::open_with_store_and_clock(writer_config(), store.clone(), clock_a.clone()).await.unwrap();
        let mut committed: BTreeSet<(u128, u128)> = BTreeSet::new();
        let mut got: Vec<(u128, u128)> = Vec::new();
        let mut positions: Vec<String> = Vec::new();
        let mut after: Option<String> = None;
        let mut max_stamp_a = i64::MIN;
        for round in 0..8u128 {
            let start = BASE_MS + rng.below(50) as i64;
            let spans = dataset(&mut rng, round * 100, 4, start);
            committed.extend(spans.iter().map(|s| (s.trace_id.0, s.span_id.0)));
            ingest_random_batches(&writer, &mut rng, spans).await;
            clock_a.advance_ms(rng.below(3) as i64);
            match rng.below(4) {
                0 => {
                    writer.compact_all().await.unwrap();
                }
                1 => {
                    let t = TraceId(round * 100 + 1).to_ulid_string();
                    let ann = AnnotationInput { trace_id: Some(t), span_id: None, thread_id: None, key: "k".into(), score: Some(1.0), label: None, comment: None, source: "test".into(), idempotency_key: None };
                    writer.add_annotations(vec![ann]).await.unwrap();
                }
                _ => {}
            }
            if round == 4 {
                // Failover: writer B's clock is 10 s behind writer A's.
                max_stamp_a = writer.pin_manifest().live_runs.iter().map(|r| r.max_feed_ms).max().unwrap();
                let clock_b = Arc::new(FakeClock::new(clock_a.now_ms() - 10_000));
                writer = Kura::open_with_store_and_clock(writer_config(), store.clone(), clock_b).await.unwrap();
            }
            let pages = drain_feed(&writer, &mut after, 1 + rng.below(7) as usize, None).await;
            got.extend(feed_keys(&pages));
            positions.extend(pages.iter().flat_map(|p| p.changes.iter().map(|c| c.position.clone())));
        }
        let got_set: BTreeSet<_> = got.iter().copied().collect();
        assert_eq!(got_set.len(), got.len(), "seed={seed}: the feed repeated a span");
        assert_eq!(got_set, committed, "seed={seed}: the feed missed committed spans");
        let decoded: Vec<_> = positions.iter().map(|p| crate::changes::decode_position(Some(p)).unwrap()).collect();
        assert!(decoded.windows(2).all(|w| w[0] < w[1]), "seed={seed}: positions must strictly increase");
        let b_min = writer.pin_manifest().live_runs.iter().map(|r| r.max_feed_ms).max().unwrap();
        assert!(b_min > max_stamp_a, "seed={seed}: writer B stamps must stay above writer A's");
    }
}

#[tokio::test]
async fn settled_for_ms_holds_back_active_traces_without_losing_them() {
    let clock = Arc::new(FakeClock::new(BASE_MS));
    let store: Arc<dyn object_store::ObjectStore> = Arc::new(InMemory::new());
    let engine = Kura::open_with_store_and_clock(writer_config(), store, clock.clone()).await.unwrap();
    let mut rng = Rng(5);
    let mk = |t: u128, s: u128, rng: &mut Rng| {
        let mut sp = span(t, s, clock.now_ms(), rng);
        sp.arrival_time_ms = clock.now_ms();
        sp
    };
    // Trace A (active) commits before trace B, so A's first span has the earlier position.
    engine.ingest(SpanBatch { batch_id: None, spans: vec![mk(1, 11, &mut rng)] }).await.unwrap();
    clock.advance_ms(10);
    engine.ingest(SpanBatch { batch_id: None, spans: vec![mk(2, 21, &mut rng), mk(2, 22, &mut rng)] }).await.unwrap();
    let settled = Some(1_000);
    let mut after = None;
    clock.advance_ms(500);
    let p = drain_feed(&engine, &mut after, 10, settled).await;
    assert!(feed_keys(&p).is_empty(), "nothing has been quiet for 1 s yet");
    clock.advance_ms(200);
    engine.ingest(SpanBatch { batch_id: None, spans: vec![mk(1, 12, &mut rng)] }).await.unwrap();
    clock.advance_ms(700);
    // B has been quiet for 1.4 s, A only 0.7 s: A's first span blocks the watermark.
    let p = drain_feed(&engine, &mut after, 10, settled).await;
    assert!(feed_keys(&p).is_empty(), "B must wait behind the still-active A");
    assert_eq!(p.last().unwrap().held_back_traces, 1);
    clock.advance_ms(400);
    let p = drain_feed(&engine, &mut after, 10, settled).await;
    let got: BTreeSet<_> = feed_keys(&p).into_iter().collect();
    assert_eq!(got, [(1, 11), (1, 12), (2, 21), (2, 22)].into_iter().collect());
    assert!(feed_keys(&drain_feed(&engine, &mut after, 10, settled).await).is_empty());
}

#[tokio::test]
async fn deleted_rows_never_appear_in_pages_samples_exports_or_the_feed() {
    let mut rng = Rng(99);
    let engine = Kura::open_in_memory(config()).await.unwrap();
    let spans = dataset(&mut rng, 0, 20, BASE_MS);
    ingest_random_batches(&engine, &mut rng, spans).await;
    let mut after = None;
    let first = drain_feed(&engine, &mut after, 5, None).await;
    let victim = feed_keys(&first)[0].0;
    // A reader holding a cursor from before the delete.
    let mut paged = search_req("", 3, SearchReturnMode::Spans, SearchCountMode::Exact);
    paged.cursor = engine.search_paged(&paged).await.unwrap().next_cursor;
    engine.ingest(SpanBatch { batch_id: None, spans: dataset(&mut rng, 500, 3, BASE_MS) }).await.unwrap();
    engine.delete_data(&DeleteRequest { trace_id: Some(TraceId(victim).to_ulid_string()), ..Default::default() }).await.unwrap();
    engine.compact_all().await.unwrap();

    let feed = feed_keys(&drain_feed(&engine, &mut None, 4, None).await);
    let resumed = feed_keys(&drain_feed(&engine, &mut after, 4, None).await);
    assert!(feed.iter().chain(&resumed).all(|k| k.0 != victim), "feed returned a deleted span");
    loop {
        let resp = engine.search_paged(&paged).await.unwrap();
        assert!(resp.page.hits.iter().all(|h| key(&h.trace_id, &h.span_id).0 != victim));
        let Some(c) = resp.next_cursor else { break };
        paged.cursor = Some(c);
    }
    let sample = sample_traces(&engine, SampleSpec { n: 30, seed: 3 }).await;
    assert!(!sample.contains(&victim));
    let req = ExportRequest { q: Some("alpha OR beta OR gamma OR delta".into()), limit: 2, ..Default::default() };
    for page in export_all_pages(&engine, req, &mut rng).await {
        assert!(!page.contains_key(&victim));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn change_feed_stays_complete_under_concurrent_ingest() {
    let engine = Arc::new(Kura::open_in_memory(config()).await.unwrap());
    let mut rng = Rng(31337);
    let spans = dataset(&mut rng, 0, 120, BASE_MS);
    let committed: BTreeSet<(u128, u128)> = spans.iter().map(|s| (s.trace_id.0, s.span_id.0)).collect();
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let reader = {
        let (engine, stop) = (engine.clone(), stop.clone());
        tokio::spawn(async move {
            let (mut after, mut got) = (None, Vec::new());
            while !stop.load(std::sync::atomic::Ordering::SeqCst) {
                got.extend(feed_keys(&drain_feed(&engine, &mut after, 3, None).await));
                tokio::task::yield_now().await;
            }
            got.extend(feed_keys(&drain_feed(&engine, &mut after, 3, None).await));
            got
        })
    };
    let writers: Vec<_> = spans
        .chunks(3)
        .map(|c| {
            let (engine, batch) = (engine.clone(), c.to_vec());
            tokio::spawn(async move { engine.ingest(SpanBatch { batch_id: None, spans: batch }).await.unwrap() })
        })
        .collect();
    for w in writers {
        w.await.unwrap();
    }
    stop.store(true, std::sync::atomic::Ordering::SeqCst);
    let got = reader.await.unwrap();
    let set: BTreeSet<_> = got.iter().copied().collect();
    assert_eq!(set.len(), got.len(), "the feed repeated a span");
    assert_eq!(set, committed, "the feed missed spans committed out of stamp order");
}

#[tokio::test]
async fn mcp_tools_expose_cursors_samples_and_the_change_feed() {
    use crate::mcp::handle_rpc_value;
    use serde_json::json;
    let mut rng = Rng(8);
    let engine = Kura::open_in_memory(config()).await.unwrap();
    let ds = dataset(&mut rng, 0, 10, BASE_MS);
    let total = ds.len();
    ingest_random_batches(&engine, &mut rng, ds).await;
    let call = |name: &str, args: serde_json::Value| {
        json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": name, "arguments": args}})
    };
    let body = |v: serde_json::Value| -> serde_json::Value {
        assert_eq!(v["result"]["isError"], false, "{v}");
        serde_json::from_str(v["result"]["content"][0]["text"].as_str().unwrap()).unwrap()
    };
    let list = handle_rpc_value(&engine, json!({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})).await.unwrap();
    assert!(list["result"]["tools"].as_array().unwrap().iter().any(|t| t["name"] == "kura_changes"));

    let (mut after, mut rows) = (serde_json::Value::Null, 0usize);
    loop {
        let page = body(handle_rpc_value(&engine, call("kura_changes", json!({"after": after, "limit": 4}))).await.unwrap());
        rows += page["changes"].as_array().unwrap().len();
        after = page["next_position"].clone();
        if page["has_more"] == false {
            break;
        }
    }
    assert_eq!(rows, total);

    let p1 = body(handle_rpc_value(&engine, call("kura_search", json!({"q": "", "limit": 2}))).await.unwrap());
    let p2 = body(handle_rpc_value(&engine, call("kura_search", json!({"q": "", "limit": 2, "cursor": p1["next_cursor"]}))).await.unwrap());
    assert_ne!(p1["hits"], p2["hits"]);
    let s = body(handle_rpc_value(&engine, call("kura_search", json!({"q": "", "sample": {"n": 3, "seed": 9}}))).await.unwrap());
    assert_eq!(s["hits"].as_array().unwrap().len(), 3);
    let t1 = body(handle_rpc_value(&engine, call("kura_query_traces", json!({"limit": 2}))).await.unwrap());
    let t2 = body(handle_rpc_value(&engine, call("kura_query_traces", json!({"limit": 2, "cursor": t1["next_cursor"]}))).await.unwrap());
    assert_ne!(t1["hits"][0]["trace_id"], t2["hits"][0]["trace_id"]);
    let h1 = body(handle_rpc_value(&engine, call("kura_query_threads", json!({"limit": 1}))).await.unwrap());
    assert!(h1["next_cursor"].is_string());
}
