//! Regression tests for the change-feed stamp and horizon (`feed.rs`, `changes.rs`) and for
//! cursor and export edge cases (issue #10 review follow-ups). Property tests live in
//! `paging_tests.rs`.

use std::sync::Arc;

use object_store::memory::InMemory;
use object_store::ObjectStore;

use crate::catalog::Clock;
use crate::changes::{decode_position, ChangesRequest, ChangesResponse};
use crate::cursor::{self, CursorKind, CursorPos};
use crate::dedup::{batch_digest_hex, dedup_batch};
use crate::dst::{dst_config, make_dst_span, FakeClock, FaultAction, FaultyCasStore};
use crate::engine::{Config, Kura};
use crate::feed::FeedTicket;
use crate::model::{
    DeleteRequest, ExportFormat, ExportRequest, KuraError, SearchCountMode, SearchRequest,
    SearchReturnMode, Span, SpanBatch, TraceId, TracePatternQuery,
};
use crate::paged_search::PagedSearchRequest;
use crate::run::{build_run, RunKind};

const T0: i64 = 1_800_000_000_000;
/// Arrival times of "legacy" rows: before any run id this test creates, so the ULID cap is idle.
const LEGACY_MS: i64 = 1_700_000_000_000;

fn config() -> Config {
    let mut cfg = Config::default();
    cfg.auto_compact_wal_runs = 0;
    cfg.replica_poll_ms = 60_000;
    cfg.retired_deletion_grace_secs = 0;
    cfg.s3.prefix = "feedtest".into();
    cfg
}

async fn open(store: &Arc<dyn ObjectStore>, clock: &Arc<FakeClock>, read_only: bool) -> Kura {
    let mut cfg = config();
    cfg.read_only = read_only;
    Kura::open_with_store_and_clock(cfg, store.clone(), clock.clone()).await.unwrap()
}

fn fresh() -> (Arc<dyn ObjectStore>, Arc<FakeClock>) {
    (Arc::new(InMemory::new()), Arc::new(FakeClock::new(T0)))
}

fn span(trace: u128, id: u128, at_ms: i64, tag: &str) -> Span {
    make_dst_span(trace, id, at_ms, tag)
}

async fn ingest(engine: &Kura, spans: Vec<Span>) {
    engine.ingest(SpanBatch { batch_id: None, spans }).await.unwrap();
}

async fn feed(engine: &Kura, after: Option<String>, settled: Option<i64>) -> ChangesResponse {
    engine.changes(&ChangesRequest { after, q: None, limit: Some(1_000), settled_for_ms: settled }).await.unwrap()
}

fn traces(resp: &ChangesResponse) -> Vec<u128> {
    resp.changes.iter().map(|c| TraceId::parse(&c.span.trace_id).unwrap().0).collect()
}

/// Upload `spans` as one WAL run and publish it with `ticket`, like `Kura::ingest` does.
async fn publish(engine: &Kura, spans: Vec<Span>, batch: Option<(&str, String)>, ticket: &mut FeedTicket) -> bool {
    let io = engine.io.clone();
    let built = build_run(dedup_batch(spans), RunKind::Wal, |id| io.prefixed_key(&format!("runs/{id}.krun")), 1).unwrap();
    io.put_if_absent(&built.run_ref.object_key, built.object_bytes.clone()).await.unwrap();
    let (bid, digest) = batch.map_or((None, "d".to_string()), |(b, d)| (Some(b.to_string()), d));
    let res = engine.catalog.publish_wal(built.run_ref, bid, digest, Some(ticket)).await;
    matches!(res, Ok(r) if r.used_uploaded_run)
}

#[tokio::test]
async fn stale_replay_keeps_the_newer_copy_and_the_client_arrival_times() {
    let (store, clock) = fresh();
    let engine = open(&store, &clock, false).await;
    let mut newer = span(1, 1, T0 - 1_000, "newer");
    newer.arrival_time_ms = T0 + 200;
    ingest(&engine, vec![newer]).await;
    clock.advance_ms(10);
    let mut stale = span(1, 1, T0 - 1_000, "stale");
    stale.arrival_time_ms = T0 + 100;
    ingest(&engine, vec![stale]).await;

    // Span dedup and retention still see the arrival times the client sent.
    let mut arrivals: Vec<i64> = engine.pin_manifest().live_runs.iter().map(|r| r.max_arrival_ms).collect();
    arrivals.sort_unstable();
    assert_eq!(arrivals, vec![T0 + 100, T0 + 200], "ingest must not rewrite arrival_time_ms");
    let first = feed(&engine, None, None).await;
    assert_eq!(first.changes.len(), 1, "the stale replay is a superseded copy");
    assert_eq!(first.changes[0].span.prompt.as_deref(), Some("dst prompt newer"));
    let hit = engine.search(&SearchRequest { q: "stale".into(), limit: 10, count: SearchCountMode::Exact, group_by: None, return_mode: SearchReturnMode::Spans }).await.unwrap();
    assert_eq!(hit.total_matches, 0, "the stale copy must stay hidden from search too");

    engine.compact_all().await.unwrap();
    let after = feed(&engine, None, None).await;
    assert_eq!(after.changes.len(), 1);
    assert_eq!(after.changes[0].position, first.changes[0].position, "compaction keeps the stamp");
    assert_eq!(after.changes[0].span.prompt.as_deref(), Some("dst prompt newer"));
    assert_eq!(engine.pin_manifest().live_runs[0].max_arrival_ms, T0 + 200);
}

#[tokio::test]
async fn backfilled_spans_wait_for_settled_for_ms_on_the_server_clock() {
    let (store, clock) = fresh();
    let engine = open(&store, &clock, false).await;
    let ten_days = 10 * 24 * 3_600_000;
    ingest(&engine, vec![span(7, 70, T0 - ten_days, "old")]).await;
    let held = feed(&engine, None, Some(60_000)).await;
    assert!(held.changes.is_empty(), "old client timestamps must not skip settled_for_ms");
    assert_eq!(held.held_back_traces, 1);
    clock.advance_ms(59_000);
    assert!(feed(&engine, None, Some(60_000)).await.changes.is_empty());
    clock.advance_ms(1_001);
    let out = feed(&engine, None, Some(60_000)).await;
    assert_eq!(traces(&out), vec![7]);
    assert_eq!(decode_position(Some(&out.changes[0].position)).unwrap().0, T0, "position = ingest time");
}

#[tokio::test]
async fn failed_or_deduplicated_batch_does_not_strand_a_committed_batch() {
    let (store, clock) = fresh();
    let engine = open(&store, &clock, false).await;
    // A is stamped first but never publishes; B commits while A is still in flight.
    let mut a = vec![span(10, 100, T0, "a")];
    let ticket_a = engine.feed.stamp(&engine.catalog, &mut a);
    let mut b = vec![span(11, 110, T0, "b")];
    let mut ticket_b = engine.feed.stamp(&engine.catalog, &mut b);
    let (stamp_a, stamp_b) = (a[0].feed_ms.unwrap(), b[0].feed_ms.unwrap());
    assert!(publish(&engine, b, None, &mut ticket_b).await);
    engine.catalog.finish_feed(ticket_b).await;
    let blocked = feed(&engine, None, None).await;
    assert_eq!(blocked.horizon_ms, stamp_a - 1, "A may still commit below B");
    assert!(blocked.changes.is_empty());
    // A's upload failed: releasing it publishes the horizon B needs, with no further ingest.
    engine.catalog.finish_feed(ticket_a).await;
    let open_feed = feed(&engine, None, None).await;
    assert_eq!(open_feed.horizon_ms, stamp_b);
    assert_eq!(traces(&open_feed), vec![11]);

    // Same with a batch answered from an earlier receipt (`used_uploaded_run == false`).
    let x = vec![span(12, 120, T0, "x")];
    let digest = batch_digest_hex(&x).unwrap();
    engine.ingest(SpanBatch { batch_id: Some("x".into()), spans: x.clone() }).await.unwrap();
    let mut c = x;
    let ticket_c = engine.feed.stamp(&engine.catalog, &mut c);
    let mut d = vec![span(13, 130, T0, "d")];
    let mut ticket_d = engine.feed.stamp(&engine.catalog, &mut d);
    let stamp_d = d[0].feed_ms.unwrap();
    assert!(publish(&engine, d, None, &mut ticket_d).await);
    engine.catalog.finish_feed(ticket_d).await;
    let mut ticket_c = ticket_c;
    assert!(!publish(&engine, c, Some(("x", digest)), &mut ticket_c).await, "receipt hit");
    engine.catalog.finish_feed(ticket_c).await;
    let resp = feed(&engine, open_feed.changes.last().map(|c| c.position.clone()), None).await;
    assert_eq!(resp.horizon_ms, stamp_d);
    assert_eq!(traces(&resp), vec![12, 13]);
}

#[tokio::test]
async fn failover_raises_a_lagging_horizon() {
    let (store, clock) = fresh();
    let old = open(&store, &clock, false).await;
    // The old writer crashes with batch A stamped but unpublished, after B committed.
    let mut a = vec![span(20, 200, T0, "a")];
    let _crashed = old.feed.stamp(&old.catalog, &mut a);
    ingest(&old, vec![span(21, 210, T0, "b")]).await;
    assert!(feed(&old, None, None).await.changes.is_empty(), "A still holds the horizon");
    let new = open(&store, &clock, false).await;
    let resp = feed(&new, None, None).await;
    assert_eq!(traces(&resp), vec![21], "the takeover fence settles every old stamp");
    assert_eq!(resp.horizon_ms, new.pin_manifest().live_runs[0].max_feed_ms);
    let replica = open(&store, &clock, true).await;
    assert_eq!(traces(&feed(&replica, None, None).await), vec![21]);
}

#[tokio::test]
async fn uncertain_publish_and_one_more_ingest_expose_both_batches() {
    let faulty = FaultyCasStore::new(7);
    let clock = Arc::new(FakeClock::new(T0));
    let engine = Kura::open_with_store_and_clock(dst_config(false, None), faulty.for_actor("w"), clock.clone()).await.unwrap();
    ingest(&engine, vec![span(30, 300, T0, "first")]).await;
    faulty.force_next_current_fault(FaultAction::DelayPutAndTimeout);
    let lost = engine.ingest(SpanBatch { batch_id: None, spans: vec![span(31, 310, T0, "lost")] }).await;
    assert!(lost.is_err(), "the publish outcome is uncertain");
    assert_eq!(faulty.delayed_count(), 1, "an uncertain batch must not CAS over its own pending PUT");
    assert_eq!(faulty.deliver_one_delayed_put().await.map(|d| d.1), Some(true));
    clock.advance_ms(5);
    ingest(&engine, vec![span(32, 320, T0, "next")]).await;
    let resp = feed(&engine, None, None).await;
    assert_eq!(traces(&resp), vec![30, 31, 32]);
}

#[tokio::test]
async fn legacy_runs_are_visible_and_deleting_one_keeps_the_horizon() {
    let (store, clock) = fresh();
    let writer = open(&store, &clock, false).await;
    for (trace, arrival) in [(40u128, LEGACY_MS + 10), (41, LEGACY_MS + 20)] {
        let spans: Vec<Span> = (0..2).map(|i| span(trace, trace * 10 + i, arrival, "legacy")).collect();
        let built = build_run(spans, RunKind::Wal, |id| format!("feedtest/runs/{id}.krun"), 1).unwrap();
        assert_eq!(built.run_ref.max_feed_ms, 0, "a run without stamps is written as cols v2");
        writer.publish_built_run_for_test(built).await;
    }
    assert_eq!(writer.pin_manifest().feed_safe_ms, None, "no stamping writer touched CURRENT yet");
    let legacy = feed(&writer, None, None).await;
    assert_eq!(legacy.horizon_ms, LEGACY_MS + 20, "horizon falls back to the newest legacy row");
    assert_eq!(traces(&legacy), vec![40, 40, 41, 41]);
    assert_eq!(traces(&feed(&open(&store, &clock, true).await, None, None).await), vec![40, 40, 41, 41]);

    let writer = open(&store, &clock, false).await;
    assert_eq!(writer.pin_manifest().feed_safe_ms, Some(LEGACY_MS + 20), "the fence persists the horizon");
    writer.delete_data(&DeleteRequest { trace_id: Some(TraceId(41).to_ulid_string()), ..Default::default() }).await.unwrap();
    let after_delete = feed(&writer, None, None).await;
    assert_eq!(after_delete.horizon_ms, LEGACY_MS + 20, "deleting the newest legacy run keeps the horizon");
    assert_eq!(traces(&after_delete), vec![40, 40]);
    ingest(&writer, vec![span(42, 420, T0, "new")]).await;
    let resumed = feed(&writer, Some(after_delete.next_position.clone()), None).await;
    assert_eq!(traces(&resumed), vec![42]);
    assert_eq!(decode_position(Some(&resumed.changes[0].position)).unwrap().0, T0);
}

fn search_req(q: &str, limit: usize) -> PagedSearchRequest {
    PagedSearchRequest::from(SearchRequest { q: q.into(), limit, count: SearchCountMode::Exact, group_by: None, return_mode: SearchReturnMode::Spans })
}

#[tokio::test]
async fn relative_time_queries_use_page_one_clock_on_every_page() {
    let (store, clock) = fresh();
    let engine = open(&store, &clock, false).await;
    ingest(&engine, (1..=6).map(|t| span(t, t * 10, T0 - 500, "recent")).collect()).await;
    let mut req = search_req("start:>now-1s", 2);
    let mut got = Vec::new();
    loop {
        let resp = engine.search_paged(&req).await.unwrap();
        got.extend(resp.page.hits.iter().map(|h| h.span_id.clone()));
        let Some(c) = resp.next_cursor else { break };
        req.cursor = Some(c);
        // Ten seconds later `now-1s` matches nothing, unless the cursor keeps page 1's clock.
        clock.advance_ms(10_000);
    }
    assert_eq!(got.len(), 6, "later pages must use page 1's now");

    let mut export = ExportRequest { q: Some("start:>now-1s".into()), limit: 2, cursor: Some(String::new()), ..Default::default() };
    clock.advance_ms(T0 - clock.now_ms());
    let mut exported = 0;
    loop {
        let page = engine.export_page(&export).await.unwrap();
        exported += std::str::from_utf8(&page.bytes).unwrap().lines().count();
        let Some(c) = page.next_cursor else { break };
        export.cursor = Some(c);
        clock.advance_ms(10_000);
    }
    assert_eq!(exported, 6);
}

#[tokio::test]
async fn cursor_with_a_foreign_position_is_rejected() {
    let (store, clock) = fresh();
    let engine = open(&store, &clock, false).await;
    ingest(&engine, (1..=4).map(|t| span(t, t * 10, T0, "x")).collect()).await;
    let invalid = |r: Result<(), KuraError>| matches!(r, Err(KuraError::InvalidInput(_)));

    let mut req = search_req("", 2);
    let hash = cursor::query_hash(CursorKind::SearchSpans, &req).unwrap();
    req.cursor = Some(cursor::encode(CursorKind::SearchSpans, hash, T0, CursorPos::Offset(3)).unwrap());
    assert!(invalid(engine.search_paged(&req).await.map(|_| ())), "Offset sent to search");

    let tq = TracePatternQuery { limit: 1, ..Default::default() };
    let hash = cursor::query_hash(CursorKind::TraceQuery, &tq).unwrap();
    let tq = TracePatternQuery { cursor: Some(cursor::encode(CursorKind::TraceQuery, hash, T0, CursorPos::Offset(1)).unwrap()), ..tq };
    assert!(invalid(engine.query_traces(&tq).await.map(|_| ())), "Offset sent to trace query");

    let ids: Vec<String> = (1..=4).map(|t| TraceId(t).to_ulid_string()).collect();
    let er = ExportRequest { trace_ids: ids, limit: 1, ..Default::default() };
    let hash = cursor::query_hash(CursorKind::ExportIds, &er).unwrap();
    let pos = CursorPos::Sorted { key_ms: 0, id: "x".into() };
    let er = ExportRequest { cursor: Some(cursor::encode(CursorKind::ExportIds, hash, T0, pos).unwrap()), ..er };
    assert!(invalid(engine.export_page(&er).await.map(|_| ())), "Sorted sent to export");
}

#[tokio::test]
async fn gdpr_delete_hides_feed_rows_on_the_writer_and_a_refreshed_replica() {
    let (store, clock) = fresh();
    let writer = open(&store, &clock, false).await;
    for t in 50..53u128 {
        ingest(&writer, vec![span(t, t * 10, T0, "g"), span(t, t * 10 + 1, T0, "g")]).await;
    }
    let replica = open(&store, &clock, true).await;
    assert_eq!(traces(&feed(&replica, None, None).await), vec![50, 50, 51, 51, 52, 52]);
    writer.delete_data(&DeleteRequest { trace_id: Some(TraceId(51).to_ulid_string()), ..Default::default() }).await.unwrap();
    assert_eq!(traces(&feed(&writer, None, None).await), vec![50, 50, 52, 52], "writer: gone at once");
    // A replica keeps serving its last snapshot until it polls (`replica_poll_ms`).
    assert!(replica.refresh_replica().await.unwrap());
    assert_eq!(traces(&feed(&replica, None, None).await), vec![50, 50, 52, 52], "replica: gone after refresh");
}

#[tokio::test]
async fn export_cursor_stays_small_when_every_trace_shares_one_millisecond() {
    let (store, clock) = fresh();
    let engine = open(&store, &clock, false).await;
    ingest(&engine, (1..=300).map(|t| span(t, t * 10, T0, "tie")).collect()).await;
    let mut req = ExportRequest { q: Some("tie".into()), limit: 250, cursor: Some(String::new()), ..Default::default() };
    let mut seen = std::collections::BTreeSet::new();
    loop {
        let page = engine.export_page(&req).await.unwrap();
        for line in std::str::from_utf8(&page.bytes).unwrap().lines() {
            let v: serde_json::Value = serde_json::from_str(line).unwrap();
            assert!(seen.insert(v["trace_id"].as_str().unwrap().to_string()));
        }
        let Some(c) = page.next_cursor else { break };
        assert!(c.len() < 200, "cursor of {} bytes after a 250-way tie", c.len());
        req.cursor = Some(c);
    }
    assert_eq!(seen.len(), 300);
}

#[tokio::test]
async fn jsonl_export_splits_escape_heavy_traces_by_their_encoded_size() {
    let (store, clock) = fresh();
    let engine = open(&store, &clock, false).await;
    // Each control byte becomes six JSON bytes (`\u0001`): 7 MiB of text is about 42 MiB of JSONL.
    let heavy = |t: u128, mib: usize| {
        let mut s = span(t, t * 10, T0, "heavy");
        s.prompt = Some("\u{1}".repeat(mib * 1024 * 1024));
        s
    };
    ingest(&engine, vec![heavy(60, 7)]).await;
    ingest(&engine, vec![heavy(61, 7)]).await;
    ingest(&engine, vec![heavy(62, 12)]).await;
    let ids = |t: &[u128]| t.iter().map(|t| TraceId(*t).to_ulid_string()).collect::<Vec<_>>();
    let mut req = ExportRequest { trace_ids: ids(&[60, 61]), format: ExportFormat::Jsonl, limit: 2, cursor: Some(String::new()), ..Default::default() };
    let mut pages = Vec::new();
    loop {
        let page = engine.export_page(&req).await.unwrap();
        assert!(page.bytes.len() <= 64 * 1024 * 1024);
        pages.push(std::str::from_utf8(&page.bytes).unwrap().lines().count());
        let Some(c) = page.next_cursor else { break };
        req.cursor = Some(c);
    }
    assert_eq!(pages, vec![1, 1], "each trace fits alone, both together do not");

    for cursor in [Some(String::new()), None] {
        let alone = ExportRequest { trace_ids: ids(&[62]), format: ExportFormat::Jsonl, cursor, ..Default::default() };
        assert!(matches!(engine.export_page(&alone).await.map(|_| ()), Err(KuraError::InvalidInput(_))), "one trace above the cap");
    }
}
