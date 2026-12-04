//! Saved rules end to end: storage and versions, the background watcher (settling, repeat
//! safety, restart and failover), verdict search and aggregation, dry-run, backfill, thread rules,
//! read-only replicas, and the HTTP routes. The differential, compaction and convergence checks
//! live in `rules_diff_tests.rs`.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{json, Value};

use crate::dst::FakeClock;
use crate::engine::{Config, Kura};
use crate::model::{AggregateGrain, AggregateRequest, Annotation, SearchRequest, Span, SpanBatch, SpanId, ThreadId, TraceId};
use crate::rules::{MatchMeans, RuleSpec};
use crate::rules_eval::{RuleBackfillRequest, RuleDryRunRequest, Scope};
use crate::rules_watch::{RuleWatcher, RuleWatcherConfig, WatchState};

pub(crate) const T0: i64 = 1_800_000_000_000;

pub(crate) fn span(tid: u128, sid: u128, parent: Option<u128>, start_ms: i64, tool: &str) -> Span {
    Span {
        trace_id: TraceId(tid),
        span_id: SpanId(sid),
        parent_span_id: parent.map(SpanId),
        thread_id: ThreadId(format!("th-{tid}")),
        turn_index: 0,
        agent: "planner".into(),
        name: if tool.is_empty() { "run".into() } else { format!("tool.{tool}") },
        span_type: if tool.is_empty() { "agent".into() } else { "tool".into() },
        status: "ok".into(),
        model: None,
        provider: None,
        tool_name: (!tool.is_empty()).then(|| tool.to_string()),
        start_time_ms: start_ms,
        end_time_ms: start_ms + 50,
        arrival_time_ms: start_ms + 60,
        input_tokens: 0,
        output_tokens: 0,
        cost_usd: 0.0,
        prompt: Some("p".into()),
        completion: Some("c".into()),
        tool_io_text: None,
        attributes_json: "{}".into(),
        feed_ms: None,
    }
}

/// A root span plus one child per tool, 1 s apart. Span ids are `tid * 100 + position`.
pub(crate) fn trace(tid: u128, base_ms: i64, tools: &[&str]) -> Vec<Span> {
    let root = tid * 100;
    let mut out = vec![span(tid, root, None, base_ms, "")];
    out.extend(tools.iter().enumerate().map(|(i, t)| span(tid, root + 1 + i as u128, Some(root), base_ms + 1_000 * (i as i64 + 1), t)));
    out
}

pub(crate) fn config(prefix: &str) -> Config {
    let mut cfg = Config::default();
    cfg.s3.prefix = prefix.into();
    cfg.auto_compact_wal_runs = 0;
    cfg
}

pub(crate) async fn open(store: &Arc<dyn object_store::ObjectStore>, clock: &Arc<FakeClock>, read_only: bool) -> Arc<Kura> {
    let mut cfg = config("rules");
    cfg.read_only = read_only;
    Arc::new(Kura::open_with_store_and_clock(cfg, store.clone(), clock.clone()).await.unwrap())
}

pub(crate) fn fresh() -> (Arc<dyn object_store::ObjectStore>, Arc<FakeClock>) {
    (Arc::new(object_store::memory::InMemory::new()), Arc::new(FakeClock::new(T0)))
}

pub(crate) async fn ingest(k: &Kura, spans: Vec<Span>) {
    k.ingest(SpanBatch { batch_id: None, spans }).await.unwrap();
}

pub(crate) fn spec(name: &str, body: Value) -> RuleSpec {
    let mut v = body;
    v["name"] = json!(name);
    serde_json::from_value(v).unwrap()
}

/// "verify must come before submit": a `submit` with no earlier `verify` is a violation.
fn verify_rule(name: &str) -> RuleSpec {
    spec(name, json!({"traces": {"ordering": {"first": {"tool_name": "verify"}, "second": {"tool_name": "submit"}, "must_precede": false}}, "match_means": "violation", "settled_for_ms": 0}))
}

/// Effective verdict annotations for `key` (any target), newest commit first.
pub(crate) async fn verdicts(k: &Kura, key: &str) -> Vec<Annotation> {
    k.list_annotations(None, None, Some(key)).await.unwrap()
}

pub(crate) fn label_of(anns: &[Annotation], tid: u128) -> Option<String> {
    let t = TraceId(tid).to_ulid_string();
    anns.iter().find(|a| a.trace_id.as_deref() == Some(t.as_str())).and_then(|a| a.label.clone())
}

/// Advance the clock past every feed stamp, then run one watcher pass.
pub(crate) async fn tick(k: &Kura, clock: &FakeClock, st: &mut WatchState) -> crate::rules_watch::TickReport {
    clock.advance_ms(1_000);
    st.tick(k).await.unwrap()
}

fn watch_cfg() -> RuleWatcherConfig {
    RuleWatcherConfig { poll_ms: 20, ..RuleWatcherConfig::default() }
}

#[tokio::test]
async fn rules_crud_versions_and_validation() {
    let (store, clock) = fresh();
    let k = open(&store, &clock, false).await;
    let r = k.create_rule(verify_rule("verify-first")).await.unwrap();
    assert_eq!((r.version, r.match_means), (1, MatchMeans::Violation));
    assert!(k.create_rule(verify_rule("verify-first")).await.is_err(), "duplicate create must fail");
    // Re-applying the same definition keeps the version; a real change bumps it.
    assert_eq!(k.put_rule("verify-first", verify_rule("verify-first")).await.unwrap().version, 1);
    let mut changed = verify_rule("verify-first");
    changed.description = Some("approval gate".into());
    assert_eq!(k.put_rule("verify-first", changed).await.unwrap().version, 2);
    assert_eq!(k.list_rules().await.unwrap().len(), 1);

    for bad in [
        json!({"name": "Bad Name", "traces": {}, "match_means": "pass"}),
        json!({"name": "dry-run", "traces": {}, "match_means": "pass"}),
        json!({"name": "x", "match_means": "pass"}),
        json!({"name": "x", "traces": {}, "threads": {}, "match_means": "pass"}),
        json!({"name": "x", "traces": {"window_start_ms": 1}, "match_means": "pass"}),
        json!({"name": "x", "traces": {"score_filter": {}}, "match_means": "pass"}),
        json!({"name": "x", "traces": {}, "q": "status:(", "match_means": "pass"}),
    ] {
        let s: RuleSpec = serde_json::from_value(bad.clone()).unwrap();
        assert!(k.create_rule(s).await.is_err(), "{bad} must be rejected");
    }
    assert!(k.delete_rule("verify-first").await.unwrap());
    assert!(!k.delete_rule("verify-first").await.unwrap());
    assert!(k.list_rules().await.unwrap().is_empty());
}

#[tokio::test]
async fn ordering_within_ms_limits_the_gap_in_trace_queries() {
    let (store, clock) = fresh();
    let k = open(&store, &clock, false).await;
    // Trace 1: verify, then submit 1 s later. Trace 2: verify, then submit 3 s later.
    ingest(&k, trace(1, T0, &["verify", "submit"])).await;
    ingest(&k, trace(2, T0, &["verify", "x", "submit"])).await;
    let q = |within: Option<u64>, must: bool| {
        serde_json::from_value::<crate::model::TracePatternQuery>(json!({"ordering": {"first": {"tool_name": "verify"}, "second": {"tool_name": "submit"}, "must_precede": must, "within_ms": within}})).unwrap()
    };
    let ids = |r: crate::model::TracePatternResponse| r.hits.into_iter().map(|h| h.trace_id).collect::<HashSet<_>>();
    let (t1, t2) = (TraceId(1).to_ulid_string(), TraceId(2).to_ulid_string());
    assert_eq!(ids(k.query_traces(&q(None, true)).await.unwrap()), HashSet::from([t1.clone(), t2.clone()]));
    assert_eq!(ids(k.query_traces(&q(Some(1_500), true)).await.unwrap()), HashSet::from([t1.clone()]));
    assert_eq!(ids(k.query_traces(&q(Some(1_500), false)).await.unwrap()), HashSet::from([t2.clone()]));
    assert!(ids(k.query_traces(&q(Some(2_000), false)).await.unwrap()).is_empty());
}

#[tokio::test]
async fn watcher_writes_one_verdict_and_never_repeats_it() {
    let (store, clock) = fresh();
    let k = open(&store, &clock, false).await;
    k.create_rule(verify_rule("verify-first")).await.unwrap();
    let mut st = WatchState::new(watch_cfg());
    tick(&k, &clock, &mut st).await; // first start: begins at the current feed position
    ingest(&k, trace(1, T0, &["search", "submit"])).await; // violation
    ingest(&k, trace(2, T0, &["verify", "submit"])).await; // pass
    let r = tick(&k, &clock, &mut st).await;
    assert_eq!((r.judged, r.written), (2, 2), "{r:?}");
    let anns = verdicts(&k, "rule:verify-first").await;
    assert_eq!(label_of(&anns, 1).as_deref(), Some("violation"));
    assert_eq!(label_of(&anns, 2).as_deref(), Some("pass"));
    let v1 = anns.iter().find(|a| a.trace_id == Some(TraceId(1).to_ulid_string())).unwrap();
    assert_eq!(v1.source, crate::rules::VERDICT_SOURCE);
    assert_eq!((v1.span_id.as_deref(), v1.score), (None, Some(1.0)));
    let c = v1.comment.as_deref().unwrap();
    assert!(c.starts_with("v1 violation: ordering") && c.contains(&format!("(step 3, span {})", SpanId(102).to_ulid_string())), "{c}");

    // Nothing new: no judging, no writes. Judging again by hand writes nothing either.
    let generation = k.generation();
    assert_eq!(tick(&k, &clock, &mut st).await.written, 0);
    let rule = k.get_rule("verify-first").await.unwrap().unwrap();
    let all: HashSet<TraceId> = [TraceId(1), TraceId(2)].into();
    let again = k.judge_rule(&rule, Scope::Traces(&all), true).await.unwrap();
    let items: Vec<_> = again.into_iter().map(|v| (rule.clone(), v)).collect();
    assert_eq!(k.write_verdicts(&items).await.unwrap(), 0);
    assert_eq!(k.generation(), generation, "an unchanged verdict must not touch CURRENT");
    // A restarted watcher re-reads from rules/STATE and still writes nothing.
    let mut restarted = WatchState::new(watch_cfg());
    assert_eq!(tick(&k, &clock, &mut restarted).await.written, 0);
    assert_eq!(k.generation(), generation);
    assert_eq!(verdicts(&k, "rule:verify-first").await.len(), 2);
}

#[tokio::test]
async fn late_spans_replace_the_verdict_and_new_versions_rewrite_it() {
    let (store, clock) = fresh();
    let k = open(&store, &clock, false).await;
    k.create_rule(verify_rule("verify-first")).await.unwrap();
    let mut st = WatchState::new(watch_cfg());
    tick(&k, &clock, &mut st).await;
    let mut spans = trace(1, T0, &["verify", "submit"]);
    let late = spans.pop().unwrap();
    ingest(&k, spans).await;
    tick(&k, &clock, &mut st).await;
    assert_eq!(label_of(&verdicts(&k, "rule:verify-first").await, 1).as_deref(), Some("pass"));
    // A second submit with no verify before it (earlier start) arrives late.
    let mut early_submit = late.clone();
    early_submit.span_id = SpanId(150);
    early_submit.start_time_ms = T0 + 500;
    ingest(&k, vec![late, early_submit]).await;
    tick(&k, &clock, &mut st).await;
    let anns = verdicts(&k, "rule:verify-first").await;
    assert_eq!(anns.len(), 1, "the newer verdict replaces the older one");
    assert_eq!(label_of(&anns, 1).as_deref(), Some("violation"));
    // A settled trace is not judged again until its spans change or the rule does.
    let mut v2 = verify_rule("verify-first");
    v2.description = Some("v2".into());
    k.put_rule("verify-first", v2).await.unwrap();
    ingest(&k, trace(2, T0, &["submit"])).await;
    tick(&k, &clock, &mut st).await;
    let anns = verdicts(&k, "rule:verify-first").await;
    let comment = |tid: u128| anns.iter().find(|a| a.trace_id == Some(TraceId(tid).to_ulid_string())).and_then(|a| a.comment.clone()).unwrap();
    assert!(comment(1).starts_with("v1 "), "{}", comment(1));
    assert!(comment(2).starts_with("v2 "), "{}", comment(2));
    // Backfill re-judges history with the new version, replacing trace 1's verdict.
    let b = k.backfill_rule("verify-first", &RuleBackfillRequest::default()).await.unwrap();
    assert_eq!((b.judged, b.violations, b.written), (2, 2, 1), "{b:?}");
    let anns = verdicts(&k, "rule:verify-first").await;
    assert!(anns.iter().all(|a| a.comment.as_deref().unwrap().starts_with("v2 ")), "{anns:?}");
}

#[tokio::test]
async fn traces_wait_until_settled() {
    let (store, clock) = fresh();
    let k = open(&store, &clock, false).await;
    let mut s = verify_rule("slow");
    s.settled_for_ms = Some(60_000);
    k.create_rule(s).await.unwrap();
    let mut st = WatchState::new(watch_cfg());
    tick(&k, &clock, &mut st).await;
    ingest(&k, trace(1, T0, &["submit"])).await;
    assert_eq!(tick(&k, &clock, &mut st).await.judged, 0, "trace is still within settled_for_ms");
    assert_eq!(st.pending_len(), 1);
    clock.advance_ms(30_000);
    ingest(&k, vec![span(1, 199, Some(100), T0 + 9_000, "verify")]).await; // activity restarts the clock
    clock.advance_ms(40_000);
    assert_eq!(tick(&k, &clock, &mut st).await.judged, 0);
    clock.advance_ms(30_000);
    assert_eq!(tick(&k, &clock, &mut st).await.judged, 1);
    assert_eq!(st.pending_len(), 0);
}

#[tokio::test]
async fn rules_survive_restart_reach_replicas_and_run_without_polling() {
    let (store, clock) = fresh();
    let k = open(&store, &clock, false).await;
    k.create_rule(verify_rule("verify-first")).await.unwrap();
    k.shutdown().await;
    drop(k);

    let replica = open(&store, &clock, true).await;
    assert_eq!(replica.list_rules().await.unwrap().len(), 1, "replicas read rules/CURRENT");
    assert!(replica.create_rule(verify_rule("other")).await.is_err());
    assert!(RuleWatcher::spawn(&replica, watch_cfg()).is_none(), "replicas never judge");

    let k = open(&store, &clock, false).await;
    assert_eq!(k.get_rule("verify-first").await.unwrap().unwrap().version, 1);
    let watcher = RuleWatcher::spawn(&k, watch_cfg()).unwrap();
    // Let the watcher record its starting position before ingesting.
    tokio::time::sleep(Duration::from_millis(100)).await;
    ingest(&k, trace(7, T0, &["submit"])).await;
    let mut found = None;
    for _ in 0..200 {
        clock.advance_ms(100);
        found = label_of(&verdicts(&k, "rule:verify-first").await, 7);
        if found.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    watcher.stop().await;
    assert_eq!(found.as_deref(), Some("violation"), "the background watcher judges new traces by itself");
}

#[tokio::test]
async fn verdicts_are_searchable_and_aggregatable_and_dry_run_writes_nothing() {
    let (store, clock) = fresh();
    let k = open(&store, &clock, false).await;
    for (tid, tools) in [(1, vec!["submit"]), (2, vec!["verify", "submit"]), (3, vec!["search", "submit"])] {
        ingest(&k, trace(tid, T0, &tools)).await;
    }
    k.create_rule(verify_rule("verify-first")).await.unwrap();

    let generation = k.generation();
    let dry = k.dry_run_rule(&RuleDryRunRequest { name: Some("verify-first".into()), include_passes: true, ..Default::default() }).await.unwrap();
    assert_eq!((dry.judged, dry.violations, dry.passes, dry.verdicts.len()), (3, 2, 1, 3));
    let unsaved = RuleDryRunRequest { rule: Some(spec("draft", json!({"traces": {"no_node": {"tool_name": "search"}}, "match_means": "pass"}))), ..Default::default() };
    let dry = k.dry_run_rule(&unsaved).await.unwrap();
    assert_eq!((dry.violations, dry.verdicts.len()), (1, 1));
    assert_eq!(dry.verdicts[0].span_id, Some(SpanId(301).to_ulid_string()));
    let pattern = json!({"traces": {"step_pattern": {"sequence": [{"step": {"tool_name": "submit"}}], "absent": [{"step": {"tool_name": "verify"}, "before": 0}]}}, "match_means": "violation"});
    let dry = k.dry_run_rule(&RuleDryRunRequest { rule: Some(spec("steps", pattern)), ..Default::default() }).await.unwrap();
    let named: Vec<(Option<String>, Option<usize>)> = dry.verdicts.iter().map(|v| (v.span_id.clone(), v.step)).collect();
    assert_eq!(named, vec![(Some(SpanId(101).to_ulid_string()), Some(2)), (Some(SpanId(302).to_ulid_string()), Some(3))], "step_pattern witness (1-based steps)");
    assert_eq!(k.generation(), generation, "dry-run writes nothing");
    assert!(verdicts(&k, "rule:verify-first").await.is_empty());

    let b = k.backfill_rule("verify-first", &RuleBackfillRequest::default()).await.unwrap();
    assert_eq!((b.judged, b.violations, b.written, b.next_cursor), (3, 2, 3, None));
    let found = k.search(&serde_json::from_value::<SearchRequest>(json!({"q": "label.rule:verify-first:violation", "limit": 100})).unwrap()).await.unwrap();
    let traces: HashSet<String> = found.hits.iter().map(|h| h.trace_id.clone()).collect();
    assert_eq!(traces, HashSet::from([TraceId(1).to_ulid_string(), TraceId(3).to_ulid_string()]));
    let agg = k
        .aggregate(&AggregateRequest { grain: AggregateGrain::Traces, group_by: vec!["label.rule:verify-first".into()], ..serde_json::from_value(json!({})).unwrap() })
        .await
        .unwrap();
    let count = |label: &str| agg.rows.iter().find(|r| r.group.values().any(|v| v == label)).map(|r| r.count);
    assert_eq!((count("violation"), count("pass")), (Some(2), Some(1)), "{:?}", agg.rows);
}

#[tokio::test]
async fn backfill_pages_with_cursors_and_scopes_by_q() {
    let (store, clock) = fresh();
    let k = open(&store, &clock, false).await;
    for tid in 1..=5u128 {
        let mut t = trace(tid, T0 + tid as i64 * 10_000, &["submit"]);
        if tid % 2 == 0 {
            t.iter_mut().for_each(|s| s.agent = "billing".into());
        }
        ingest(&k, t).await;
    }
    let mut s = verify_rule("billing-verify");
    s.q = Some("agent:billing".into());
    k.create_rule(s).await.unwrap();
    let (mut judged, mut cursor, mut calls) = (0, None, 0);
    loop {
        let b = k.backfill_rule("billing-verify", &RuleBackfillRequest { cursor: cursor.clone(), max_targets: Some(2), ..Default::default() }).await.unwrap();
        judged += b.judged;
        calls += 1;
        cursor = b.next_cursor;
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!((judged, calls), (2, 3), "5 traces in pages of 2; only the 2 billing traces are in scope");
    let anns = verdicts(&k, "rule:billing-verify").await;
    assert_eq!(anns.len(), 2);
    assert!(label_of(&anns, 2).is_some() && label_of(&anns, 4).is_some() && label_of(&anns, 1).is_none());
}

#[tokio::test]
async fn thread_rules_write_thread_verdicts() {
    let (store, clock) = fresh();
    let k = open(&store, &clock, false).await;
    k.create_rule(spec("one-trace-threads", json!({"threads": {"min_traces": 2}, "match_means": "pass", "settled_for_ms": 0}))).await.unwrap();
    let mut st = WatchState::new(watch_cfg());
    tick(&k, &clock, &mut st).await;
    let mut a = trace(1, T0, &["x"]);
    let mut b = trace(2, T0 + 5_000, &["y"]);
    a.iter_mut().chain(b.iter_mut()).for_each(|s| s.thread_id = ThreadId("conv-1".into()));
    ingest(&k, a).await;
    ingest(&k, trace(3, T0, &["z"])).await;
    tick(&k, &clock, &mut st).await;
    let anns = verdicts(&k, "rule:one-trace-threads").await;
    let label = |th: &str| anns.iter().find(|x| x.thread_id.as_deref() == Some(th) && x.trace_id.is_none()).and_then(|x| x.label.clone());
    assert_eq!((label("conv-1").as_deref(), label("th-3").as_deref()), (Some("violation"), Some("violation")));
    ingest(&k, b).await; // the thread's second trace arrives: it now passes
    tick(&k, &clock, &mut st).await;
    let anns = verdicts(&k, "rule:one-trace-threads").await;
    let label = |th: &str| anns.iter().find(|x| x.thread_id.as_deref() == Some(th)).and_then(|x| x.label.clone());
    assert_eq!(label("conv-1").as_deref(), Some("pass"));
}

#[tokio::test]
async fn rule_routes_over_http() {
    let (store, clock) = fresh();
    let k = open(&store, &clock, false).await;
    ingest(&k, trace(1, T0, &["submit"])).await;
    let (addr, srv) = crate::auth_tests::spawn(k.clone(), crate::auth::Authenticator::new(&Default::default(), true).unwrap()).await;
    let send = |m: &'static str, p: String, b: Option<Value>| async move {
        let (status, resp) = crate::auth_tests::send(addr, m, &p, None, b.map(|b| b.to_string()).as_deref(), true).await;
        (status, resp.split_once("\r\n\r\n").map(|(_, b)| b.to_string()).unwrap_or_default())
    };
    let body = json!({"name": "verify-first", "traces": {"ordering": {"first": {"tool_name": "verify"}, "second": {"tool_name": "submit"}, "must_precede": false}}, "match_means": "violation"});
    assert_eq!(send("POST", "/v1/rules".into(), Some(body.clone())).await.0, 201);
    assert_eq!(send("POST", "/v1/rules".into(), Some(body.clone())).await.0, 409);
    let (status, got) = send("GET", "/v1/rules/verify-first".into(), None).await;
    assert!(status == 200 && got.contains("\"version\":1"), "{got}");
    assert_eq!(send("GET", "/v1/rules/missing".into(), None).await.0, 404);
    let (status, dry) = send("POST", "/v1/rules/dry-run".into(), Some(json!({"name": "verify-first"}))).await;
    assert!(status == 200 && dry.contains("\"violations\":1"), "{dry}");
    let mut changed = body.clone();
    changed["match_means"] = json!("pass");
    let (status, put) = send("PUT", "/v1/rules/verify-first".into(), Some(changed)).await;
    assert!(status == 200 && put.contains("\"version\":2"), "{put}");
    let (status, bf) = send("POST", "/v1/rules/verify-first/backfill".into(), None).await;
    assert!(status == 200 && bf.contains("\"written\":1"), "{bf}");
    assert_eq!(send("POST", "/v1/rules/missing/backfill".into(), None).await.0, 404);
    let (status, list) = send("GET", "/v1/rules".into(), None).await;
    assert!(status == 200 && list.contains("verify-first"), "{list}");
    assert_eq!(send("DELETE", "/v1/rules/verify-first".into(), None).await.0, 200);
    assert_eq!(send("DELETE", "/v1/rules/verify-first".into(), None).await.0, 404);
    assert_eq!(send("POST", "/v1/rules".into(), Some(json!({"name": "x"}))).await.0, 400);
    crate::auth_tests::stop(k, srv).await;
}
