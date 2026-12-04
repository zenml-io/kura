//! Regressions for saved rules found in review: verdicts that flip back (`pass -> violation ->
//! pass`) on traces and threads, concurrent and stale-version verdict writes, a watcher with no
//! `rules/STATE` after a crash, the exact backfill budget, the bounded feed read, threads of
//! multi-thread traces and invalid thread ids, and the `any_child` witness over HTTP.

use std::collections::HashSet;

use serde_json::{json, Value};

use crate::model::{Annotation, SpanId, ThreadId, TraceId};
use crate::rules::RuleSpec;
use crate::rules_eval::{RuleBackfillRequest, RuleVerdict, Scope};
use crate::rules_tests::{fresh, ingest, label_of, open, span, spec, tick, trace, verdicts, T0};
use crate::rules_watch::{RuleWatcherConfig, WatchState};

fn cfg() -> RuleWatcherConfig {
    RuleWatcherConfig { poll_ms: 20, ..RuleWatcherConfig::default() }
}

/// "no span ends in error": any error span is a violation.
fn no_error_rule(name: &str) -> RuleSpec {
    spec(name, json!({"traces": {"no_node": {"status": "error"}}, "match_means": "pass", "settled_for_ms": 0}))
}

/// Every annotation ever committed for `key` (not only the effective ones), oldest first.
async fn history(k: &crate::engine::Kura, key: &str) -> Vec<Annotation> {
    let snap = k.catalog.pin();
    let mut all: Vec<Annotation> = crate::catalog::load_all_annotations(&k.io, &snap).await.unwrap().into_iter().filter(|a| a.key == key).collect();
    all.sort_by_key(|a| (a.commit_gen, a.batch_index));
    all
}

#[tokio::test]
async fn trace_verdict_flips_back_to_pass_after_a_dedup_correction() {
    let (store, clock) = fresh();
    let k = open(&store, &clock, false).await;
    k.create_rule(no_error_rule("no-error")).await.unwrap();
    let mut st = WatchState::new(cfg());
    tick(&k, &clock, &mut st).await;
    ingest(&k, trace(1, T0, &["search"])).await;
    tick(&k, &clock, &mut st).await;
    assert_eq!(label_of(&verdicts(&k, "rule:no-error").await, 1).as_deref(), Some("pass"));
    // A late span fails: violation.
    let mut late = span(1, 150, Some(100), T0 + 2_000, "submit");
    late.status = "error".into();
    ingest(&k, vec![late.clone()]).await;
    tick(&k, &clock, &mut st).await;
    assert_eq!(label_of(&verdicts(&k, "rule:no-error").await, 1).as_deref(), Some("violation"));
    // The same span is re-sent with status ok and a later arrival: the corrected copy wins
    // (`dedup.rs`), so the trace passes again, with the very same content as the first pass.
    let mut fixed = late;
    fixed.status = "ok".into();
    fixed.arrival_time_ms += 10_000;
    ingest(&k, vec![fixed]).await;
    tick(&k, &clock, &mut st).await;
    let anns = verdicts(&k, "rule:no-error").await;
    assert_eq!(label_of(&anns, 1).as_deref(), Some("pass"), "the second pass must not be swallowed as a retry of the first: {anns:?}");
    let labels: Vec<Option<String>> = history(&k, "rule:no-error").await.into_iter().map(|a| a.label).collect();
    assert_eq!(labels, vec![Some("pass".into()), Some("violation".into()), Some("pass".into())]);
}

#[tokio::test]
async fn thread_verdict_flips_back_to_pass_across_turns() {
    let (store, clock) = fresh();
    let k = open(&store, &clock, false).await;
    k.create_rule(spec("ended-error", json!({"threads": {"ended_after_error": true}, "match_means": "violation", "settled_for_ms": 0}))).await.unwrap();
    let mut st = WatchState::new(cfg());
    tick(&k, &clock, &mut st).await;
    let turn = |tid: u128, base: i64, status: &str| {
        let mut t = trace(tid, base, &["reply"]);
        t.iter_mut().for_each(|s| s.thread_id = ThreadId("conv-1".into()));
        t.last_mut().unwrap().status = status.into();
        t
    };
    let label = |anns: &[Annotation]| anns.iter().find(|a| a.thread_id.as_deref() == Some("conv-1")).and_then(|a| a.label.clone());
    for (tid, base, status, want) in [(1, T0, "ok", "pass"), (2, T0 + 10_000, "error", "violation"), (3, T0 + 20_000, "ok", "pass")] {
        ingest(&k, turn(tid, base, status)).await;
        tick(&k, &clock, &mut st).await;
        assert_eq!(label(&verdicts(&k, "rule:ended-error").await).as_deref(), Some(want), "after turn {tid}");
    }
    assert_eq!(history(&k, "rule:ended-error").await.len(), 3);
}

#[tokio::test]
async fn concurrent_writes_write_once_and_stale_versions_never_win() {
    let (store, clock) = fresh();
    let k = open(&store, &clock, false).await;
    ingest(&k, trace(1, T0, &["search"])).await;
    ingest(&k, trace(2, T0, &["search"])).await;
    let mut s = no_error_rule("no-error");
    s.match_means = crate::rules::MatchMeans::Violation; // every trace without an error violates
    let v1 = k.create_rule(s.clone()).await.unwrap();
    let (one, both): (HashSet<TraceId>, HashSet<TraceId>) = ([TraceId(1)].into(), [TraceId(1), TraceId(2)].into());
    let items = |rule: &crate::rules::SavedRule, vs: Vec<RuleVerdict>| vs.into_iter().map(|v| (rule.clone(), v)).collect::<Vec<_>>();
    let v1_items = items(&v1, k.judge_rule(&v1, Scope::Traces(&one), true).await.unwrap());
    let watcher_items = items(&v1, k.judge_rule(&v1, Scope::Traces(&both), true).await.unwrap());
    // The watcher (traces 1 and 2) and a backfill (trace 1) overlap. Their batches differ, so
    // idempotency keys cannot help; only the lock keeps trace 1 from being written twice.
    // Holding the lock stalls a writer between its compare and its write; the other then sees
    // the first one's verdict once the lock is free.
    let held = k.rule_verdict_lock.lock().await;
    let (k2, items2) = (k.clone(), watcher_items.clone());
    let first = tokio::spawn(async move { k2.write_verdicts(&items2).await.unwrap() });
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert!(!first.is_finished(), "write_verdicts must wait for the verdict lock");
    assert!(history(&k, "rule:no-error").await.is_empty());
    drop(held);
    let (a, b) = tokio::join!(first, k.write_verdicts(&v1_items));
    assert_eq!(a.unwrap() + b.unwrap(), 2);
    assert_eq!(history(&k, "rule:no-error").await.len(), 2);

    // A backfill judged with v1 is still running when v2 is saved and its verdict written.
    s.description = Some("v2".into());
    let v2 = k.put_rule("no-error", s).await.unwrap();
    assert_eq!(v2.version, 2);
    let v2_items = items(&v2, k.judge_rule(&v2, Scope::Traces(&one), true).await.unwrap());
    assert_eq!(k.write_verdicts(&v2_items).await.unwrap(), 1);
    // The stale v1 verdicts arrive last and differ from what is stored: they are dropped.
    let mut stale = v1_items.clone();
    stale[0].1.comment.push_str(" (stale)");
    assert_eq!(k.write_verdicts(&stale).await.unwrap(), 0, "a v1 verdict must never replace a v2 verdict");
    let anns = verdicts(&k, "rule:no-error").await;
    assert!(anns[0].comment.as_deref().unwrap().starts_with("v2 "), "{anns:?}");
    // A deleted and re-created rule restarts at v1; verdicts of the old v1 are still stale.
    k.delete_rule("no-error").await.unwrap();
    clock.advance_ms(5);
    k.create_rule(no_error_rule("no-error")).await.unwrap();
    assert_eq!(k.write_verdicts(&stale).await.unwrap(), 0);
}

#[tokio::test]
async fn watcher_without_state_judges_traces_from_rule_creation_on() {
    let (store, clock) = fresh();
    let k = open(&store, &clock, false).await;
    ingest(&k, trace(1, T0, &["submit"])).await; // before the rule: history, left to backfill
    clock.advance_ms(1_000);
    k.create_rule(no_error_rule("no-error")).await.unwrap();
    assert!(k.get_rule("no-error").await.unwrap().unwrap().created_feed_ms.is_some());
    clock.advance_ms(1_000);
    ingest(&k, trace(2, T0, &["submit"])).await; // after the rule, before any checkpoint
    // The writer crashes before its watcher ever saved rules/STATE; a fresh watcher starts.
    assert!(k.io.get_with_etag(&k.io.prefixed_key(crate::rules_watch::STATE_KEY)).await.unwrap().is_none());
    let mut st = WatchState::new(cfg());
    tick(&k, &clock, &mut st).await;
    let anns = verdicts(&k, "rule:no-error").await;
    assert_eq!(label_of(&anns, 2).as_deref(), Some("pass"), "trace 2 arrived after the rule was created: {anns:?}");
    assert_eq!(label_of(&anns, 1), None, "trace 1 predates the rule");
}

#[tokio::test]
async fn backfill_never_judges_more_than_max_targets() {
    let (store, clock) = fresh();
    let k = open(&store, &clock, false).await;
    ingest(&k, (1..=600u128).flat_map(|t| trace(t, T0 + t as i64, &["search"])).collect()).await;
    k.create_rule(no_error_rule("no-error")).await.unwrap();
    let b = k.backfill_rule("no-error", &RuleBackfillRequest { max_targets: Some(501), ..Default::default() }).await.unwrap();
    assert_eq!((b.judged, b.written), (501, 501), "{b:?}");
    assert!(b.next_cursor.is_some());
    let rest = k.backfill_rule("no-error", &RuleBackfillRequest { cursor: b.next_cursor, ..Default::default() }).await.unwrap();
    assert_eq!((rest.judged, rest.next_cursor), (99, None));
    assert_eq!(verdicts(&k, "rule:no-error").await.len(), 600);
}

#[tokio::test]
async fn watcher_reads_a_bounded_number_of_feed_rows_per_tick_in_feed_order() {
    let (store, clock) = fresh();
    let k = open(&store, &clock, false).await;
    k.create_rule(no_error_rule("no-error")).await.unwrap();
    let mut st = WatchState::new(RuleWatcherConfig { max_rows_per_tick: 4, ..cfg() });
    tick(&k, &clock, &mut st).await;
    // Five runs of two traces each (3 spans per trace): 30 rows.
    for b in 0..5u128 {
        ingest(&k, (1..=2u128).flat_map(|i| trace(b * 10 + i, T0, &["a", "b"])).collect()).await;
    }
    let mut reads = Vec::new();
    for _ in 0..20 {
        let r = tick(&k, &clock, &mut st).await;
        reads.push(r.read);
        if !r.backlog && r.read == 0 {
            break;
        }
    }
    assert!(reads.iter().all(|&n| n <= 4), "{reads:?}");
    assert_eq!(reads.iter().sum::<usize>(), 30, "{reads:?}");
    assert_eq!(verdicts(&k, "rule:no-error").await.len(), 10, "every trace is judged");
}

#[tokio::test]
async fn thread_rules_judge_every_thread_of_a_trace_and_skip_invalid_ids() {
    let (store, clock) = fresh();
    let k = open(&store, &clock, false).await;
    k.create_rule(spec("min2", json!({"threads": {"min_traces": 2}, "match_means": "pass", "settled_for_ms": 0}))).await.unwrap();
    let mut st = WatchState::new(cfg());
    tick(&k, &clock, &mut st).await;
    // One trace whose spans belong to three threads, two of them invalid annotation targets.
    let mut t = trace(1, T0, &["a", "b", "c"]);
    t[0].thread_id = ThreadId("root-thread".into());
    t[1].thread_id = ThreadId("child-thread".into());
    t[2].thread_id = ThreadId("   ".into());
    t[3].thread_id = ThreadId(" padded ".into());
    ingest(&k, t).await;
    let r = tick(&k, &clock, &mut st).await;
    let threads: HashSet<String> = verdicts(&k, "rule:min2").await.into_iter().filter_map(|a| a.thread_id).collect();
    assert_eq!(threads, HashSet::from(["root-thread".to_string(), "child-thread".to_string()]), "{r:?}");
    assert_eq!(st.pending_len(), 0, "the tick finished instead of failing on an invalid thread id");
}

#[tokio::test]
async fn any_child_witness_names_the_errored_child_over_http() {
    let (store, clock) = fresh();
    let k = open(&store, &clock, false).await;
    let mut t = trace(1, T0, &["search", "submit"]);
    t[2].status = "error".into(); // root ok, child `submit` (span 102, step 3) failed
    ingest(&k, t).await;
    let (addr, srv) = crate::auth_tests::spawn(k.clone(), crate::auth::Authenticator::new(&Default::default(), true).unwrap()).await;
    let send = |m: &'static str, p: &'static str, b: Option<Value>| async move {
        let (status, resp) = crate::auth_tests::send(addr, m, p, None, b.map(|b| b.to_string()).as_deref(), true).await;
        (status, serde_json::from_str::<Value>(resp.split_once("\r\n\r\n").map(|(_, b)| b).unwrap_or_default()).unwrap_or(Value::Null))
    };
    let rule = json!({"name": "hidden-failure", "traces": {"root": {"status": "ok"}, "any_child": {"status": "error"}}, "match_means": "violation"});
    assert_eq!(send("POST", "/v1/rules", Some(rule)).await.0, 201);
    let child = SpanId(102).to_ulid_string();
    let (status, dry) = send("POST", "/v1/rules/dry-run", Some(json!({"name": "hidden-failure"}))).await;
    assert_eq!(status, 200, "{dry}");
    let v = &dry["verdicts"][0];
    assert_eq!((v["span_id"].as_str(), v["step"].as_u64()), (Some(child.as_str()), Some(3)), "{dry}");
    assert_eq!(send("POST", "/v1/rules/dry-run", Some(json!({"name": "missing"}))).await.0, 404);
    let (status, bf) = send("POST", "/v1/rules/hidden-failure/backfill", None).await;
    assert!(status == 200 && bf["written"] == 1, "{bf}");
    let anns = verdicts(&k, "rule:hidden-failure").await;
    let c = anns[0].comment.as_deref().unwrap();
    assert!(c.contains("any_child: root status=ok with child status=error") && c.contains(&format!("(step 3, span {child})")), "{c}");
    crate::auth_tests::stop(k, srv).await;
}
