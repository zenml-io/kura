//! End-to-end tests for `--split-items` (`items.rs`): the same chat history resent by every LLM
//! call is stored once, trace and thread loads return the original prompts, and a search for a
//! message finds it once.

use crate::engine::{Config, Kura};
use crate::fuzz_tests::search_req;
use crate::items::ITEM_SPAN_TYPE;
use crate::model::{DeleteRequest, SearchCountMode, SearchReturnMode, Span, SpanBatch, SpanId, ThreadId, TraceId};

fn cfg(split: bool) -> Config {
    Config { split_items: split, auto_compact_wal_runs: 0, auto_compact_wal_rows: 0, ..Config::default() }
}

/// Prompt of call `n` in a session: system + `n` rounds of (user, assistant), all resent.
fn prompt(thread: &str, n: usize) -> String {
    let mut msgs = vec![r#"{"role":"system","content":"You are a careful agent."}"#.to_string()];
    for i in 0..n {
        msgs.push(format!(r#"{{"role":"user","content":"question zebra{thread}x{i} please"}}"#));
        msgs.push(format!(r#"{{"role":"assistant","content":"answer {thread} number {i}"}}"#));
    }
    format!("[{}]", msgs.join(","))
}

fn call(thread: &str, trace: u128, n: usize) -> Span {
    Span {
        trace_id: TraceId(trace),
        span_id: SpanId(trace * 1000 + n as u128),
        parent_span_id: None,
        thread_id: ThreadId(thread.into()),
        turn_index: n as i32,
        agent: "coder".into(),
        name: "chat".into(),
        span_type: "llm".into(),
        status: "ok".into(),
        model: Some("m".into()),
        provider: None,
        tool_name: None,
        start_time_ms: 1_000 + n as i64,
        end_time_ms: 1_500 + n as i64,
        arrival_time_ms: 2_000 + n as i64,
        input_tokens: 10,
        output_tokens: 5,
        cost_usd: 0.0,
        prompt: Some(prompt(thread, n)),
        completion: Some(format!("answer {thread} number {n}")),
        tool_io_text: None,
        attributes_json: r#"{"user":{"id":"u-7"}}"#.into(),
    }
}

async fn ingest(k: &Kura, spans: Vec<Span>) {
    k.ingest(SpanBatch { batch_id: None, spans }).await.unwrap();
}

async fn count(k: &Kura, q: &str) -> u64 {
    k.search(&search_req(q, 0, SearchCountMode::Exact, SearchReturnMode::Spans)).await.unwrap().total_matches
}

/// One thread, two traces, 12 calls, one batch per call (so repeats cross WAL runs).
async fn load(split: bool) -> Kura {
    let k = Kura::open_in_memory(cfg(split)).await.unwrap();
    for n in 1..=12 {
        ingest(&k, vec![call("t1", if n <= 6 { 1 } else { 2 }, n)]).await;
    }
    ingest(&k, vec![call("t2", 3, 2)]).await;
    k
}

#[tokio::test]
async fn loads_return_the_original_prompts_before_and_after_compaction() {
    let plain = load(false).await;
    let split = load(true).await;
    for compacted in [false, true] {
        if compacted {
            plain.compact_all().await.unwrap();
            split.compact_all().await.unwrap();
        }
        for trace in [1u128, 2, 3] {
            let a = plain.query_trace(TraceId(trace)).await.unwrap();
            let b = split.query_trace(TraceId(trace)).await.unwrap();
            assert_eq!(a.len(), b.len(), "trace {trace} compacted={compacted}");
            for (x, y) in a.iter().zip(&b) {
                assert_eq!((x.span_id, &x.prompt, &x.completion, &x.span_type), (y.span_id, &y.prompt, &y.completion, &y.span_type));
            }
            let a = plain.query_trace_detail(TraceId(trace)).await.unwrap();
            let b = split.query_trace_detail(TraceId(trace)).await.unwrap();
            assert_eq!(a.iter().map(|s| &s.prompt).collect::<Vec<_>>(), b.iter().map(|s| &s.prompt).collect::<Vec<_>>());
        }
        for thread in ["t1", "t2"] {
            let a = plain.query_thread(&ThreadId(thread.into())).await.unwrap();
            let b = split.query_thread(&ThreadId(thread.into())).await.unwrap();
            assert_eq!(a.len(), b.len(), "thread {thread} compacted={compacted}");
            assert!(a.iter().zip(&b).all(|(x, y)| x.prompt == y.prompt && x.span_id == y.span_id));
            let b = split.query_thread_detail(&ThreadId(thread.into())).await.unwrap();
            assert!(b.iter().all(|s| s.span_type != ITEM_SPAN_TYPE));
        }
    }
}

#[tokio::test]
async fn a_resent_message_is_stored_and_found_once() {
    let plain = load(false).await;
    let split = load(true).await;
    // "zebrat1x0" is in the first user message of t1, resent by all 12 calls.
    assert_eq!(count(&plain, "prompt:zebrat1x0").await, 12);
    for compacted in [false, true] {
        if compacted {
            split.compact_all().await.unwrap();
        }
        assert_eq!(count(&split, "prompt:zebrat1x0").await, 1, "compacted={compacted}");
        // Threads never share items: the system message is stored once per thread.
        assert_eq!(count(&split, "prompt:careful AND span_type:kura.item").await, 2);
        let hit = &split.search(&search_req("prompt:zebrat1x0", 5, SearchCountMode::Exact, SearchReturnMode::Spans)).await.unwrap().hits[0];
        assert_eq!((hit.span_type.as_str(), hit.name.as_str()), (ITEM_SPAN_TYPE, "user"));
        // Which calls were given that message: search for its id.
        assert_eq!(count(&split, &format!("prompt:{} AND span_type:llm", hit.span_id)).await, 12);
    }
    // t1: 12 calls + 1 system + 12 user + 12 assistant items. t2: 1 call + 5 items.
    // Without the split the same data is 13 rows holding 1 + 3 + 5 + ... + 25 + 5 = 174 messages.
    assert_eq!(split.stats().await.total_rows, 12 + 25 + 6);
}

#[tokio::test]
async fn deleting_a_thread_or_an_attribute_removes_its_items() {
    for req in [
        DeleteRequest { thread_id: Some("t1".into()), ..Default::default() },
        DeleteRequest { attr_path: Some("user.id".into()), attr_value: Some("u-7".into()), ..Default::default() },
    ] {
        let split = load(true).await;
        split.compact_all().await.unwrap();
        let by_attr = req.attr_path.is_some();
        split.delete_data(&req).await.unwrap();
        assert_eq!(count(&split, "zebrat1x0").await, 0);
        assert_eq!(count(&split, "zebrat2x0").await, if by_attr { 0 } else { 1 });
        assert_eq!(count(&split, "span_type:kura.item").await, if by_attr { 0 } else { 5 });
    }
}
