//! Deterministic, stable-toolchain fuzz and metamorphic tests for Kura's untrusted inputs.
//!
//! These run under plain `cargo test` (no nightly / `cargo-fuzz` needed) with a fixed seed so
//! failures are reproducible. Raise the budget with `KURA_FUZZ_ITERS=<n>` (default 1x) and pick a
//! different seed with `KURA_FUZZ_SEED=<u64>` for longer local campaigns.
//!
//! - Parsers/decoders must never panic on arbitrary input: they return `Ok` or `Err`.
//! - Search must be *layout-invariant*: the same spans ingested as many small WAL runs or as
//!   one compacted run answer every query with the same exact count and the same hits.

use std::io::Write;

use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::{any_value::Value as ProtoVal, AnyValue, KeyValue};
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span as ProtoSpan};
use prost::Message;

use crate::engine::{Config, Kura};
use crate::model::{
    SearchCountMode, SearchRequest, SearchReturnMode, Span, SpanBatch, SpanId, ThreadId, TraceId,
};
use crate::search::parse_query;
use crate::wire::{decode_json_batch, decode_otlp_json, decode_otlp_protobuf, decompress_http_body};

/// xorshift64* — tiny, deterministic, dependency-free.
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

    fn pick<'a, T>(&mut self, xs: &'a [T]) -> &'a T {
        &xs[self.below(xs.len())]
    }

    fn chance(&mut self, percent: usize) -> bool {
        self.below(100) < percent
    }
}

fn budget(default: usize) -> usize {
    let mult = std::env::var("KURA_FUZZ_ITERS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(1)
        .max(1);
    default * mult
}

/// Apply 1–4 random byte-level mutations (flip, overwrite, truncate, insert, splice).
fn mutate(rng: &mut Rng, input: &[u8]) -> Vec<u8> {
    let mut out = input.to_vec();
    for _ in 0..1 + rng.below(4) {
        match rng.below(6) {
            0 if !out.is_empty() => {
                let i = rng.below(out.len());
                out[i] ^= 1 << rng.below(8);
            }
            1 if !out.is_empty() => {
                let i = rng.below(out.len());
                out[i] = *rng.pick(&[0u8, 0x7f, 0x80, 0xff, b'"', b'{', b'[', b'\\', b'9']);
            }
            2 if !out.is_empty() => {
                let n = rng.below(out.len());
                out.truncate(n);
            }
            3 => {
                let i = rng.below(out.len() + 1);
                let b = (rng.next() & 0xff) as u8;
                out.insert(i, b);
            }
            4 if out.len() > 2 => {
                let a = rng.below(out.len());
                let b = a + rng.below(out.len() - a);
                let chunk = out[a..b].to_vec();
                let at = rng.below(out.len() + 1);
                out.splice(at..at, chunk);
            }
            _ => {
                let i = rng.below(out.len() + 1);
                out.splice(i..i, b"\xffKURA\x00".iter().copied());
            }
        }
    }
    out
}

fn random_bytes(rng: &mut Rng, max_len: usize) -> Vec<u8> {
    (0..rng.below(max_len + 1)).map(|_| (rng.next() & 0xff) as u8).collect()
}

// ---------------------------------------------------------------------------------------------
// 1. Search query parser
// ---------------------------------------------------------------------------------------------

const QUERY_PIECES: &[&str] = &[
    "(", ")", "\"", "*", ":", " AND ", " OR ", " NOT ", "-", ">", "<", ">=", "<=", "=", ".", "_",
    "/", " ", "  ", "prompt:", "completion:", "tool:", "error:", "agent:", "status:", "model:",
    "provider:", "tool_name:", "span_type:", "name:", "duration:", "start:", "cost:", "tokens:",
    "input_tokens:", "output_tokens:", "attr.", "attr.customer.tier:", "score.", "score.correctness:",
    "label.", "label.swarm:user_frustrated:", "now-", "now", "24h", "30s", "7d", "ms", "rate_limit",
    "rate_limit_exceeded", "watchdog", "claude-opus-4-6", "a", "ab", "é", "İ", "Σ", "日本語", "\u{0}",
    "\t", "\n", "\r", "0", "1", "-1", "0.5", "9999999999999999999999", "1e309", "NaN", "inf", "\\",
    "'", "%", "**", "*a*", "a*", "\"\"", "()", "NOT", "AND", "OR", "and", "or", "not", "🙂",
];

#[test]
fn fuzz_parse_query_never_panics() {
    let mut rng = Rng::new(1);
    let now = 1_796_000_000_000i64;
    for _ in 0..budget(20_000) {
        let mut q = String::new();
        let pieces = rng.below(24);
        for _ in 0..pieces {
            if rng.chance(8) {
                let c = char::from_u32((rng.next() % 0x11_0000) as u32).unwrap_or('?');
                q.push(c);
            } else {
                q.push_str(*rng.pick(QUERY_PIECES));
            }
        }
        let _ = parse_query(&q, now);
    }
    // Pathological shapes: deep nesting, long NOT chains, huge tokens, many clauses.
    let deep_open = "(".repeat(50_000);
    let deep_balanced = format!("{}a{}", "(".repeat(5_000), ")".repeat(5_000));
    let not_chain = format!("{}a", "NOT ".repeat(5_000));
    let dash_chain = format!("{}a", "-".repeat(5_000));
    let long_word = "x".repeat(200_000);
    let long_phrase = format!("\"{}\"", "word ".repeat(20_000));
    let many_or = vec!["a"; 20_000].join(" OR ");
    let wild = "*".repeat(10_000);
    for q in [deep_open, deep_balanced, not_chain, dash_chain, long_word, long_phrase, many_or, wild] {
        let _ = parse_query(&q, now);
    }
}

// ---------------------------------------------------------------------------------------------
// 2. Wire decoders (OTLP/protobuf, OTLP/JSON, bulk JSON, Content-Encoding)
// ---------------------------------------------------------------------------------------------

fn kv(key: &str, v: ProtoVal) -> KeyValue {
    KeyValue {
        key: key.into(),
        value: Some(AnyValue { value: Some(v) }),
    }
}

fn valid_otlp_protobuf() -> Vec<u8> {
    ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            scope_spans: vec![ScopeSpans {
                spans: vec![
                    ProtoSpan {
                        trace_id: (1..=16).collect(),
                        span_id: (1..=8).collect(),
                        parent_span_id: (11..=18).collect(),
                        name: "llm.generate".into(),
                        start_time_unix_nano: 1_700_000_000_000_000_000,
                        end_time_unix_nano: 1_700_000_000_250_000_000,
                        attributes: vec![
                            kv("gen_ai.conversation.id", ProtoVal::StringValue("thread-1".into())),
                            kv("gen_ai.agent.name", ProtoVal::StringValue("planner".into())),
                            kv("gen_ai.usage.input_tokens", ProtoVal::IntValue(1234)),
                            kv("gen_ai.prompt", ProtoVal::StringValue("why rate_limit_exceeded?".into())),
                            kv("cost", ProtoVal::DoubleValue(0.0125)),
                            kv("flag", ProtoVal::BoolValue(true)),
                        ],
                        ..Default::default()
                    },
                    ProtoSpan {
                        trace_id: (1..=16).collect(),
                        span_id: (21..=28).collect(),
                        name: "tool.search".into(),
                        start_time_unix_nano: 1_700_000_000_100_000_000,
                        end_time_unix_nano: 1_700_000_000_200_000_000,
                        ..Default::default()
                    },
                ],
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
    .encode_to_vec()
}

const VALID_OTLP_JSON: &[u8] = br#"{"resourceSpans":[{"resource":{"attributes":[{"key":"service.name","value":{"stringValue":"agent"}}]},"scopeSpans":[{"spans":[{"traceId":"0102030405060708090a0b0c0d0e0f10","spanId":"0102030405060708","parentSpanId":"1112131415161718","name":"llm","startTimeUnixNano":"1700000000000000000","endTimeUnixNano":"1700000001000000000","status":{"code":2,"message":"boom"},"attributes":[{"key":"gen_ai.prompt","value":{"stringValue":"hi"}},{"key":"tags","value":{"arrayValue":{"values":[{"stringValue":"a"},{"intValue":"2"}]}}},{"key":"meta","value":{"kvlistValue":{"values":[{"key":"k","value":{"boolValue":true}}]}}}],"events":[{"name":"gen_ai.user.message","timeUnixNano":"1700000000500000000","attributes":[{"key":"content","value":{"stringValue":"hello"}}]}]}]}]}]}"#;

const VALID_JSON_BATCH: &[u8] = br#"{"batch_id":"b-1","spans":[{"trace_id":"0000000000000000000000000000000a","span_id":"000000000000000b","parent_span_id":"","thread_id":"thread-1","turn_index":0,"agent":"support-triage","name":"llm.generate","span_type":"llm","status":"ok","model":"claude-opus-4-6","provider":"anthropic","tool_name":null,"start_time_ms":1700000000000,"end_time_ms":1700000000100,"input_tokens":10,"output_tokens":5,"cost_usd":0.001,"prompt":"p","completion":"c","tool_io_text":null,"attributes":{"customer":{"tier":"enterprise"}}}]}"#;

#[test]
fn fuzz_wire_decoders_never_panic() {
    let mut rng = Rng::new(2);
    let proto = valid_otlp_protobuf();
    assert!(decode_otlp_protobuf(&proto).is_ok(), "seed protobuf must decode");
    assert!(decode_otlp_json(VALID_OTLP_JSON).is_ok(), "seed OTLP/JSON must decode");
    assert!(decode_json_batch(VALID_JSON_BATCH).is_ok(), "seed JSON batch must decode");

    for _ in 0..budget(4_000) {
        let _ = decode_otlp_protobuf(&mutate(&mut rng, &proto));
        let _ = decode_otlp_protobuf(&random_bytes(&mut rng, 256));
        let _ = decode_otlp_json(&mutate(&mut rng, VALID_OTLP_JSON));
        let _ = decode_json_batch(&mutate(&mut rng, VALID_JSON_BATCH));
        let junk = random_bytes(&mut rng, 128);
        let _ = decode_otlp_json(&junk);
        let _ = decode_json_batch(&junk);
    }

    // Structurally valid JSON with hostile values in every field position.
    let hostile = [
        "\"\"", "\"zz\"", "\"0\"", "-1", "1e309", "18446744073709551616", "null", "[]", "{}",
        "true", "\"\\u0000\"", "\"ffffffffffffffffffffffffffffffffffff\"", "-9223372036854775808",
    ];
    let batch_text = std::str::from_utf8(VALID_JSON_BATCH).unwrap();
    let otlp_text = std::str::from_utf8(VALID_OTLP_JSON).unwrap();
    for (seed_text, is_batch) in [(batch_text, true), (otlp_text, false)] {
        for _ in 0..budget(1_500) {
            // Replace the value after a random `":` with a hostile literal.
            let positions: Vec<usize> = seed_text.match_indices("\":").map(|(i, _)| i + 2).collect();
            let start = *rng.pick(&positions);
            let rest = &seed_text[start..];
            let end = start
                + rest
                    .find([',', '}', ']'])
                    .unwrap_or(rest.len());
            let doc = format!("{}{}{}", &seed_text[..start], rng.pick(&hostile), &seed_text[end..]);
            if is_batch {
                let _ = decode_json_batch(doc.as_bytes());
            } else {
                let _ = decode_otlp_json(doc.as_bytes());
            }
        }
    }
}

fn gzip(data: &[u8]) -> Vec<u8> {
    let mut enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    enc.write_all(data).unwrap();
    enc.finish().unwrap()
}

#[test]
fn fuzz_content_encoding_never_panics_and_caps_output() {
    let mut rng = Rng::new(3);
    let body = VALID_OTLP_JSON.repeat(20);
    let gz = gzip(&body);
    let zs = zstd::bulk::compress(&body, 3).unwrap();
    let encodings = ["gzip", "x-gzip", "zstd", "identity", "", " GZIP ", "br", "deflate", "zstd, gzip"];
    for _ in 0..budget(3_000) {
        let enc = *rng.pick(&encodings);
        let input = match rng.below(3) {
            0 => mutate(&mut rng, &gz),
            1 => mutate(&mut rng, &zs),
            _ => random_bytes(&mut rng, 512),
        };
        let max = 1 + rng.below(64 * 1024);
        if let Ok(out) = decompress_http_body(&input, Some(enc), max) {
            let trimmed = enc.trim().to_ascii_lowercase();
            if !trimmed.is_empty() && trimmed != "identity" {
                assert!(out.len() <= max, "decoded {} bytes over cap {max} ({enc})", out.len());
            }
        }
    }
    // Decompression bombs (64 MiB of zeros) must be rejected at the cap, not inflated.
    let zeros = vec![0u8; 64 * 1024 * 1024];
    for (enc, bomb) in [("gzip", gzip(&zeros)), ("zstd", zstd::bulk::compress(&zeros, 19).unwrap())] {
        let err = decompress_http_body(&bomb, Some(enc), 1024 * 1024);
        assert!(err.is_err(), "{enc} bomb must exceed the 1 MiB cap");
    }
}

// ---------------------------------------------------------------------------------------------
// 3. Metamorphic: search answers are invariant to run layout (WAL runs vs compacted)
// ---------------------------------------------------------------------------------------------

const WORDS: &[&str] = &[
    "alpha", "beta", "gamma", "delta", "watchdog", "errwatchdogx", "timeout", "retry", "refund",
    "invoice", "checkout", "shard", "cursor", "café", "ÉCOLE", "naïve", "日本", "rate", "limit",
];
const IDENTS: &[&str] = &[
    "rate_limit_exceeded",
    "xrate_limit_exceeded",
    "pre.rate_limit_exceeded",
    "upstream/rate_limit_exceeded",
    "rate_limit_exceeded_v2",
    "rate_limit_burst_cap",
    "claude-opus-4-6",
    "anthropic/claude-opus-4-6",
    "error.code:db_lock_wait_timeout",
    "_rate_limit_exceeded_",
    "svc.checkout/v2:retry_budget",
];
/// Unicode/case edge cases: dotted capital I, final sigma, sharp s, Kelvin sign (lowercases to
/// ASCII `k`), titlecase digraph, combining marks, and separator-only runs.
const EDGE_TEXT: &[&str] = &[
    "İSTANBUL", "ΣΟΦΙΑΣ", "Straße", "\u{212A}elvin", "ǅungla", "cafe\u{0301}", "___", "a-", "-b-", "::x::",
    "RATE_LIMIT_EXCEEDED", "Claude-Opus-4-6",
];
const PHRASES: &[&str] = &["I cannot help with that", "cannot help", "rate limit", "stalled worker"];
const AGENTS: &[&str] = &["support-triage", "code-reviewer", "sql-analyst"];
const STATUSES: &[&str] = &["ok", "error", "timeout"];
const MODELS: &[&str] = &["claude-opus-4-6", "gpt-5.4", "gemini-2.5-pro"];
const TIERS: &[&str] = &["enterprise", "pro", "free"];

fn random_text(rng: &mut Rng, words: usize) -> String {
    let mut parts = Vec::with_capacity(words);
    for _ in 0..words {
        let piece = match rng.below(10) {
            0..=4 => (*rng.pick(WORDS)).to_string(),
            5..=6 => (*rng.pick(IDENTS)).to_string(),
            7 => (*rng.pick(PHRASES)).to_string(),
            8 => format!("code={}", rng.pick(IDENTS)),
            9 if rng.chance(15) => (*rng.pick(EDGE_TEXT)).to_string(),
            9 if rng.chance(10) => {
                // Very long alphanumeric run (> 128 B: windowed tokens) or identifier (> 64 B: not indexed).
                let unit = *rng.pick(&["abcdefghij", "watchdog", "q1w2e3r4"]);
                let reps = 10 + rng.below(25);
                if rng.chance(50) {
                    unit.repeat(reps)
                } else {
                    format!("svc_{}_tail", unit.repeat(reps))
                }
            }
            _ => format!("{}{}", rng.pick(WORDS), rng.below(100)),
        };
        parts.push(piece);
    }
    let sep = *rng.pick(&[" ", ", ", "\n", " | ", "; "]);
    parts.join(sep)
}

fn random_spans(rng: &mut Rng, n: usize) -> Vec<Span> {
    (0..n)
        .map(|i| {
            let start = 1_700_000_000_000 + (rng.below(5_000_000) as i64);
            let tool = rng.chance(50);
            Span {
                trace_id: TraceId(1_000 + (i / 5) as u128),
                span_id: SpanId(90_000 + i as u128),
                parent_span_id: None,
                thread_id: ThreadId(format!("thread-{:03}", i / 15)),
                turn_index: (i % 5) as i32,
                agent: (*rng.pick(AGENTS)).into(),
                name: if tool { "tool.search".into() } else { "llm.chat".into() },
                span_type: if tool { "tool".into() } else { "llm".into() },
                status: (*rng.pick(STATUSES)).into(),
                model: Some((*rng.pick(MODELS)).into()),
                provider: Some("anthropic".into()),
                tool_name: tool.then(|| "search".into()),
                start_time_ms: start,
                end_time_ms: start + rng.below(60_000) as i64,
                arrival_time_ms: start + 70_000,
                input_tokens: rng.below(5_000) as i32,
                output_tokens: rng.below(1_000) as i32,
                cost_usd: rng.below(1_000) as f64 / 10_000.0,
                prompt: (!rng.chance(10)).then(|| {
                    let n = 3 + rng.below(40);
                    random_text(rng, n)
                }),
                completion: (!rng.chance(10)).then(|| {
                    let n = 1 + rng.below(12);
                    random_text(rng, n)
                }),
                tool_io_text: tool.then(|| {
                    let n = 1 + rng.below(8);
                    random_text(rng, n)
                }),
                attributes_json: format!(
                    r#"{{"customer":{{"tier":"{}"}},"env":"{}"}}"#,
                    rng.pick(TIERS),
                    rng.pick(&["prod", "staging"])
                ),
            }
        })
        .collect()
}

fn random_clause(rng: &mut Rng) -> String {
    let scope = *rng.pick(&["", "", "prompt:", "completion:", "tool:"]);
    match rng.below(12) {
        0 => format!("{scope}{}", rng.pick(WORDS)),
        1 => format!("{scope}{}", rng.pick(IDENTS)),
        2 => {
            let w = rng.pick(&["rate_lim", "rate_limit", "claude-op", "watch", "ret", "caf"]);
            format!("{scope}{w}*")
        }
        3 => format!("*{}*", rng.pick(&["watchdog", "limit", "heck", "ancel", "pus-4"])),
        4 => format!("{scope}\"{}\"", rng.pick(PHRASES)),
        5 => format!("agent:{}", rng.pick(AGENTS)),
        6 => format!("status:{}", rng.pick(STATUSES)),
        7 => format!("model:{}", rng.pick(MODELS)),
        8 => format!("attr.customer.tier:{}", rng.pick(TIERS)),
        9 => format!("duration:>{}s", rng.below(60)),
        10 => format!("tokens:>{}", rng.below(5_000)),
        _ => format!("cost:<{}", rng.below(10) as f64 / 100.0),
    }
}

fn random_query(rng: &mut Rng, depth: usize) -> String {
    if depth == 0 || rng.chance(40) {
        return random_clause(rng);
    }
    let a = random_query(rng, depth - 1);
    let b = random_query(rng, depth - 1);
    match rng.below(5) {
        0 => format!("{a} AND {b}"),
        1 => format!("{a} {b}"),
        2 => format!("({a}) OR ({b})"),
        3 => format!("{a} AND NOT ({b})"),
        _ => format!("NOT ({a})"),
    }
}

fn search_req(q: &str, limit: usize, count: SearchCountMode, mode: SearchReturnMode) -> SearchRequest {
    SearchRequest {
        q: q.to_string(),
        limit,
        count,
        group_by: None,
        return_mode: mode,
    }
}

#[tokio::test]
async fn metamorphic_search_is_invariant_to_run_layout() {
    let mut rng = Rng::new(4);
    let spans = random_spans(&mut rng, 360);

    // A: many small WAL runs, never compacted.
    let wal_cfg = Config {
        auto_compact_wal_runs: 0,
        auto_compact_wal_rows: 0,
        ..Config::default()
    };
    let wal = Kura::open_in_memory(wal_cfg).await.unwrap();
    let mut i = 0;
    let mut batch_no = 0;
    while i < spans.len() {
        let n = 1 + rng.below(40);
        let end = (i + n).min(spans.len());
        wal.ingest(SpanBatch {
            batch_id: Some(format!("w{batch_no}")),
            spans: spans[i..end].to_vec(),
        })
        .await
        .unwrap();
        i = end;
        batch_no += 1;
    }
    // B: same spans in a different batch split, then compacted.
    let compacted = Kura::open_in_memory(Config::default()).await.unwrap();
    for (k, chunk) in spans.chunks(97).enumerate() {
        compacted
            .ingest(SpanBatch {
                batch_id: Some(format!("c{k}")),
                spans: chunk.to_vec(),
            })
            .await
            .unwrap();
    }
    compacted.compact_all().await.unwrap();
    assert!(wal.stats().wal_runs > 5, "layout A should keep many WAL runs");
    assert_eq!(compacted.stats().wal_runs, 0);

    let mut checked = 0usize;
    let mut nonzero = 0usize;
    for _ in 0..budget(250) {
        let q = random_query(&mut rng, 3);
        let req = search_req(&q, 500, SearchCountMode::Exact, SearchReturnMode::Spans);
        let (ra, rb) = (wal.search(&req).await, compacted.search(&req).await);
        let (ra, rb) = match (ra, rb) {
            (Ok(a), Ok(b)) => (a, b),
            (Err(_), Err(_)) => continue,
            (a, b) => panic!("query {q:?}: layouts disagree on success: wal={a:?} compacted={b:?}"),
        };
        assert!(ra.count_is_exact && rb.count_is_exact, "query {q:?}: count not exact");
        assert_eq!(ra.total_matches, rb.total_matches, "query {q:?}: exact count differs by layout");
        let ids_a: Vec<&str> = ra.hits.iter().map(|h| h.span_id.as_str()).collect();
        let ids_b: Vec<&str> = rb.hits.iter().map(|h| h.span_id.as_str()).collect();
        assert_eq!(ids_a, ids_b, "query {q:?}: hits differ by layout");
        assert_eq!(
            rb.hits.len() as u64,
            rb.total_matches.min(500),
            "query {q:?}: hit count != min(total, limit)"
        );

        // Limit monotonicity: a smaller limit returns a prefix of the larger result.
        let small = compacted
            .search(&search_req(&q, 7, SearchCountMode::Exact, SearchReturnMode::Spans))
            .await
            .unwrap();
        let ids_small: Vec<&str> = small.hits.iter().map(|h| h.span_id.as_str()).collect();
        assert_eq!(ids_small, ids_b[..ids_b.len().min(7)].to_vec(), "query {q:?}: limit=7 not a prefix");

        // Cheaper count modes must agree with the exact hits they return.
        let none = compacted
            .search(&search_req(&q, 7, SearchCountMode::None, SearchReturnMode::Spans))
            .await
            .unwrap();
        let ids_none: Vec<&str> = none.hits.iter().map(|h| h.span_id.as_str()).collect();
        assert_eq!(ids_none, ids_small, "query {q:?}: count=none returned different top hits");

        // Trace mode: one hit per trace, in the same order as each trace's newest matching span.
        let traces = compacted
            .search(&search_req(&q, 500, SearchCountMode::Exact, SearchReturnMode::Traces))
            .await
            .unwrap();
        let mut seen = std::collections::HashSet::new();
        let expected_traces: Vec<&str> = rb
            .hits
            .iter()
            .filter(|h| seen.insert(h.trace_id.as_str()))
            .map(|h| h.trace_id.as_str())
            .collect();
        let got_traces: Vec<&str> = traces.hits.iter().map(|h| h.trace_id.as_str()).collect();
        assert_eq!(got_traces, expected_traces, "query {q:?}: trace-mode hits disagree with span hits");

        checked += 1;
        if rb.total_matches > 0 {
            nonzero += 1;
        }
    }
    assert!(checked > 150, "too few valid random queries ({checked})");
    assert!(nonzero > checked / 4, "random queries rarely match ({nonzero}/{checked}); generator too sparse");
}

// ---------------------------------------------------------------------------------------------
// 4. Differential: Kura search vs an independent in-test reference evaluator
// ---------------------------------------------------------------------------------------------
//
// The reference re-implements the *documented* matching rules from scratch (no Kura code):
// - text is lowercased DuckDB-style (ASCII lower, `İ`->`i`, `Σ`->`σ`, else first char of the
//   Unicode lowercase mapping);
// - tokens are maximal ASCII `[a-z0-9]` runs plus compound identifiers: maximal
//   `[a-z0-9_.\-/:]` runs with edge separators trimmed (3..=64 bytes, containing a separator and a
//   letter), and their `/`/`:`-split parts;
// - bare terms match tokens exactly, `p*` matches token prefixes, `*x*` (alphanumeric `x`) matches
//   token infixes, and everything else (quoted phrases, non-indexable terms) is a case-insensitive
//   substring of the field.

use std::collections::HashSet;

#[derive(Clone, Debug)]
enum RefMatch {
    Exact(String),
    Prefix(String),
    Infix(String),
    Phrase(String),
}

#[derive(Clone, Copy, Debug)]
enum RefScope {
    All,
    Prompt,
    Completion,
    Tool,
}

#[derive(Clone, Debug)]
enum RefNode {
    Text(RefScope, RefMatch),
    Agent(String),
    Status(String),
    Model(String),
    Tier(String),
    DurationGtMs(i64),
    TokensGt(i64),
    CostLt(f64),
    And(Box<RefNode>, Box<RefNode>),
    Or(Box<RefNode>, Box<RefNode>),
    Not(Box<RefNode>),
}

fn ref_lower(s: &str) -> String {
    s.chars()
        .map(|c| {
            if c.is_ascii() {
                c.to_ascii_lowercase()
            } else if c == '\u{0130}' {
                'i'
            } else if c == '\u{03A3}' {
                '\u{03C3}'
            } else {
                c.to_lowercase().next().unwrap_or(c)
            }
        })
        .collect()
}

fn is_sep(b: u8) -> bool {
    matches!(b, b'_' | b'-' | b'.' | b'/' | b':')
}

fn ref_tokens(lower: &str) -> HashSet<String> {
    let mut out = HashSet::new();
    let b = lower.as_bytes();
    // Alphanumeric runs (with 128-byte windows, step 65, for very long runs).
    let mut i = 0;
    while i < b.len() {
        if !b[i].is_ascii_alphanumeric() {
            i += 1;
            continue;
        }
        let s = i;
        while i < b.len() && b[i].is_ascii_alphanumeric() {
            i += 1;
        }
        let run = &lower[s..i];
        if run.len() <= 128 {
            out.insert(run.to_string());
        } else {
            let mut p = 0;
            loop {
                let e = (p + 128).min(run.len());
                out.insert(run[p..e].to_string());
                if e == run.len() {
                    break;
                }
                p += 65;
            }
        }
    }
    // Compound identifiers and their `/`/`:` parts.
    let ok_ident = |t: &str| {
        t.len() >= 3 && t.bytes().any(is_sep) && t.bytes().any(|c| c.is_ascii_alphabetic())
    };
    let mut j = 0;
    while j < b.len() {
        if !(b[j].is_ascii_alphanumeric() || is_sep(b[j])) {
            j += 1;
            continue;
        }
        let s = j;
        while j < b.len() && (b[j].is_ascii_alphanumeric() || is_sep(b[j])) {
            j += 1;
        }
        let whole = lower[s..j].trim_matches(|c: char| c.is_ascii() && is_sep(c as u8));
        if whole.len() <= 64 && ok_ident(whole) {
            out.insert(whole.to_string());
            if whole.contains('/') || whole.contains(':') {
                for part in whole.split(['/', ':']) {
                    let p = part.trim_matches(|c: char| c.is_ascii() && is_sep(c as u8));
                    if p.len() < whole.len() && ok_ident(p) {
                        out.insert(p.to_string());
                    }
                }
            }
        }
    }
    out
}

/// Classify a raw term per the documented query syntax (`search.rs` module docs).
fn ref_matcher(raw: &str, quoted: bool) -> RefMatch {
    let l = ref_lower(raw);
    if quoted {
        return RefMatch::Phrase(l);
    }
    if l.len() >= 3 && l.starts_with('*') && l.ends_with('*') {
        let inner = &l[1..l.len() - 1];
        if !inner.contains('*') && !inner.is_empty() {
            return if inner.len() <= 64 && inner.bytes().all(|c| c.is_ascii_alphanumeric()) {
                RefMatch::Infix(inner.into())
            } else {
                RefMatch::Phrase(inner.into())
            };
        }
    }
    if let Some(p) = l.strip_suffix('*') {
        if !p.is_empty() && !p.contains('*') && p.len() <= 64 {
            return if p.bytes().all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-' | b'.')) {
                RefMatch::Prefix(p.into())
            } else {
                RefMatch::Phrase(p.into())
            };
        }
    }
    let bytes = l.as_bytes();
    let all_alnum = !bytes.is_empty() && bytes.iter().all(|c| c.is_ascii_alphanumeric());
    let ident = bytes.len() >= 3
        && bytes.iter().all(|&c| c.is_ascii_alphanumeric() || is_sep(c))
        && bytes.iter().any(|c| c.is_ascii_alphabetic())
        && !is_sep(bytes[0])
        && !is_sep(bytes[bytes.len() - 1]);
    if l.len() <= 64 && (all_alnum || ident) {
        RefMatch::Exact(l)
    } else {
        RefMatch::Phrase(l)
    }
}

fn ref_field_match(text: Option<&str>, m: &RefMatch) -> bool {
    let Some(t) = text else { return false };
    let lower = ref_lower(t);
    match m {
        RefMatch::Phrase(s) => lower.contains(s.as_str()),
        RefMatch::Exact(x) => ref_tokens(&lower).contains(x),
        RefMatch::Prefix(p) => ref_tokens(&lower).iter().any(|tok| tok.starts_with(p.as_str())),
        RefMatch::Infix(x) => ref_tokens(&lower).iter().any(|tok| tok.contains(x.as_str())),
    }
}

fn ref_eval(n: &RefNode, s: &Span) -> bool {
    match n {
        RefNode::Text(scope, m) => match scope {
            RefScope::Prompt => ref_field_match(s.prompt.as_deref(), m),
            RefScope::Completion => ref_field_match(s.completion.as_deref(), m),
            RefScope::Tool => ref_field_match(s.tool_io_text.as_deref(), m),
            RefScope::All => {
                ref_field_match(s.prompt.as_deref(), m)
                    || ref_field_match(s.completion.as_deref(), m)
                    || ref_field_match(s.tool_io_text.as_deref(), m)
            }
        },
        RefNode::Agent(v) => s.agent.eq_ignore_ascii_case(v),
        RefNode::Status(v) => s.status.eq_ignore_ascii_case(v),
        RefNode::Model(v) => s.model.as_deref().is_some_and(|m| m.eq_ignore_ascii_case(v)),
        RefNode::Tier(v) => {
            let j: serde_json::Value = serde_json::from_str(&s.attributes_json).unwrap();
            j["customer"]["tier"].as_str().is_some_and(|t| ref_lower(t) == ref_lower(v))
        }
        RefNode::DurationGtMs(ms) => s.end_time_ms - s.start_time_ms > *ms,
        RefNode::TokensGt(n) => i64::from(s.input_tokens) + i64::from(s.output_tokens) > *n,
        RefNode::CostLt(c) => s.cost_usd < *c,
        RefNode::And(a, b) => ref_eval(a, s) && ref_eval(b, s),
        RefNode::Or(a, b) => ref_eval(a, s) || ref_eval(b, s),
        RefNode::Not(a) => !ref_eval(a, s),
    }
}

const QUERY_TERMS: &[&str] = &[
    "alpha", "watchdog", "errwatchdogx", "timeout", "rate", "limit", "caf", "café", "école", "ÉCOLE",
    "naïve", "日本", "rate_limit_exceeded", "xrate_limit_exceeded", "pre.rate_limit_exceeded",
    "upstream/rate_limit_exceeded", "rate_limit_exceeded_v2", "rate_limit_burst_cap",
    "claude-opus-4-6", "anthropic/claude-opus-4-6", "_rate_limit_exceeded_", "db_lock_wait_timeout",
    "code", "retry42", "a", "ab", "istanbul", "İstanbul", "σοφιασ", "straße", "kelvin", "elvin",
    "ǆungla", "watchdogwatchdog", "abcdefghijabcdefghij", "RATE_LIMIT_EXCEEDED", "Claude-Opus-4-6",
];
const QUERY_PREFIXES: &[&str] = &["rate_lim", "rate_limit", "claude-op", "watch", "ret", "caf", "pre.ra", "x", "upstream"];
const QUERY_INFIXES: &[&str] = &["watchdog", "limit", "heck", "ancel", "pus-4", "afé", "imit_ex"];

fn ref_random_clause(rng: &mut Rng) -> (String, RefNode) {
    let scopes = [
        ("", RefScope::All),
        ("", RefScope::All),
        ("prompt:", RefScope::Prompt),
        ("completion:", RefScope::Completion),
        ("tool:", RefScope::Tool),
    ];
    let (sp, sc) = *rng.pick(&scopes);
    match rng.below(11) {
        0..=2 => {
            let t = *rng.pick(QUERY_TERMS);
            (format!("{sp}{t}"), RefNode::Text(sc, ref_matcher(t, false)))
        }
        3 => {
            let p = *rng.pick(QUERY_PREFIXES);
            let raw = format!("{p}*");
            (format!("{sp}{raw}"), RefNode::Text(sc, ref_matcher(&raw, false)))
        }
        4 => {
            let x = *rng.pick(QUERY_INFIXES);
            let raw = format!("*{x}*");
            (format!("{sp}{raw}"), RefNode::Text(sc, ref_matcher(&raw, false)))
        }
        5 => {
            let p = *rng.pick(PHRASES);
            (format!("{sp}\"{p}\""), RefNode::Text(sc, ref_matcher(p, true)))
        }
        6 => {
            let a = *rng.pick(AGENTS);
            (format!("agent:{a}"), RefNode::Agent(a.into()))
        }
        7 => {
            let s = *rng.pick(STATUSES);
            (format!("status:{s}"), RefNode::Status(s.into()))
        }
        8 => {
            let m = *rng.pick(MODELS);
            let t = *rng.pick(TIERS);
            if rng.chance(50) {
                (format!("model:{m}"), RefNode::Model(m.into()))
            } else {
                (format!("attr.customer.tier:{t}"), RefNode::Tier(t.into()))
            }
        }
        9 => {
            let secs = rng.below(60) as i64;
            (format!("duration:>{secs}s"), RefNode::DurationGtMs(secs * 1_000))
        }
        _ => {
            if rng.chance(50) {
                let n = rng.below(6_000) as i64;
                (format!("tokens:>{n}"), RefNode::TokensGt(n))
            } else {
                let c = rng.below(10) as f64 / 100.0;
                (format!("cost:<{c}"), RefNode::CostLt(c))
            }
        }
    }
}

fn ref_random_query(rng: &mut Rng, depth: usize) -> (String, RefNode) {
    if depth == 0 || rng.chance(40) {
        return ref_random_clause(rng);
    }
    let (qa, na) = ref_random_query(rng, depth - 1);
    let (qb, nb) = ref_random_query(rng, depth - 1);
    match rng.below(4) {
        0 => (format!("({qa}) AND ({qb})"), RefNode::And(Box::new(na), Box::new(nb))),
        1 => (format!("({qa}) OR ({qb})"), RefNode::Or(Box::new(na), Box::new(nb))),
        2 => (
            format!("({qa}) AND NOT ({qb})"),
            RefNode::And(Box::new(na), Box::new(RefNode::Not(Box::new(nb)))),
        ),
        _ => (format!("NOT ({qa})"), RefNode::Not(Box::new(na))),
    }
}

#[tokio::test]
async fn differential_search_matches_independent_reference() {
    let mut rng = Rng::new(5);
    let spans = random_spans(&mut rng, 300);
    let engine = Kura::open_in_memory(Config::default()).await.unwrap();
    for (k, chunk) in spans.chunks(64).enumerate() {
        engine
            .ingest(SpanBatch {
                batch_id: Some(format!("d{k}")),
                spans: chunk.to_vec(),
            })
            .await
            .unwrap();
    }
    // Half the campaign against WAL runs, half after compaction.
    let total = budget(300);
    let mut nonzero = 0usize;
    for round in 0..total {
        if round == total / 2 {
            engine.compact_all().await.unwrap();
        }
        let (q, node) = ref_random_query(&mut rng, 2);
        let mut expected: Vec<&Span> = spans.iter().filter(|s| ref_eval(&node, s)).collect();
        expected.sort_by(|a, b| {
            b.start_time_ms
                .cmp(&a.start_time_ms)
                .then_with(|| a.span_id.to_ulid_string().cmp(&b.span_id.to_ulid_string()))
        });
        let resp = engine
            .search(&search_req(&q, 500, SearchCountMode::Exact, SearchReturnMode::Spans))
            .await
            .unwrap_or_else(|e| panic!("query {q:?} rejected: {e}"));
        assert_eq!(
            resp.total_matches,
            expected.len() as u64,
            "query {q:?} (round {round}): Kura count {} != reference {}\nreference AST: {node:?}",
            resp.total_matches,
            expected.len()
        );
        let got: Vec<String> = resp.hits.iter().map(|h| h.span_id.clone()).collect();
        let want: Vec<String> = expected.iter().take(500).map(|s| s.span_id.to_ulid_string()).collect();
        assert_eq!(got, want, "query {q:?}: hit ids/order differ from reference");
        if !expected.is_empty() {
            nonzero += 1;
        }
    }
    assert!(nonzero > total / 4, "reference queries rarely match ({nonzero}/{total})");
}

// ---------------------------------------------------------------------------------------------
// 5. Stateful model check: random ingest / compact / GDPR-delete sequences
// ---------------------------------------------------------------------------------------------

#[tokio::test]
async fn stateful_ingest_compact_delete_matches_model() {
    use crate::model::DeleteRequest;

    let mut rng = Rng::new(6);
    let engine = Kura::open_in_memory(Config {
        auto_compact_wal_runs: 0,
        auto_compact_wal_rows: 0,
        ..Config::default()
    })
    .await
    .unwrap();
    let mut model: Vec<Span> = Vec::new();
    let mut next_span: u128 = 0;
    let mut deleted_threads: Vec<String> = Vec::new();
    let mut deleted_traces: Vec<TraceId> = Vec::new();

    for step in 0..budget(40) {
        match rng.below(6) {
            0..=2 => {
                // Ingest fresh spans with globally unique span ids (trace/thread ids may recur).
                let n = 1 + rng.below(30);
                let mut fresh = random_spans(&mut rng, n);
                for s in &mut fresh {
                    s.span_id = SpanId(500_000 + next_span);
                    s.trace_id = TraceId(2_000 + (next_span / 4) % 60);
                    s.thread_id = ThreadId(format!("t-{:02}", (next_span / 9) % 25));
                    next_span += 1;
                }
                engine
                    .ingest(SpanBatch {
                        batch_id: Some(format!("s{step}")),
                        spans: fresh.clone(),
                    })
                    .await
                    .unwrap();
                model.extend(fresh);
            }
            3 => {
                engine.compact_all().await.unwrap();
            }
            4 if !model.is_empty() => {
                let victim = model[rng.below(model.len())].clone();
                let req = if rng.chance(50) {
                    deleted_threads.push(victim.thread_id.0.clone());
                    DeleteRequest {
                        thread_id: Some(victim.thread_id.0.clone()),
                        ..Default::default()
                    }
                } else {
                    deleted_traces.push(victim.trace_id);
                    DeleteRequest {
                        trace_id: Some(victim.trace_id.to_ulid_string()),
                        ..Default::default()
                    }
                };
                let before = model.len();
                model.retain(|s| match (&req.thread_id, &req.trace_id) {
                    (Some(th), _) => s.thread_id.0 != *th,
                    (_, Some(_)) => s.trace_id != victim.trace_id,
                    _ => true,
                });
                let report = engine.delete_data(&req).await.unwrap();
                assert_eq!(report.spans_deleted, before - model.len(), "step {step}: delete count {req:?}");
            }
            _ if !model.is_empty() => {
                let tier = *rng.pick(TIERS);
                let req = DeleteRequest {
                    attr_path: Some("customer.tier".into()),
                    attr_value: Some(tier.into()),
                    ..Default::default()
                };
                let before = model.len();
                model.retain(|s| !s.attributes_json.contains(&format!("\"tier\":\"{tier}\"")));
                let report = engine.delete_data(&req).await.unwrap();
                assert_eq!(report.spans_deleted, before - model.len(), "step {step}: attr delete {tier}");
            }
            _ => {}
        }

        // Invariants after every step.
        let all = engine
            .search(&search_req("", 500, SearchCountMode::Exact, SearchReturnMode::Spans))
            .await
            .unwrap();
        assert_eq!(all.total_matches, model.len() as u64, "step {step}: live span count");
        let live_ids: HashSet<String> = model.iter().map(|s| s.span_id.to_ulid_string()).collect();
        for h in &all.hits {
            assert!(live_ids.contains(&h.span_id), "step {step}: deleted span {} still searchable", h.span_id);
        }
        for th in &deleted_threads {
            let rows = engine.query_thread(&ThreadId(th.clone())).await.unwrap();
            let expected = model.iter().filter(|s| s.thread_id.0 == *th).count();
            assert_eq!(rows.len(), expected, "step {step}: thread {th} rows after delete");
        }
        for tid in &deleted_traces {
            let rows = engine.query_trace(*tid).await.unwrap();
            let expected = model.iter().filter(|s| s.trace_id == *tid).count();
            assert_eq!(rows.len(), expected, "step {step}: trace {tid:?} rows after delete");
        }
        // One random reference query per step against the surviving model.
        let (q, node) = ref_random_query(&mut rng, 2);
        let want = model.iter().filter(|s| ref_eval(&node, s)).count() as u64;
        let got = engine
            .search(&search_req(&q, 0, SearchCountMode::Exact, SearchReturnMode::Spans))
            .await
            .unwrap();
        assert_eq!(got.total_matches, want, "step {step}: query {q:?} after mutations");
    }
}
