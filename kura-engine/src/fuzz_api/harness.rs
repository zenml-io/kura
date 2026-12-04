//! One function per `cargo-fuzz` target. Each takes libFuzzer's raw bytes, decodes them into a
//! call on an untrusted-input boundary, and asserts the invariants that must hold for *any*
//! input. The fuzz binaries are one-line wrappers, and `replay_tests` runs the checked-in seeds
//! and minimised regression inputs through the same functions under plain `cargo test`.

use std::sync::OnceLock;

use serde_json::Value;
use tokio::runtime::Runtime;

use super::{
    apply_edits, check_admin_bearer, decode_section, parse_byte_range, parse_query,
    query_corrupted_run, query_stored_run, seed_spans, valid_object_and_manifest, valid_run,
    ObjectRegion, Section,
};
use crate::bloom::{decode_bloom_frame, CompactBloom};
use crate::annotation_order::{decode_annotations_zstd, encode_annotations_zstd, encode_stamped_annotations_zstd};
use crate::catalog::{decode_manifest, encode_manifest};
use crate::model::{Annotation, KuraError};
use crate::engine::{Config, Kura};
use crate::mcp::handle_rpc_value_with_auth;
use crate::model::{
    AggregateRequest, AnnotationInput, ExportRequest, SearchRequest, SpanBatch,
    ThreadPatternQuery, TraceDiffRequest, TracePatternQuery,
};
use crate::wire::{decode_json_batch, decode_otlp_json, decode_otlp_protobuf, decompress_http_body};

/// Fixed "now" so relative timestamps (`now-24h`) parse identically on every run.
const NOW_MS: i64 = 1_796_000_000_000;

/// `(target name, harness)` for every fuzz target, in the order they are documented.
pub const TARGETS: &[(&str, fn(&[u8]))] = &[
    ("search_query", search_query),
    ("otlp_protobuf", otlp_protobuf),
    ("json_ingest", json_ingest),
    ("content_encoding", content_encoding),
    ("mcp_rpc", mcp_rpc),
    ("query_requests", query_requests),
    ("krun_sidecars", krun_sidecars),
    ("krun_object", krun_object),
    ("http_headers", http_headers),
    ("storage_metadata", storage_metadata),
];

/// Name of the runtime's blocking-pool threads (`spawn_blocking`); see [`contain_engine_panics`].
const BLOCKING_THREAD: &str = "kura-fuzz-blocking";

fn runtime() -> &'static Runtime {
    static RT: OnceLock<Runtime> = OnceLock::new();
    RT.get_or_init(|| {
        contain_engine_panics();
        // Current-thread runtime: every async task (i.e. every query) runs on the fuzz thread,
        // and only `spawn_blocking` closures run on threads named `BLOCKING_THREAD`.
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .thread_name(BLOCKING_THREAD)
            .build()
            .expect("tokio runtime")
    })
}

/// libFuzzer's panic hook aborts on *any* panic. The engine deliberately contains two kinds:
/// third-party decoders run under `catch_decoder_panic`, and `spawn_blocking` decode tasks whose
/// `JoinError` it maps to `KuraError`. Those end as an `Err` for the caller in production, so
/// they must not stop a campaign; a panic that unwinds a query task still reaches the old hook.
fn contain_engine_panics() {
    let previous = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let on_blocking_pool = std::thread::current().name() == Some(BLOCKING_THREAD);
        if !(on_blocking_pool || crate::sidecar_guard::in_guarded_decode()) {
            previous(info);
        }
    }));
}

fn engine_config() -> Config {
    Config {
        auto_compact_wal_runs: 0,
        auto_compact_wal_rows: 0,
        cache_max_bytes: 16 * 1024 * 1024,
        query_timeout_secs: 10,
        ..Config::default()
    }
}

async fn seeded_engine() -> Kura {
    let engine = Kura::open_in_memory(engine_config()).await.expect("in-memory engine");
    let mut spans = seed_spans(48);
    let tail = spans.split_off(32);
    for (i, part) in [spans, tail].into_iter().enumerate() {
        let batch = SpanBatch { batch_id: Some(format!("seed-{i}")), spans: part };
        engine.ingest(batch).await.expect("seed ingest");
        if i == 0 {
            engine.compact_all().await.expect("seed compaction");
        }
    }
    let annotations: Vec<AnnotationInput> = serde_json::from_str(
        r#"[{"trace_id":"000000000000000000000000000003e9","key":"correctness","score":0.4},
            {"thread_id":"thread-01","key":"swarm","label":"user_frustrated"}]"#,
    )
    .expect("seed annotations");
    engine.add_annotations(annotations).await.expect("seed annotations commit");
    engine
}

/// Target 1: the `/v1/search` query language parser never panics.
pub fn search_query(data: &[u8]) {
    let q = String::from_utf8_lossy(data);
    let _ = parse_query(&q, NOW_MS);
}

/// Target 2: OTLP/protobuf `ExportTraceServiceRequest` decode never panics.
pub fn otlp_protobuf(data: &[u8]) {
    let _ = decode_otlp_protobuf(data);
}

/// Target 3: OTLP/JSON and bulk JSON ingest decoders never panic.
pub fn json_ingest(data: &[u8]) {
    let _ = decode_otlp_json(data);
    let _ = decode_json_batch(data);
}

/// Target 4: `Content-Encoding` decode never panics and never returns more than the cap.
/// Layout: `[encoding, cap_lo, cap_hi, body...]`.
pub fn content_encoding(data: &[u8]) {
    const ENCODINGS: [&str; 9] =
        ["gzip", "zstd", "x-gzip", "identity", "", " GZIP ", "br", "deflate", "zstd, gzip"];
    let [enc, lo, hi, body @ ..] = data else { return };
    let enc = ENCODINGS[*enc as usize % ENCODINGS.len()];
    let max = 1 + u16::from_le_bytes([*lo, *hi]) as usize;
    if let Ok(out) = decompress_http_body(body, Some(enc), max) {
        let name = enc.trim().to_ascii_lowercase();
        if !name.is_empty() && name != "identity" {
            assert!(out.len() <= max, "decoded {} bytes over cap {max} ({enc})", out.len());
        }
    }
}

/// Target 5: MCP JSON-RPC handling. Requests with an `id` and a string `method` always get a
/// JSON-RPC 2.0 response; notifications never do; nothing panics. `kura_annotate` (the only
/// mutating tool) runs against a throwaway engine so the shared one stays deterministic.
pub fn mcp_rpc(data: &[u8]) {
    let _ = mcp_rpc_response(data);
}

pub fn mcp_rpc_response(data: &[u8]) -> Option<Value> {
    let req = serde_json::from_slice::<Value>(data).ok()?;
    let has_method = req.get("method").is_some_and(Value::is_string);
    let has_id = req.get("id").is_some();
    let writes = req.pointer("/params/name").and_then(Value::as_str) == Some("kura_annotate");
    let resp = runtime().block_on(async {
        if writes {
            let engine = Kura::open_in_memory(engine_config()).await.expect("in-memory engine");
            let resp = handle_rpc_value_with_auth(&engine, req, true).await;
            engine.shutdown().await;
            resp
        } else {
            handle_rpc_value_with_auth(shared_engine_async().await, req, false).await
        }
    });
    match &resp {
        Some(v) => {
            assert_eq!(v["jsonrpc"], "2.0", "response is not JSON-RPC 2.0: {v}");
            assert!(v.get("result").is_some() ^ v.get("error").is_some(), "result xor error: {v}");
        }
        None => assert!(has_method && !has_id, "request with id/without method got no response"),
    }
    resp
}

/// One compacted run + one WAL run + two annotations, built once; harnesses only read from it.
async fn shared_engine_async() -> &'static Kura {
    static ENGINE: tokio::sync::OnceCell<&'static Kura> = tokio::sync::OnceCell::const_new();
    ENGINE
        .get_or_init(|| async { &*Box::leak(Box::new(seeded_engine().await)) })
        .await
}

/// What happened to one `query_requests` input.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub enum RequestOutcome {
    /// The body is not valid JSON for the endpoint's request type.
    Unparsed,
    /// Parsed, then rejected by validation or execution with a clean error.
    Rejected,
    Executed,
}

/// Target 6: JSON request bodies for the query endpoints. `[kind, json...]` is parsed with the
/// endpoint's own serde type and executed against the seeded engine: validation must reject bad
/// requests with `Err`, and accepted ones must execute without panicking.
pub fn query_requests(data: &[u8]) {
    let _ = query_request_outcome(data);
}

pub fn query_request_outcome(data: &[u8]) -> RequestOutcome {
    let [kind, body @ ..] = data else { return RequestOutcome::Unparsed };
    macro_rules! run {
        ($engine:ident, $ty:ty, $method:ident) => {
            match serde_json::from_slice::<$ty>(body) {
                Err(_) => RequestOutcome::Unparsed,
                Ok(req) => match $engine.$method(&req).await {
                    Ok(_) => RequestOutcome::Executed,
                    Err(_) => RequestOutcome::Rejected,
                },
            }
        };
    }
    runtime().block_on(async {
        let engine = shared_engine_async().await;
        match kind % 6 {
            0 => run!(engine, AggregateRequest, aggregate),
            1 => run!(engine, TracePatternQuery, query_traces),
            2 => run!(engine, ThreadPatternQuery, query_threads),
            3 => run!(engine, SearchRequest, search),
            4 => run!(engine, TraceDiffRequest, diff_traces),
            _ => run!(engine, ExportRequest, export_dataset),
        }
    })
}

/// How the remaining input bytes become the on-disk bytes of a sidecar.
fn corrupt(valid: &[u8], is_zstd: bool, layer: u8, rest: &[u8]) -> Vec<u8> {
    match (layer % 4, is_zstd) {
        // Raw replacement: libFuzzer owns every byte.
        (0, _) => rest.to_vec(),
        // `rest` is a decompressed payload; wrap it in a valid zstd frame.
        (1, true) => zstd::bulk::compress(rest, 1).unwrap_or_default(),
        // Edit the valid payload *under* the compression, then re-compress.
        (2, true) => {
            let plain = zstd::stream::decode_all(valid).expect("valid section decompresses");
            zstd::bulk::compress(&apply_edits(&plain, rest), 1).unwrap_or_default()
        }
        // Edit the valid on-disk bytes directly.
        _ => apply_edits(valid, rest),
    }
}

/// Target 7a: `.krun` sidecar decoders (routes, filter, FTS v3 dict, legacy FTS, cols, Parquet
/// footer) on corrupted bytes. Layout: `[section, layer, payload-or-edit-script...]`.
pub fn krun_sidecars(data: &[u8]) {
    let [section, layer, rest @ ..] = data else { return };
    let section = Section::ALL[*section as usize % Section::ALL.len()];
    let _ = runtime(); // installs the panic containment hook
    let bytes = corrupt(valid_run().section(section), section.is_zstd(), *layer, rest);
    let _ = decode_section(section, &bytes);
}

/// Target 7b: a whole run object with one corrupted region, served through a read-only engine
/// and hit with the real query paths. Layout: `[region, layer, payload-or-edit-script...]`.
pub fn krun_object(data: &[u8]) {
    let [region, layer, rest @ ..] = data else { return };
    let region = ObjectRegion::ALL[*region as usize % ObjectRegion::ALL.len()];
    let is_zstd = !matches!(region, ObjectRegion::Data | ObjectRegion::FtsPostings);
    let bytes = corrupt(valid_run().region(region), is_zstd, *layer, rest);
    let _ = runtime().block_on(query_corrupted_run(region, &bytes));
}

/// Target 8: `Authorization: Bearer` admin-token check and `Range: bytes=` parsing.
/// Layout: `[selector, header-value...]`.
pub fn http_headers(data: &[u8]) {
    const TOKEN: &str = "s3cr3t-admin-token";
    let [sel, value @ ..] = data else { return };
    if sel & 1 == 0 {
        let accepted = check_admin_bearer(Some(value), TOKEN).is_ok();
        let exact = value.strip_prefix(b"Bearer ") == Some(TOKEN.as_bytes());
        assert_eq!(accepted, exact, "bearer check disagrees with exact match for {value:?}");
    } else {
        let total = u64::from(*sel >> 1) * 1_000;
        let header = String::from_utf8_lossy(value);
        if let Ok((start, end)) = parse_byte_range(&header, total) {
            assert!(start <= end && end < total, "range {start}-{end} outside 0..{total}");
        }
    }
}

/// A fixed annotation batch: trace-only (written as `.kannot` v1) or with a thread target (v2).
fn seed_annotations(v2: bool) -> Vec<Annotation> {
    let json = serde_json::json!([
        {"id": "01SEED0", "trace_id": "000000000000000000000000Z9", "key": "correctness", "score": 0.4,
         "source": "evaluator", "created_at_ms": 1_700_000_000_000_i64},
        {"id": "01SEED1", "trace_id": "000000000000000000000000ZA", "span_id": "0000000000000000000000ZB",
         "key": "swarm", "label": "user_frustrated", "comment": "c", "source": "api", "created_at_ms": 7},
    ]);
    let mut anns: Vec<Annotation> = serde_json::from_value(json).expect("seed annotations");
    if v2 {
        anns[1].trace_id = None;
        anns[1].thread_id = Some("thread-01".into());
    }
    anns
}

/// Target 9: storage metadata outside `.krun` objects: `.kannot` annotation batches (v1 and v2),
/// the `CURRENT` manifest, and per-run Bloom filters (legacy inline JSON, and the Bloom frame at
/// the end of a run's `routes` extent), decoded directly and (for the manifest) served to a
/// read-only engine. Layout: `[selector, layer, payload-or-edit-script...]`.
/// Whatever decodes must re-encode to the same value; a decoded Bloom filter must answer lookups.
pub fn storage_metadata(data: &[u8]) {
    let [sel, layer, rest @ ..] = data else { return };
    let _ = runtime();
    let (object, manifest) = valid_object_and_manifest();
    match sel % 5 {
        kind @ (0 | 1) => {
            let valid = encode_annotations_zstd(&seed_annotations(kind == 1), 1).expect("encode");
            if let Ok((anns, _)) = decode_annotations_zstd(&corrupt(&valid, true, *layer, rest)) {
                // v3 stores each record's commit position, so a stamped re-encode keeps all of it.
                let again = encode_stamped_annotations_zstd(&anns, 1).expect("re-encode");
                let back = decode_annotations_zstd(&again).expect("re-encoded batch decodes").0;
                assert_eq!(serde_json::to_value(&back).ok(), serde_json::to_value(&anns).ok());
                let pos = |v: &[Annotation]| v.iter().map(|a| (a.commit_gen, a.batch_index)).collect::<Vec<_>>();
                assert_eq!(pos(&back), pos(&anns));
            }
        }
        2 => {
            if let Ok(m) = decode_manifest(&corrupt(&manifest, false, *layer, rest)) {
                let back = decode_manifest(&encode_manifest(&m).expect("re-encode")).expect("decodes");
                assert_eq!(serde_json::to_value(&back).ok(), serde_json::to_value(&m).ok());
            }
        }
        3 if layer & 4 == 0 => {
            // A legacy (pre-#17) inline filter as `CURRENT` stores it: base64 JSON.
            let mut legacy = CompactBloom::with_capacity(64, 10, 4_096);
            legacy.insert_bytes(b"thread-01");
            let bloom = serde_json::to_vec(&legacy).expect("bloom json");
            let parsed = serde_json::from_slice::<CompactBloom>(&corrupt(&bloom, false, *layer, rest))
                .map_err(|e| KuraError::CorruptData(e.to_string()));
            if let Ok(mut bloom) = parsed {
                let _ = bloom.might_contain_bytes(rest);
                bloom.insert_bytes(rest);
                assert!(bloom.might_contain_bytes(rest), "Bloom filter lost an inserted item");
            }
        }
        3 => {
            // The Bloom frame that ends the run's `routes` extent (issue #17).
            let run = valid_run();
            let frame_len = run.run_ref_json["routes_bloom_len"].as_u64().expect("seed run has a Bloom frame");
            let frame = &run.routes[run.routes.len() - frame_len as usize..];
            let run_id = run.run_ref_json["id"].as_str().expect("seed run id");
            let bytes = corrupt(frame, false, *layer, rest);
            if let Ok((blooms, _)) = decode_bloom_frame(run_id, &bytes) {
                let _ = blooms.trace.might_contain_bytes(rest);
                // Edits of the written frame: the checksum covers every byte (and the run id), so
                // an accepted frame is the one written. A raw input (`layer % 4 == 0`) may be any
                // well-formed frame for this run id, so nothing more is asserted about it.
                if layer % 4 != 0 {
                    assert_eq!(bytes, frame, "a changed Bloom frame was accepted");
                    assert!(blooms.thread.might_contain_bytes(b"thread-01"), "Bloom frame lost a thread");
                }
            }
        }
        _ => {
            let bytes = corrupt(&manifest, false, *layer, rest);
            let _ = runtime().block_on(query_stored_run(object, bytes));
        }
    }
}
