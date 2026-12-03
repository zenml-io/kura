//! Replays the checked-in fuzz seeds (`fuzz/seeds/<target>/`) and minimised crash inputs
//! (`fuzz/regressions/<target>/`) through the exact harness functions the `cargo-fuzz` targets
//! call, on the stable toolchain. A fuzz finding becomes a permanent test by dropping its
//! minimised input into `fuzz/regressions/<target>/`.

use std::path::{Path, PathBuf};

use super::harness::{mcp_rpc_response, query_request_outcome, RequestOutcome, TARGETS};
use super::{decode_section, query_corrupted_run, valid_run, ObjectRegion, Section};

fn inputs(kind: &str, target: &str) -> Vec<PathBuf> {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("fuzz").join(kind).join(target);
    let mut files: Vec<PathBuf> = std::fs::read_dir(&dir)
        .map(|rd| rd.filter_map(|e| e.ok().map(|e| e.path())).filter(|p| p.is_file()).collect())
        .unwrap_or_default();
    files.sort();
    files
}

#[test]
fn every_target_has_checked_in_seeds() {
    for (target, _) in TARGETS {
        assert!(!inputs("seeds", target).is_empty(), "no seeds in fuzz/seeds/{target}/");
    }
}

#[test]
fn seeds_and_regression_inputs_replay_cleanly() {
    let mut replayed = 0usize;
    for (target, harness) in TARGETS {
        for kind in ["seeds", "regressions"] {
            for path in inputs(kind, target) {
                let data = std::fs::read(&path).unwrap();
                // A panic here names the file via the test output of the failing harness.
                eprintln!("replay {}", path.display());
                harness(&data);
                replayed += 1;
            }
        }
    }
    assert!(replayed >= TARGETS.len());
}

/// Seeds are only useful if they reach past validation: every request seed must execute.
#[test]
fn request_seeds_are_accepted_by_the_engine() {
    for path in inputs("seeds", "query_requests") {
        let outcome = query_request_outcome(&std::fs::read(&path).unwrap());
        assert_eq!(outcome, RequestOutcome::Executed, "{}", path.display());
    }
    for path in inputs("seeds", "mcp_rpc") {
        let data = std::fs::read(&path).unwrap();
        if path.ends_with("notification") {
            assert!(mcp_rpc_response(&data).is_none());
            continue;
        }
        let resp = mcp_rpc_response(&data).unwrap();
        assert!(resp.get("error").is_none(), "{}: {resp}", path.display());
        assert_ne!(resp["result"]["isError"], true, "{}: {resp}", path.display());
    }
    for (name, decode) in [
        ("json_ingest/otlp", crate::wire::decode_otlp_json as fn(&[u8]) -> _),
        ("json_ingest/batch", crate::wire::decode_json_batch),
        ("otlp_protobuf/valid_span.pb", crate::wire::decode_otlp_protobuf),
    ] {
        let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("fuzz/seeds").join(name);
        decode(&std::fs::read(path).unwrap()).unwrap_or_else(|e| panic!("{name}: {e}"));
    }
}

/// The untouched seed run must decode section by section and answer every lab query, otherwise
/// the sidecar targets would only ever exercise error paths.
#[tokio::test]
async fn valid_run_decodes_and_answers_every_query() {
    let run = valid_run();
    for section in Section::ALL {
        assert!(decode_section(section, run.section(section)), "{section:?} must decode");
    }
    let baseline = query_corrupted_run(ObjectRegion::Cols, run.region(ObjectRegion::Cols)).await;
    assert_eq!(baseline, 20, "every lab query must succeed on the valid run");
    let broken = query_corrupted_run(ObjectRegion::Routes, b"not a routes sidecar").await;
    assert!(broken < baseline, "a destroyed routes sidecar must fail queries, got {broken}");
}

/// Regenerates the binary seeds (`cargo test --locked write_binary_seeds -- --ignored`).
/// Text seeds are edited by hand; these ones are protobuf / compressed and need an encoder.
#[test]
#[ignore = "writes fuzz/seeds; run explicitly after changing the seed shapes"]
fn write_binary_seeds() {
    use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
    use opentelemetry_proto::tonic::common::v1::{any_value::Value as V, AnyValue, KeyValue};
    use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span};
    use prost::Message;
    use std::io::Write;

    let kv = |key: &str, v: V| KeyValue { key: key.into(), value: Some(AnyValue { value: Some(v) }) };
    let proto = ExportTraceServiceRequest {
        resource_spans: vec![ResourceSpans {
            scope_spans: vec![ScopeSpans {
                spans: vec![Span {
                    trace_id: (1..=16).collect(),
                    span_id: (1..=8).collect(),
                    parent_span_id: (11..=18).collect(),
                    name: "llm.generate".into(),
                    start_time_unix_nano: 1_700_000_000_000_000_000,
                    end_time_unix_nano: 1_700_000_000_250_000_000,
                    attributes: vec![
                        kv("gen_ai.conversation.id", V::StringValue("thread-1".into())),
                        kv("gen_ai.agent.name", V::StringValue("planner".into())),
                        kv("gen_ai.usage.input_tokens", V::IntValue(1234)),
                        kv("gen_ai.prompt", V::StringValue("why rate_limit_exceeded?".into())),
                        kv("cost", V::DoubleValue(0.0125)),
                        kv("flag", V::BoolValue(true)),
                    ],
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        }],
    }
    .encode_to_vec();
    let seeds = Path::new(env!("CARGO_MANIFEST_DIR")).join("fuzz/seeds");
    let write = |rel: &str, bytes: &[u8]| {
        let path = seeds.join(rel);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, bytes).unwrap();
    };
    write("otlp_protobuf/valid_span.pb", &proto);

    // content_encoding layout: [encoding index, cap_lo, cap_hi, body...]; cap = 4096.
    let body = br#"{"resourceSpans":[{"scopeSpans":[{"spans":[]}]}]}"#.repeat(4);
    let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
    gz.write_all(&body).unwrap();
    let framed = |enc: u8, payload: &[u8]| [&[enc, 0xff, 0x0f][..], payload].concat();
    write("content_encoding/gzip", &framed(0, &gz.finish().unwrap()));
    write("content_encoding/zstd", &framed(1, &zstd::bulk::compress(&body, 3).unwrap()));
    write("content_encoding/identity", &framed(3, b"plain"));
}
