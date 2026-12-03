//! Tests for behaviour that changes while the server runs: `--tokens-file` reloads, `/v1/tail`
//! streams closing when their token is revoked, and the access log.

use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use axum::http::HeaderMap;
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::access_log::AccessSink;
use crate::auth::{AuthConfig, Authenticator, Denial};
use crate::auth_tests::{bearer, engine, file_tokens, send, span_json, spawn, stop, write_tokens_file, ADMIN, INGEST, READ};

fn reader_file(path: &std::path::Path, name: &str, token: &str) {
    write_tokens_file(path, &json!({"tokens": [{"name": name, "role": "read", "token": token}]}));
}

/// Put the file's mtime back to `mtime`, so only its bytes tell the two versions apart.
fn set_mtime(path: &std::path::Path, mtime: SystemTime) {
    std::fs::File::options().write(true).open(path).unwrap().set_modified(mtime).unwrap();
}

#[test]
fn tokens_file_reloads_on_change_and_keeps_last_good_set_on_errors() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("tokens.json");
    reader_file(&path, "old-reader", "old-token-1");
    let cfg = AuthConfig { tokens_file: Some(path.clone()), ..AuthConfig::default() };
    let auth = Authenticator::with_check_interval(&cfg, false, Duration::ZERO).unwrap();
    assert_eq!(&*auth.identify(&bearer("old-token-1")).unwrap().name, "old-reader");

    reader_file(&path, "new-reader", "new-token-22");
    assert_eq!(&*auth.identify(&bearer("new-token-22")).unwrap().name, "new-reader");
    assert_eq!(auth.identify(&bearer("old-token-1")).unwrap_err(), Denial::InvalidToken);

    // A half-written file is rejected; the last valid set keeps working.
    std::fs::write(&path, b"{\"tokens\": [ {\"name\": ").unwrap();
    assert_eq!(&*auth.identify(&bearer("new-token-22")).unwrap().name, "new-reader");
    std::fs::remove_file(&path).unwrap();
    assert_eq!(&*auth.identify(&bearer("new-token-22")).unwrap().name, "new-reader");

    // An empty token list is valid and revokes everything (still enforcing, never open).
    write_tokens_file(&path, &json!({"tokens": []}));
    assert_eq!(auth.identify(&bearer("new-token-22")).unwrap_err(), Denial::InvalidToken);
    assert_eq!(auth.identify(&HeaderMap::new()).unwrap_err(), Denial::MissingToken);
    assert!(auth.token_names().is_empty());
}

#[test]
fn same_length_rotation_with_the_same_mtime_is_picked_up() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("tokens.json");
    reader_file(&path, "reader", "rotate-token-AAAA");
    let mtime = std::fs::metadata(&path).unwrap().modified().unwrap();
    let cfg = AuthConfig { tokens_file: Some(path.clone()), ..AuthConfig::default() };
    let auth = Authenticator::with_check_interval(&cfg, false, Duration::ZERO).unwrap();
    assert!(auth.identify(&bearer("rotate-token-AAAA")).is_ok());

    // Same length, same name, same mtime: an (mtime, size) check would see "no change".
    reader_file(&path, "reader", "rotate-token-BBBB");
    set_mtime(&path, mtime);
    assert_eq!(std::fs::metadata(&path).unwrap().modified().unwrap(), mtime);
    assert_eq!(&*auth.identify(&bearer("rotate-token-BBBB")).unwrap().name, "reader");
    assert_eq!(auth.identify(&bearer("rotate-token-AAAA")).unwrap_err(), Denial::InvalidToken);
}

#[test]
fn a_broken_file_recovers_once_fixed_even_with_the_same_size_and_mtime() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("tokens.json");
    reader_file(&path, "reader", "good-token-0001");
    let mtime = std::fs::metadata(&path).unwrap().modified().unwrap();
    let len = std::fs::metadata(&path).unwrap().len() as usize;
    let cfg = AuthConfig { tokens_file: Some(path.clone()), ..AuthConfig::default() };
    let auth = Authenticator::with_check_interval(&cfg, false, Duration::ZERO).unwrap();

    // Broken bytes of exactly the same length and mtime: rejected, the old set stays.
    let mut broken = vec![b' '; len];
    broken[0] = b'{';
    std::fs::write(&path, &broken).unwrap();
    set_mtime(&path, mtime);
    assert!(auth.identify(&bearer("good-token-0001")).is_ok());
    assert!(auth.identify(&bearer("good-token-0001")).is_ok(), "a repeat check of the same broken bytes changes nothing");

    // Fixed with a new token, again same length and mtime: the fix is picked up.
    reader_file(&path, "reader", "good-token-0002");
    assert_eq!(std::fs::metadata(&path).unwrap().len() as usize, len);
    set_mtime(&path, mtime);
    assert!(auth.identify(&bearer("good-token-0002")).is_ok());
    assert_eq!(auth.identify(&bearer("good-token-0001")).unwrap_err(), Denial::InvalidToken);

    // A read error (file briefly missing) is retried on the next check, too.
    std::fs::remove_file(&path).unwrap();
    assert!(auth.identify(&bearer("good-token-0002")).is_ok());
    reader_file(&path, "reader", "good-token-0003");
    assert!(auth.identify(&bearer("good-token-0003")).is_ok());
}

/// Read from an open `/v1/tail` connection until `done` says stop or the server closes it.
/// Returns everything read and whether the server closed the connection.
async fn read_tail(s: &mut tokio::net::TcpStream, buf: &mut Vec<u8>, done: impl Fn(&str) -> bool) -> bool {
    let mut chunk = [0u8; 8192];
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !done(&String::from_utf8_lossy(buf)) {
        let n = tokio::time::timeout_at(deadline, s.read(&mut chunk)).await.expect("tail read timed out").unwrap();
        if n == 0 {
            return true;
        }
        buf.extend_from_slice(&chunk[..n]);
    }
    false
}

#[tokio::test]
async fn an_open_tail_stream_stops_after_its_read_token_is_removed() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = file_tokens(&dir);
    let path = cfg.tokens_file.clone().unwrap();
    let eng = engine().await;
    let auth = Authenticator::with_check_interval(&cfg, false, Duration::ZERO).unwrap();
    let (addr, srv) = spawn(eng.clone(), auth).await;

    let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
    let req = format!("GET /v1/tail HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {READ}\r\nConnection: close\r\n\r\n");
    s.write_all(req.as_bytes()).await.unwrap();
    let mut buf = Vec::new();
    assert!(!read_tail(&mut s, &mut buf, |t| t.contains("\r\n\r\n")).await);
    assert!(String::from_utf8_lossy(&buf).starts_with("HTTP/1.1 200"), "{}", String::from_utf8_lossy(&buf));

    let first = ulid::Ulid::new().to_string();
    let batch = json!({"spans": [span_json(&first, "th-tail", "tailbot")]}).to_string();
    assert_eq!(send(addr, "POST", "/v1/ingest", Some(INGEST), Some(&batch), true).await.0, 200);
    assert!(!read_tail(&mut s, &mut buf, |t| t.contains(&first)).await, "stream should deliver the first span");

    // Revoke the read token (keep the others), then ingest again with the still-valid ingest token.
    write_tokens_file(&path, &json!({"tokens": [
        {"name": "otel-collector", "role": "ingest", "token": INGEST},
        {"name": "ops", "role": "admin", "token": ADMIN},
    ]}));
    let second = ulid::Ulid::new().to_string();
    let batch = json!({"spans": [span_json(&second, "th-tail", "tailbot")]}).to_string();
    assert_eq!(send(addr, "POST", "/v1/ingest", Some(INGEST), Some(&batch), true).await.0, 200);

    let closed = read_tail(&mut s, &mut buf, |_| false).await;
    let text = String::from_utf8_lossy(&buf);
    assert!(closed, "the server must close the stream");
    assert!(!text.contains(&second), "no span may be sent after revocation:\n{text}");
    assert_eq!(send(addr, "GET", "/v1/tail", Some(READ), None, false).await.0, 401, "new tail requests are refused too");

    // An idle stream (no new spans at all) is closed by the periodic re-check.
    write_tokens_file(&path, &json!({"tokens": [{"name": "idle-reader", "role": "read", "token": "idle-reader-token"}]}));
    let mut idle = tokio::net::TcpStream::connect(addr).await.unwrap();
    let req = format!("GET /v1/tail HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer idle-reader-token\r\nConnection: close\r\n\r\n");
    idle.write_all(req.as_bytes()).await.unwrap();
    let mut buf = Vec::new();
    assert!(!read_tail(&mut idle, &mut buf, |t| t.contains("\r\n\r\n")).await);
    assert!(String::from_utf8_lossy(&buf).starts_with("HTTP/1.1 200"), "{}", String::from_utf8_lossy(&buf));
    write_tokens_file(&path, &json!({"tokens": []}));
    assert!(read_tail(&mut idle, &mut buf, |_| false).await, "the idle stream must close after revocation");
    stop(eng, srv).await;
}

/// Server whose access-log lines are captured in a per-test sink: no global tracing subscriber
/// is involved, so tests running in parallel never see (or miss) each other's lines.
async fn logged_server(cfg: &AuthConfig, is_loopback: bool) -> (Arc<crate::engine::Kura>, std::net::SocketAddr, tokio::task::JoinHandle<()>, AccessSink) {
    let sink: AccessSink = Arc::new(Mutex::new(Vec::new()));
    let auth = Authenticator::with_access_sink(cfg, is_loopback, Duration::from_secs(1), sink.clone()).unwrap();
    let eng = engine().await;
    let (addr, srv) = spawn(eng.clone(), auth).await;
    (eng, addr, srv, sink)
}

fn sink_lines(sink: &AccessSink) -> (String, Vec<Value>) {
    let lines = sink.lock().unwrap().clone();
    let parsed = lines.iter().map(|l| serde_json::from_str(l).unwrap()).collect();
    (lines.join("\n"), parsed)
}

#[tokio::test]
async fn access_log_records_who_and_what_but_never_payload_text_or_secrets() {
    let dir = tempfile::tempdir().unwrap();
    let (eng, addr, srv, sink) = logged_server(&file_tokens(&dir), false).await;
    let tid = ulid::Ulid::new().to_string();
    let mut span = span_json(&tid, "th-audit", "auditbot");
    for (k, v) in [
        ("prompt", "PAYLOAD-PROMPT-SENTINEL"),
        ("completion", "PAYLOAD-COMPLETION-SENTINEL"),
        ("tool_io_text", "PAYLOAD-TOOL-SENTINEL"),
        ("attributes_json", "{\"secret\":\"PAYLOAD-ATTR-SENTINEL\"}"),
    ] {
        span[k] = json!(v);
    }
    let mut protected = 0;
    macro_rules! call {
        ($($arg:expr),*) => {{ protected += 1; send(addr, $($arg),*, true).await }};
    }
    assert_eq!(call!("POST", "/v1/ingest", Some(INGEST), Some(&json!({"spans": [span]}).to_string())).0, 200);
    let (status, trace) = call!("GET", &format!("/v1/traces/{tid}?detail=true"), Some(READ), None);
    assert_eq!(status, 200);
    assert!(trace.contains("PAYLOAD-PROMPT-SENTINEL"), "the response itself does carry the payload");
    // A query-string value never replaces the one taken from the path.
    let other = ulid::Ulid::new().to_string();
    assert_eq!(call!("GET", &format!("/v1/traces/{tid}?trace_id={other}"), Some(READ), None).0, 200);
    let (status, thread) = call!("GET", "/v1/threads/th-audit?detail=true&thread_id=th-spoofed", Some(READ), None);
    assert_eq!(status, 200);
    assert!(thread.contains("PAYLOAD-ATTR-SENTINEL"));
    assert_eq!(call!("POST", "/v1/search", Some(READ), Some(r#"{"q":"agent:auditbot"}"#)).0, 200);
    assert_eq!(call!("POST", "/v1/export", Some(READ), Some(&json!({"trace_ids": [tid]}).to_string())).0, 200);
    let mcp = json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "kura_get_trace", "arguments": {"trace_id": tid}}});
    let (_, mcp_resp) = call!("POST", "/mcp", Some(READ), Some(&mcp.to_string()));
    assert!(mcp_resp.contains("PAYLOAD-COMPLETION-SENTINEL"));
    let ann = json!({"trace_id": tid, "key": "triage", "comment": "PAYLOAD-COMMENT-SENTINEL"});
    assert_eq!(call!("POST", "/v1/annotations", Some(ADMIN), Some(&ann.to_string())).0, 200);
    let (_, listed) = call!("GET", &format!("/v1/annotations?trace_id={tid}"), Some(READ), None);
    assert!(listed.contains("PAYLOAD-COMMENT-SENTINEL"));
    assert_eq!(call!("POST", "/v1/search", Some(INGEST), Some(r#"{"q":"x"}"#)).0, 403);
    assert_eq!(call!("GET", "/v1/stats", None, None).0, 401);
    // Public probes are not access-logged.
    assert_eq!(send(addr, "GET", "/v1/healthz", None, None, true).await.0, 200);
    stop(eng, srv).await;

    let (raw, lines) = sink_lines(&sink);
    assert_eq!(lines.len(), protected, "exactly one access-log line per protected request:\n{raw}");
    assert!(!raw.contains("PAYLOAD-"), "access log leaked payload text:\n{raw}");
    for secret in [INGEST, READ, ADMIN] {
        assert!(!raw.contains(secret), "access log leaked a token secret:\n{raw}");
    }
    let find = |route: &str, method: &str| {
        lines.iter().find(|l| l["route"] == route && l["method"] == method).unwrap_or_else(|| panic!("no line for {method} {route}:\n{raw}"))
    };
    let ingest = find("/v1/ingest", "POST");
    assert_eq!((ingest["token"].as_str(), ingest["role"].as_str(), ingest["status"].as_u64()), (Some("otel-collector"), Some("ingest"), Some(200)));
    let gets: Vec<&Value> = lines.iter().filter(|l| l["route"] == "/v1/traces/{trace_id}").collect();
    assert_eq!(gets.len(), 2);
    for get in gets {
        assert_eq!(get["token"], "dashboards");
        assert_eq!(get["trace_ids"], json!([tid]), "path trace id must win over ?trace_id=");
        assert!(get["ts"].as_str().is_some_and(|t| t.ends_with('Z')));
    }
    assert_eq!(find("/v1/threads/{thread_id}", "GET")["thread_id"], "th-audit", "path thread id must win over ?thread_id=");
    let search = lines.iter().find(|l| l["route"] == "/v1/search" && l["outcome"] == "allowed").unwrap();
    assert_eq!(search["query"], "agent:auditbot");
    assert_eq!(find("/v1/export", "POST")["trace_ids"], json!([tid]));
    let mcp_line = find("/mcp", "POST");
    assert_eq!((mcp_line["mcp_tool"].as_str(), mcp_line["trace_ids"].clone()), (Some("kura_get_trace"), json!([tid])));
    assert_eq!(find("/v1/annotations", "POST")["token"], "ops");
    let denied: Vec<&Value> = lines.iter().filter(|l| l["outcome"] == "denied").collect();
    assert_eq!(denied.len(), 2, "{raw}");
    assert_eq!((denied[0]["status"].as_u64(), denied[0]["token"].as_str()), (Some(403), Some("otel-collector")));
    assert_eq!((denied[1]["status"].as_u64(), denied[1]["token"].clone()), (Some(401), Value::Null));
}

#[tokio::test]
async fn access_log_skips_body_inspection_for_large_bodies() {
    let (eng, addr, srv, sink) = logged_server(&crate::auth_tests::cli_tokens(), false).await;
    // Valid search body padded past the 1 MiB inspection cap (declared Content-Length path).
    let big = json!({"q": "agent:nobody", "pad": "x".repeat(1024 * 1024 + 16)}).to_string();
    let (status, resp) = send(addr, "POST", "/v1/search", Some(READ), Some(&big), true).await;
    assert_eq!(status, 200, "{}", &resp[..resp.len().min(300)]);

    // Chunked transfer-encoding (no Content-Length) past 1 MiB: streams without buffering all bytes.
    let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
    let hdr = format!(
        "POST /v1/search HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {READ}\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n"
    );
    s.write_all(hdr.as_bytes()).await.unwrap();
    for chunk in big.as_bytes().chunks(64 * 1024) {
        s.write_all(format!("{:x}\r\n", chunk.len()).as_bytes()).await.unwrap();
        s.write_all(chunk).await.unwrap();
        s.write_all(b"\r\n").await.unwrap();
    }
    s.write_all(b"0\r\n\r\n").await.unwrap();
    let mut chunked_resp = Vec::new();
    s.read_to_end(&mut chunked_resp).await.unwrap();
    let head = String::from_utf8_lossy(&chunked_resp);
    assert!(head.starts_with("HTTP/1.1 200"), "{}", &head[..head.len().min(300)]);

    stop(eng, srv).await;
    let (raw, lines) = sink_lines(&sink);
    assert_eq!(lines.len(), 2, "{raw}");
    for line in &lines {
        assert!(line.get("query").is_none(), "large body must not be parsed: {raw}");
    }
}

#[tokio::test]
async fn loopback_without_tokens_logs_unauthenticated_caller_name() {
    let (eng, addr, srv, sink) = logged_server(&AuthConfig::default(), true).await;
    assert_eq!(send(addr, "GET", "/v1/threads", None, None, true).await.0, 200);
    assert_eq!(send(addr, "GET", "/v1/healthz", None, None, true).await.0, 200);
    stop(eng, srv).await;
    let (raw, lines) = sink_lines(&sink);
    assert_eq!(lines.len(), 1, "public probes are not access-logged:\n{raw}");
    assert_eq!(lines[0]["token"], crate::auth::LOOPBACK_CALLER_NAME);
}
