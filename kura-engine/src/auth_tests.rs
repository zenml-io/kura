//! Tests for role-based bearer tokens, the route-by-role matrix, the tokens file, DuckDB auth
//! SQL, MCP roles, and the access log.

use std::io::Write as _;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::http::{header, HeaderMap, HeaderValue, Method};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::task::JoinHandle;

use crate::auth::{route_access, AuthConfig, Authenticator, Denial, Role, ROUTE_POLICY};
use crate::engine::{Config, Kura};

const INGEST: &str = "ingest-secret-0001";
const READ: &str = "read-secret-0002";
const ADMIN: &str = "admin-secret-0003";

/// One cell: `A` the request gets past auth (any status except 401/403), `U` 401, `F` 403.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Cell {
    A,
    U,
    F,
}
use Cell::{A, F, U};

/// Expected result per route for callers with: no token, ingest token, read token, admin token.
/// This is the spec the router is checked against; `every_router_route_is_classified` fails if
/// the router gains a route that has no row here (or in `auth::ROUTE_POLICY`).
const MATRIX: &[(&str, &str, [Cell; 4])] = &[
    ("GET", "/", [A, A, A, A]),
    ("GET", "/v1/healthz", [A, A, A, A]),
    ("GET", "/v1/readyz", [A, A, A, A]),
    ("GET", "/metrics", [U, F, A, A]),
    ("GET", "/v1/stats", [U, F, A, A]),
    ("POST", "/v1/traces", [U, A, F, A]),
    ("POST", "/v1/ingest", [U, A, F, A]),
    ("POST", "/v1/compact", [U, F, F, A]),
    ("POST", "/v1/admin/gc", [U, F, F, A]),
    ("POST", "/v1/admin/retention", [U, F, F, A]),
    ("POST", "/v1/admin/delete", [U, F, F, A]),
    ("GET", "/v1/threads", [U, F, A, A]),
    ("POST", "/v1/threads/query", [U, F, A, A]),
    ("POST", "/v1/traces/query", [U, F, A, A]),
    ("POST", "/v1/traces/diff", [U, F, A, A]),
    ("GET", "/v1/annotations", [U, F, A, A]),
    ("POST", "/v1/annotations", [U, F, F, A]),
    ("GET", "/v1/annotations.parquet", [U, F, A, A]),
    ("HEAD", "/v1/annotations.parquet", [U, F, A, A]),
    ("POST", "/v1/aggregate", [U, F, A, A]),
    ("POST", "/v1/export", [U, F, A, A]),
    ("POST", "/mcp", [U, F, A, A]),
    ("GET", "/v1/runs", [U, F, A, A]),
    ("GET", "/v1/runs/{run_file}", [U, F, A, A]),
    ("HEAD", "/v1/runs/{run_file}", [U, F, A, A]),
    ("GET", "/v1/duckdb/view.sql", [U, F, A, A]),
    ("GET", "/v1/traces/{trace_id}", [U, F, A, A]),
    ("GET", "/v1/threads/{thread_id}", [U, F, A, A]),
    ("POST", "/v1/spans/filter", [U, F, A, A]),
    ("POST", "/v1/search", [U, F, A, A]),
    ("GET", "/v1/tail", [U, F, A, A]),
    ("GET", "/v1/search/count-by-agent", [U, F, A, A]),
    ("GET", "/v1/search/spans", [U, F, A, A]),
];

fn cli_tokens() -> AuthConfig {
    AuthConfig {
        admin_token: Some(ADMIN.into()),
        read_token: Some(READ.into()),
        ingest_token: Some(INGEST.into()),
        tokens_file: None,
    }
}

fn write_tokens_file(path: &std::path::Path, body: &Value) {
    let mut f = std::fs::File::create(path).unwrap();
    f.write_all(body.to_string().as_bytes()).unwrap();
}

fn file_tokens(dir: &tempfile::TempDir) -> AuthConfig {
    let path = dir.path().join("tokens.json");
    write_tokens_file(
        &path,
        &json!({"tokens": [
            {"name": "otel-collector", "role": "ingest", "token": INGEST},
            {"name": "dashboards", "role": "read", "token": READ},
            {"name": "ops", "role": "admin", "token": ADMIN},
        ]}),
    );
    AuthConfig { tokens_file: Some(path), ..AuthConfig::default() }
}

fn bearer(token: &str) -> HeaderMap {
    let mut h = HeaderMap::new();
    h.insert(header::AUTHORIZATION, HeaderValue::from_str(&format!("Bearer {token}")).unwrap());
    h
}

async fn engine() -> Arc<Kura> {
    let mut cfg = Config::default();
    cfg.auto_compact_wal_runs = 0;
    Arc::new(Kura::open_in_memory(cfg).await.unwrap())
}

async fn spawn(engine: Arc<Kura>, auth: Arc<Authenticator>) -> (SocketAddr, JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = crate::server::router_with_auth(engine, auth);
    (addr, tokio::spawn(async move { let _ = axum::serve(listener, app).await; }))
}

async fn stop(engine: Arc<Kura>, srv: JoinHandle<()>) {
    srv.abort();
    engine.begin_shutdown();
    engine.shutdown().await;
}

/// Send one HTTP/1.1 request. Returns the status and, when `full` is set, the raw response
/// (headers + body); otherwise stops after the headers so SSE streams never block the test.
async fn send(addr: SocketAddr, method: &str, path: &str, token: Option<&str>, body: Option<&str>, full: bool) -> (u16, String) {
    let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
    let auth = token.map(|t| format!("Authorization: Bearer {t}\r\n")).unwrap_or_default();
    let body = body.unwrap_or("");
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    s.write_all(req.as_bytes()).await.unwrap();
    let mut buf = Vec::new();
    let mut chunk = [0u8; 8192];
    loop {
        let n = tokio::time::timeout(Duration::from_secs(10), s.read(&mut chunk)).await.unwrap().unwrap();
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&chunk[..n]);
        if !full && buf.windows(4).any(|w| w == b"\r\n\r\n") {
            break;
        }
    }
    let text = String::from_utf8_lossy(&buf).into_owned();
    let status = text.split(' ').nth(1).and_then(|c| c.parse().ok()).unwrap_or(0);
    (status, text)
}

fn concrete_path(route: &str) -> String {
    route
        .replace("{trace_id}", "01JEZ0000000000000000000AA")
        .replace("{thread_id}", "th-matrix")
        .replace("{run_file}", "no-such-run.parquet")
}

fn check(cell: Cell, status: u16, ctx: &str) {
    match cell {
        A => assert!(status != 401 && status != 403 && status != 0, "{ctx}: expected to pass auth, got {status}"),
        U => assert_eq!(status, 401, "{ctx}"),
        F => assert_eq!(status, 403, "{ctx}"),
    }
}

async fn run_matrix(addr: SocketAddr, mode: &str) {
    for (method, route, cells) in MATRIX {
        let path = concrete_path(route);
        let body = (*method == "POST").then_some("{}");
        for (cell, token) in cells.iter().zip([None, Some(INGEST), Some(READ), Some(ADMIN)]) {
            let (status, _) = send(addr, method, &path, token, body, false).await;
            check(*cell, status, &format!("{mode}: {method} {route} token={token:?}"));
        }
        // An unknown token never gets past a protected route.
        let (status, _) = send(addr, method, &path, Some("not-a-real-token"), body, false).await;
        check(if cells[0] == A { A } else { U }, status, &format!("{mode}: {method} {route} bad token"));
    }
}

#[test]
fn every_router_route_is_classified() {
    let table = crate::server::route_table();
    let inventory: Vec<(String, String)> =
        table.inventory().iter().map(|(m, p)| (m.as_str().to_owned(), (*p).to_owned())).collect();
    assert!(inventory.len() >= 30, "router inventory looks empty: {inventory:?}");
    for (method, path) in &inventory {
        let m = Method::from_bytes(method.as_bytes()).unwrap();
        assert!(route_access(&m, path).is_some(), "{method} {path} has no entry in auth::ROUTE_POLICY");
        assert!(
            MATRIX.iter().any(|(mm, pp, _)| mm == method && pp == path),
            "{method} {path} has no row in the auth_tests MATRIX"
        );
    }
    for (method, path, _) in MATRIX.iter() {
        assert!(inventory.iter().any(|(m, p)| m == method && p == path), "MATRIX row {method} {path} is not a router route");
    }
    for (method, path, _) in ROUTE_POLICY {
        assert!(inventory.iter().any(|(m, p)| m == method && p == path), "ROUTE_POLICY entry {method} {path} is not a router route");
    }
}

#[tokio::test]
async fn route_by_role_matrix_with_cli_tokens_on_loopback() {
    let eng = engine().await;
    let (addr, srv) = spawn(eng.clone(), Authenticator::new(&cli_tokens(), true).unwrap()).await;
    run_matrix(addr, "loopback+cli tokens").await;
    stop(eng, srv).await;
}

#[tokio::test]
async fn route_by_role_matrix_with_tokens_file_off_loopback() {
    let dir = tempfile::tempdir().unwrap();
    let eng = engine().await;
    let (addr, srv) = spawn(eng.clone(), Authenticator::new(&file_tokens(&dir), false).unwrap()).await;
    run_matrix(addr, "off-loopback+tokens file").await;
    stop(eng, srv).await;
}

#[tokio::test]
async fn off_loopback_without_tokens_fails_closed_and_loopback_stays_open() {
    let eng = engine().await;
    let (off, off_srv) = spawn(eng.clone(), Authenticator::new(&AuthConfig::default(), false).unwrap()).await;
    for (method, route, cells) in MATRIX {
        let body = (*method == "POST").then_some("{}");
        let (status, _) = send(off, method, &concrete_path(route), Some(ADMIN), body, false).await;
        check(if cells[0] == A { A } else { U }, status, &format!("off-loopback no tokens: {method} {route}"));
    }
    let (lo, lo_srv) = spawn(eng.clone(), Authenticator::new(&AuthConfig::default(), true).unwrap()).await;
    for (method, route, _) in MATRIX {
        let body = (*method == "POST").then_some("{}");
        let (status, _) = send(lo, method, &concrete_path(route), None, body, false).await;
        check(A, status, &format!("loopback no tokens: {method} {route}"));
    }
    off_srv.abort();
    stop(eng, lo_srv).await;
}

#[test]
fn identify_rules_and_denials() {
    let auth = Authenticator::new(&cli_tokens(), true).unwrap();
    assert!(auth.enforcing(), "configured tokens are enforced even on loopback");
    assert_eq!(auth.identify(&HeaderMap::new()).unwrap_err(), Denial::MissingToken);
    assert_eq!(auth.identify(&bearer("nope")).unwrap_err(), Denial::InvalidToken);
    // A prefix or extension of a real token must not match.
    assert_eq!(auth.identify(&bearer(&READ[..READ.len() - 1])).unwrap_err(), Denial::InvalidToken);
    assert_eq!(auth.identify(&bearer(&format!("{READ}x"))).unwrap_err(), Denial::InvalidToken);
    let c = auth.identify(&bearer(READ)).unwrap();
    assert_eq!((&*c.name, c.role), ("read", Role::Read));
    let mut lower = HeaderMap::new();
    lower.insert(header::AUTHORIZATION, HeaderValue::from_str(&format!("bearer {ADMIN}")).unwrap());
    assert_eq!(auth.identify(&lower).unwrap().role, Role::Admin);
    let err = auth.authorize(&bearer(INGEST), Role::Read).unwrap_err();
    assert!(matches!(err, Denial::Forbidden { role: Role::Ingest, needed: Role::Read, .. }));
    assert!(auth.authorize(&bearer(ADMIN), Role::Ingest).is_ok());

    let open = Authenticator::new(&AuthConfig::default(), true).unwrap();
    assert!(!open.enforcing());
    assert_eq!(&*open.identify(&HeaderMap::new()).unwrap().name, crate::auth::LOOPBACK_CALLER_NAME);
    let closed = Authenticator::new(&AuthConfig::default(), false).unwrap();
    assert_eq!(closed.identify(&bearer(ADMIN)).unwrap_err(), Denial::NoTokensConfigured);
}

#[test]
fn invalid_token_configs_are_rejected_at_startup() {
    let empty = AuthConfig { read_token: Some(String::new()), ..AuthConfig::default() };
    assert!(Authenticator::new(&empty, true).is_err());
    let spaced = AuthConfig { read_token: Some("has space".into()), ..AuthConfig::default() };
    assert!(Authenticator::new(&spaced, true).is_err());
    let same = AuthConfig { read_token: Some(READ.into()), admin_token: Some(READ.into()), ..AuthConfig::default() };
    assert!(Authenticator::new(&same, true).is_err(), "one secret cannot hold two roles");

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.json");
    let bad_files = [
        json!({"tokens": [{"name": "a", "role": "superuser", "token": "x1"}]}),
        json!({"tokens": [{"name": "a", "role": "read", "token": "x1"}, {"name": "a", "role": "read", "token": "x2"}]}),
        json!({"tokens": [{"name": "a", "role": "read", "token": "x1"}, {"name": "b", "role": "admin", "token": "x1"}]}),
        json!({"tokens": [{"name": "a", "role": "read", "token": "x1", "extra": 1}]}),
        json!({"tokens": [{"name": "bad name", "role": "read", "token": "x1"}]}),
        json!({"tokens": [{"name": "loopback-unauthenticated", "role": "read", "token": "x1"}]}),
        json!({"tokens": [{"name": "read", "role": "read", "token": "x1"}]}),
        json!({"tokens": [{"name": "dup-cli-secret", "role": "read", "token": READ}]}),
    ];
    for bad in bad_files {
        write_tokens_file(&path, &bad);
        let cfg = AuthConfig { read_token: Some(READ.into()), tokens_file: Some(path.clone()), ..AuthConfig::default() };
        assert!(Authenticator::new(&cfg, true).is_err(), "should reject {bad}");
    }
    let missing = AuthConfig { tokens_file: Some(dir.path().join("absent.json")), ..AuthConfig::default() };
    assert!(Authenticator::new(&missing, true).is_err());
}

#[test]
fn tokens_file_reloads_on_change_and_keeps_last_good_set_on_errors() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("tokens.json");
    write_tokens_file(&path, &json!({"tokens": [{"name": "old-reader", "role": "read", "token": "old-token-1"}]}));
    let cfg = AuthConfig { tokens_file: Some(path.clone()), ..AuthConfig::default() };
    let auth = Authenticator::with_check_interval(&cfg, false, Duration::ZERO).unwrap();
    assert_eq!(&*auth.identify(&bearer("old-token-1")).unwrap().name, "old-reader");

    // Rotate: add the new token (different length, so the fingerprint changes) and drop the old.
    write_tokens_file(&path, &json!({"tokens": [{"name": "new-reader", "role": "read", "token": "new-token-22"}]}));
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

#[tokio::test]
async fn duckdb_http_sql_carries_auth_placeholder_only_when_enforced() {
    let eng = engine().await;
    let (addr, srv) = spawn(eng.clone(), Authenticator::new(&cli_tokens(), true).unwrap()).await;
    let (status, resp) = send(addr, "GET", "/v1/duckdb/view.sql?source=http", Some(READ), None, true).await;
    assert_eq!(status, 200, "{resp}");
    assert!(resp.contains("CREATE OR REPLACE SECRET kura_http_auth"), "{resp}");
    assert!(resp.contains("'Authorization': 'Bearer <KURA_READ_TOKEN>'"), "{resp}");
    assert!(resp.contains(&format!("SCOPE 'http://{addr}'")), "{resp}");
    assert!(!resp.contains(READ), "never echo the caller's real token");
    let (_, local) = send(addr, "GET", "/v1/duckdb/view.sql?source=local", Some(READ), None, true).await;
    assert!(!local.contains("CREATE OR REPLACE SECRET"));
    let mcp = json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "kura_duckdb_view_sql", "arguments": {"source": "http"}}});
    let (_, mcp_resp) = send(addr, "POST", "/mcp", Some(READ), Some(&mcp.to_string()), true).await;
    assert!(mcp_resp.contains("CREATE OR REPLACE SECRET kura_http_auth"), "{mcp_resp}");
    stop(eng, srv).await;

    let eng = engine().await;
    let (addr, srv) = spawn(eng.clone(), Authenticator::new(&AuthConfig::default(), true).unwrap()).await;
    let (_, open) = send(addr, "GET", "/v1/duckdb/view.sql?source=http", None, None, true).await;
    assert!(!open.contains("CREATE OR REPLACE SECRET"), "{open}");
    stop(eng, srv).await;
}

#[tokio::test]
async fn mcp_read_tools_need_read_and_annotate_needs_admin() {
    let eng = engine().await;
    let (addr, srv) = spawn(eng.clone(), Authenticator::new(&cli_tokens(), true).unwrap()).await;
    let call = |name: &str, args: Value| json!({"jsonrpc": "2.0", "id": 7, "method": "tools/call", "params": {"name": name, "arguments": args}}).to_string();
    let read_tools = [
        ("kura_stats", json!({})),
        ("kura_search", json!({"q": "agent:x"})),
        ("kura_aggregate", json!({})),
        ("kura_query_traces", json!({})),
        ("kura_query_threads", json!({})),
        ("kura_get_trace", json!({"trace_id": "01JEZ0000000000000000000AA"})),
        ("kura_get_thread", json!({"thread_id": "th-x"})),
        ("kura_diff_traces", json!({"trace_a": "01JEZ0000000000000000000AA", "trace_b": "01JEZ0000000000000000000AB"})),
        ("kura_duckdb_view_sql", json!({})),
    ];
    for (tool, args) in &read_tools {
        let body = call(tool, args.clone());
        assert_eq!(send(addr, "POST", "/mcp", None, Some(&body), false).await.0, 401, "{tool}");
        assert_eq!(send(addr, "POST", "/mcp", Some(INGEST), Some(&body), false).await.0, 403, "{tool}");
        let (status, resp) = send(addr, "POST", "/mcp", Some(READ), Some(&body), true).await;
        assert_eq!(status, 200, "{tool}: {resp}");
        assert!(!resp.contains("forbidden"), "{tool} must work with a read token: {resp}");
    }
    let annotate = call("kura_annotate", json!({"thread_id": "th-x", "key": "triage", "label": "x"}));
    let (_, as_reader) = send(addr, "POST", "/mcp", Some(READ), Some(&annotate), true).await;
    assert!(as_reader.contains("\"isError\":true") && as_reader.contains("forbidden"), "{as_reader}");
    let (_, as_admin) = send(addr, "POST", "/mcp", Some(ADMIN), Some(&annotate), true).await;
    assert!(as_admin.contains("\"isError\":false"), "{as_admin}");
    stop(eng, srv).await;
}

#[derive(Clone, Default)]
struct Capture(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Capture {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn access_lines(raw: &str) -> Vec<Value> {
    raw.lines()
        .filter_map(|l| l.split_once("kura::access: ").map(|(_, j)| serde_json::from_str(j).unwrap()))
        .collect()
}

/// Runs on the current-thread runtime so the scoped tracing subscriber sees server tasks.
#[tokio::test]
async fn access_log_records_who_and_what_but_never_payload_text() {
    let cap = Capture::default();
    let writer = cap.clone();
    let sub = tracing_subscriber::fmt()
        .with_writer(move || writer.clone())
        .with_ansi(false)
        .with_max_level(tracing::Level::INFO)
        .finish();
    let _guard = tracing::subscriber::set_default(sub);

    let dir = tempfile::tempdir().unwrap();
    let eng = engine().await;
    let (addr, srv) = spawn(eng.clone(), Authenticator::new(&file_tokens(&dir), false).unwrap()).await;
    let tid = ulid::Ulid::new().to_string();
    let batch = json!({"spans": [{
        "trace_id": tid, "span_id": ulid::Ulid::new().to_string(), "thread_id": "th-audit",
        "agent": "auditbot", "name": "llm.chat", "start_time_ms": 1_000, "end_time_ms": 1_100,
        "prompt": "PAYLOAD-PROMPT-SENTINEL", "completion": "PAYLOAD-COMPLETION-SENTINEL",
        "tool_io_text": "PAYLOAD-TOOL-SENTINEL", "attributes_json": "{\"secret\":\"PAYLOAD-ATTR-SENTINEL\"}"
    }]});
    assert_eq!(send(addr, "POST", "/v1/ingest", Some(INGEST), Some(&batch.to_string()), true).await.0, 200);
    let (status, trace) = send(addr, "GET", &format!("/v1/traces/{tid}?detail=true"), Some(READ), None, true).await;
    assert_eq!(status, 200);
    assert!(trace.contains("PAYLOAD-PROMPT-SENTINEL"), "the response itself does carry the payload");
    send(addr, "GET", "/v1/threads/th-audit?detail=true", Some(READ), None, true).await;
    let (status, _) = send(addr, "POST", "/v1/search", Some(READ), Some(r#"{"q":"agent:auditbot"}"#), true).await;
    assert_eq!(status, 200);
    send(addr, "POST", "/v1/export", Some(READ), Some(&json!({"trace_ids": [tid]}).to_string()), true).await;
    let mcp = json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "kura_get_trace", "arguments": {"trace_id": tid}}});
    let (_, mcp_resp) = send(addr, "POST", "/mcp", Some(READ), Some(&mcp.to_string()), true).await;
    assert!(mcp_resp.contains("PAYLOAD-COMPLETION-SENTINEL"));
    let ann = json!({"trace_id": tid, "key": "triage", "comment": "PAYLOAD-COMMENT-SENTINEL"});
    assert_eq!(send(addr, "POST", "/v1/annotations", Some(ADMIN), Some(&ann.to_string()), true).await.0, 200);
    assert_eq!(send(addr, "POST", "/v1/search", Some(INGEST), Some(r#"{"q":"x"}"#), true).await.0, 403);
    stop(eng, srv).await;

    let raw = String::from_utf8(cap.0.lock().unwrap().clone()).unwrap();
    assert!(!raw.contains("PAYLOAD-"), "access log leaked payload text:\n{raw}");
    let lines = access_lines(&raw);
    let find = |route: &str, method: &str| {
        lines.iter().find(|l| l["route"] == route && l["method"] == method).unwrap_or_else(|| panic!("no line for {method} {route}:\n{raw}"))
    };
    let ingest = find("/v1/ingest", "POST");
    assert_eq!((ingest["token"].as_str(), ingest["role"].as_str(), ingest["status"].as_u64()), (Some("otel-collector"), Some("ingest"), Some(200)));
    let get = find("/v1/traces/{trace_id}", "GET");
    assert_eq!(get["token"], "dashboards");
    assert_eq!(get["trace_ids"], json!([tid]));
    assert!(get["ts"].as_str().is_some_and(|t| t.ends_with('Z')));
    assert_eq!(find("/v1/threads/{thread_id}", "GET")["thread_id"], "th-audit");
    let search = lines.iter().find(|l| l["route"] == "/v1/search" && l["outcome"] == "allowed").unwrap();
    assert_eq!(search["query"], "agent:auditbot");
    assert_eq!(find("/v1/export", "POST")["trace_ids"], json!([tid]));
    let mcp_line = find("/mcp", "POST");
    assert_eq!((mcp_line["mcp_tool"].as_str(), mcp_line["trace_ids"].clone()), (Some("kura_get_trace"), json!([tid])));
    assert_eq!(find("/v1/annotations", "POST")["token"], "ops");
    let denied = lines.iter().find(|l| l["outcome"] == "denied").unwrap();
    assert_eq!((denied["status"].as_u64(), denied["token"].as_str()), (Some(403), Some("otel-collector")));
}

#[tokio::test]
async fn loopback_without_tokens_logs_unauthenticated_caller_name() {
    let cap = Capture::default();
    let writer = cap.clone();
    let sub = tracing_subscriber::fmt().with_writer(move || writer.clone()).with_ansi(false).finish();
    let _guard = tracing::subscriber::set_default(sub);
    let eng = engine().await;
    let (addr, srv) = spawn(eng.clone(), Authenticator::new(&AuthConfig::default(), true).unwrap()).await;
    send(addr, "GET", "/v1/threads", None, None, true).await;
    send(addr, "GET", "/v1/healthz", None, None, true).await;
    stop(eng, srv).await;
    let raw = String::from_utf8(cap.0.lock().unwrap().clone()).unwrap();
    let lines = access_lines(&raw);
    assert_eq!(lines.len(), 1, "public probes are not access-logged:\n{raw}");
    assert_eq!(lines[0]["token"], crate::auth::LOOPBACK_CALLER_NAME);
}
