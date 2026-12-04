//! Tests for role-based bearer tokens, the route-by-role matrix, HTTP edge cases (405, implicit
//! `HEAD`, duplicate `Authorization`, listener classification), DuckDB auth SQL, and MCP roles.
//! Tokens-file reloads, `/v1/tail` revocation and the access log live in `auth_runtime_tests`.

use std::io::Write as _;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::http::{header, HeaderMap, HeaderValue, Method};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::task::JoinHandle;

use crate::auth::{listener_is_loopback, route_access, AuthConfig, Authenticator, Denial, Role, ROUTE_POLICY};
use crate::engine::{Config, Kura};

pub(crate) const INGEST: &str = "ingest-secret-0001";
pub(crate) const READ: &str = "read-secret-0002";
pub(crate) const ADMIN: &str = "admin-secret-0003";
pub(crate) const ANNOTATE: &str = "annotate-secret-0004";
pub(crate) const RULES: &str = "rules-secret-0005";

/// One cell: `A` the request is allowed and returns the row's success status, `U` 401, `F` 403.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Cell {
    A,
    U,
    F,
}
use Cell::{A, F, U};

/// Expected result per route for callers with: no token, ingest, read, annotate, rules and admin
/// tokens (in that order), plus the exact status an allowed call returns against the seeded fixture (see
/// [`matrix_body`]). `every_router_route_is_classified` fails if the router gains a route that
/// has no row here (or in `auth::ROUTE_POLICY`).
const MATRIX: &[(&str, &str, u16, [Cell; 6])] = &[
    ("GET", "/", 200, [A, A, A, A, A, A]),
    ("GET", "/v1/healthz", 200, [A, A, A, A, A, A]),
    ("GET", "/v1/readyz", 200, [A, A, A, A, A, A]),
    ("GET", "/metrics", 200, [U, F, A, A, A, A]),
    ("GET", "/v1/stats", 200, [U, F, A, A, A, A]),
    ("POST", "/v1/traces", 200, [U, A, F, F, F, A]),
    ("POST", "/v1/ingest", 200, [U, A, F, F, F, A]),
    ("POST", "/v1/compact", 200, [U, F, F, F, F, A]),
    ("POST", "/v1/admin/gc", 200, [U, F, F, F, F, A]),
    ("POST", "/v1/admin/retention", 200, [U, F, F, F, F, A]),
    ("POST", "/v1/admin/delete", 200, [U, F, F, F, F, A]),
    ("GET", "/v1/threads", 200, [U, F, A, A, A, A]),
    ("POST", "/v1/threads/query", 200, [U, F, A, A, A, A]),
    ("POST", "/v1/traces/query", 200, [U, F, A, A, A, A]),
    ("POST", "/v1/traces/diff", 200, [U, F, A, A, A, A]),
    ("POST", "/v1/traces/variants", 200, [U, F, A, A, A, A]),
    ("GET", "/v1/annotations", 200, [U, F, A, A, A, A]),
    ("POST", "/v1/annotations", 200, [U, F, F, A, F, A]),
    ("GET", "/v1/annotations.parquet", 200, [U, F, A, A, A, A]),
    ("HEAD", "/v1/annotations.parquet", 200, [U, F, A, A, A, A]),
    ("POST", "/v1/aggregate", 200, [U, F, A, A, A, A]),
    ("POST", "/v1/export", 200, [U, F, A, A, A, A]),
    ("POST", "/mcp", 200, [U, F, A, A, A, A]),
    ("GET", "/v1/runs", 200, [U, F, A, A, A, A]),
    ("GET", "/v1/runs/{run_file}", 200, [U, F, A, A, A, A]),
    ("HEAD", "/v1/runs/{run_file}", 200, [U, F, A, A, A, A]),
    ("GET", "/v1/duckdb/view.sql", 200, [U, F, A, A, A, A]),
    ("GET", "/v1/traces/{trace_id}", 200, [U, F, A, A, A, A]),
    ("GET", "/v1/traces/{trace_id}/spans/{span_id}/field", 200, [U, F, A, A, A, A]),
    ("GET", "/v1/threads/{thread_id}", 200, [U, F, A, A, A, A]),
    ("POST", "/v1/spans/filter", 200, [U, F, A, A, A, A]),
    ("POST", "/v1/search", 200, [U, F, A, A, A, A]),
    ("GET", "/v1/tail", 200, [U, F, A, A, A, A]),
    ("GET", "/v1/changes", 200, [U, F, A, A, A, A]),
    ("GET", "/v1/search/count-by-agent", 200, [U, F, A, A, A, A]),
    ("GET", "/v1/search/spans", 200, [U, F, A, A, A, A]),
    ("POST", "/v1/sql", SQL_OK, [U, F, A, A, A, A]),
    ("GET", "/v1/rules", 200, [U, F, A, A, A, A]),
    ("POST", "/v1/rules", 201, [U, F, F, F, A, A]),
    ("POST", "/v1/rules/dry-run", 200, [U, F, A, A, A, A]),
    ("GET", "/v1/rules/{name}", 200, [U, F, A, A, A, A]),
    ("PUT", "/v1/rules/{name}", 200, [U, F, F, F, A, A]),
    ("DELETE", "/v1/rules/{name}", 200, [U, F, F, F, A, A]),
    ("POST", "/v1/rules/{name}/backfill", 200, [U, F, F, F, A, A]),
];

pub(crate) fn cli_tokens() -> AuthConfig {
    AuthConfig {
        admin_token: Some(ADMIN.into()),
        read_token: Some(READ.into()),
        ingest_token: Some(INGEST.into()),
        annotate_token: Some(ANNOTATE.into()),
        rules_token: Some(RULES.into()),
        tokens_file: None,
    }
}

pub(crate) fn write_tokens_file(path: &std::path::Path, body: &Value) {
    let mut f = std::fs::File::create(path).unwrap();
    f.write_all(body.to_string().as_bytes()).unwrap();
}

pub(crate) fn file_tokens(dir: &tempfile::TempDir) -> AuthConfig {
    let path = dir.path().join("tokens.json");
    write_tokens_file(
        &path,
        &json!({"tokens": [
            {"name": "otel-collector", "role": "ingest", "token": INGEST},
            {"name": "dashboards", "role": "read", "token": READ},
            {"name": "ops", "role": "admin", "token": ADMIN},
            {"name": "kitaru-writeback", "role": "annotate", "token": ANNOTATE},
            {"name": "kitaru-rules", "role": "rules", "token": RULES},
        ]}),
    );
    AuthConfig { tokens_file: Some(path), ..AuthConfig::default() }
}

pub(crate) fn bearer(token: &str) -> HeaderMap {
    let mut h = HeaderMap::new();
    h.insert(header::AUTHORIZATION, HeaderValue::from_str(&format!("Bearer {token}")).unwrap());
    h
}

pub(crate) async fn engine() -> Arc<Kura> {
    let mut cfg = Config::default();
    cfg.auto_compact_wal_runs = 0;
    Arc::new(Kura::open_in_memory(cfg).await.unwrap())
}

pub(crate) async fn spawn(engine: Arc<Kura>, auth: Arc<Authenticator>) -> (SocketAddr, JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = crate::server::router_with_auth(engine, auth);
    (addr, tokio::spawn(async move { let _ = axum::serve(listener, app).await; }))
}

pub(crate) async fn stop(engine: Arc<Kura>, srv: JoinHandle<()>) {
    srv.abort();
    engine.begin_shutdown();
    engine.shutdown().await;
}

/// Write a raw HTTP/1.1 request and read the reply. With `full` unset, stop after the headers so
/// SSE streams never block the test.
pub(crate) async fn send_raw(addr: SocketAddr, request: &str, full: bool) -> (u16, String) {
    let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
    s.write_all(request.as_bytes()).await.unwrap();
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

/// Send one request with an optional bearer token and JSON body.
pub(crate) async fn send(addr: SocketAddr, method: &str, path: &str, token: Option<&str>, body: Option<&str>, full: bool) -> (u16, String) {
    let auth = token.map(|t| format!("Authorization: Bearer {t}\r\n")).unwrap_or_default();
    let body = body.unwrap_or("");
    let req = format!(
        "{method} {path} HTTP/1.1\r\nHost: {addr}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    send_raw(addr, &req, full).await
}

/// One JSON span (`/v1/ingest` format) with the given ids, timestamped now so retention keeps it.
pub(crate) fn span_json(trace_id: &str, thread_id: &str, agent: &str) -> Value {
    let now = chrono::Utc::now().timestamp_millis();
    json!({
        "trace_id": trace_id, "span_id": ulid::Ulid::new().to_string(), "thread_id": thread_id,
        "agent": agent, "name": "llm.chat", "start_time_ms": now, "end_time_ms": now + 100,
    })
}

/// Data the matrix requests point at, so allowed calls return `200` instead of `404`.
struct Fixture {
    trace_id: String,
    span_id: String,
    thread_id: &'static str,
}

async fn seed(addr: SocketAddr) -> Fixture {
    let trace_id = ulid::Ulid::new().to_string();
    let span = span_json(&trace_id, "th-matrix", "matrixbot");
    let fx = Fixture { span_id: span["span_id"].as_str().unwrap().to_string(), trace_id, thread_id: "th-matrix" };
    let batch = json!({"spans": [span]});
    let (status, resp) = send(addr, "POST", "/v1/ingest", Some(ADMIN), Some(&batch.to_string()), true).await;
    assert_eq!(status, 200, "seed ingest: {resp}");
    let (status, resp) = send(addr, "POST", "/v1/rules", Some(ADMIN), Some(&matrix_rule(MATRIX_RULE).to_string()), true).await;
    assert_eq!(status, 201, "seed rule: {resp}");
    fx
}

const MATRIX_RULE: &str = "matrix-rule";

fn matrix_rule(name: &str) -> Value {
    json!({"name": name, "traces": {"no_node": {"status": "error"}}, "match_means": "pass"})
}

/// A fresh rule name, so repeated allowed creates and deletes keep returning success.
fn fresh_rule_name() -> String {
    format!("m-{}", ulid::Ulid::new().to_string().to_ascii_lowercase())
}

/// `POST /v1/sql` answers `200` with `--features sql` and `501 Not Implemented` without it; the
/// role checks are the same in both builds.
const SQL_OK: u16 = if cfg!(feature = "sql") { 200 } else { 501 };

/// File name of a live run. Looked up per request because `/v1/compact` replaces runs.
async fn live_run_file(addr: SocketAddr) -> String {
    let (status, resp) = send(addr, "GET", "/v1/runs", Some(ADMIN), None, true).await;
    assert_eq!(status, 200, "{resp}");
    let body = resp.split_once("\r\n\r\n").unwrap().1;
    let runs: Value = serde_json::from_str(body).unwrap();
    format!("{}.parquet", runs["runs"][0]["id"].as_str().expect("at least one live run"))
}

/// A request body that the route accepts with `200`.
fn matrix_body(method: &str, route: &str, fx: &Fixture) -> Option<String> {
    if method == "PUT" {
        return Some(matrix_rule(MATRIX_RULE).to_string());
    }
    if method != "POST" {
        return None;
    }
    let t = &fx.trace_id;
    let body = match route {
        "/v1/traces" => json!({"resourceSpans": []}),
        "/v1/ingest" => json!({"spans": [span_json(&ulid::Ulid::new().to_string(), fx.thread_id, "matrixbot")]}),
        "/v1/admin/retention" => json!({"retention_days": 36500}),
        "/v1/admin/delete" => json!({"trace_id": ulid::Ulid::new().to_string()}),
        "/v1/traces/diff" => json!({"trace_a": t, "trace_b": t}),
        "/v1/traces/variants" => json!({"reference_trace_id": t}),
        "/v1/annotations" => json!({"trace_id": t, "key": "matrix", "label": "ok"}),
        "/v1/export" => json!({"trace_ids": [t]}),
        "/mcp" => json!({"jsonrpc": "2.0", "id": 1, "method": "ping"}),
        "/v1/spans/filter" => json!({"agent": "matrixbot", "status": "ok", "window_start_ms": 0, "window_end_ms": i64::MAX, "top_k": 10}),
        "/v1/search" => json!({"q": "agent:matrixbot"}),
        "/v1/rules" => matrix_rule(&fresh_rule_name()),
        "/v1/rules/dry-run" => json!({"rule": matrix_rule("draft")}),
        "/v1/sql" => json!({"sql": "SELECT count(*) AS n FROM kura_spans"}),
        _ => json!({}),
    };
    Some(body.to_string())
}

async fn matrix_path(addr: SocketAddr, method: &str, route: &str, fx: &Fixture) -> String {
    let mut path = route.replace("{trace_id}", &fx.trace_id).replace("{thread_id}", fx.thread_id).replace("{span_id}", &fx.span_id).replace("{name}", MATRIX_RULE);
    if method == "DELETE" {
        // Each allowed `DELETE` removes its own throwaway rule, so the fixture rule survives.
        let name = fresh_rule_name();
        let (status, resp) = send(addr, "POST", "/v1/rules", Some(ADMIN), Some(&matrix_rule(&name).to_string()), true).await;
        assert_eq!(status, 201, "{resp}");
        path = route.replace("{name}", &name);
    }
    if path.contains("{run_file}") {
        path = path.replace("{run_file}", &live_run_file(addr).await);
    }
    match route {
        "/v1/search/count-by-agent" | "/v1/search/spans" => format!("{path}?q=agent:matrixbot"),
        "/v1/traces/{trace_id}/spans/{span_id}/field" => format!("{path}?field=attributes_json"),
        _ => path,
    }
}

fn check(cell: Cell, ok: u16, status: u16, ctx: &str) {
    match cell {
        A => assert_eq!(status, ok, "{ctx}: expected the allowed status"),
        U => assert_eq!(status, 401, "{ctx}"),
        F => assert_eq!(status, 403, "{ctx}"),
    }
}

async fn run_matrix(addr: SocketAddr, mode: &str) {
    let fx = seed(addr).await;
    for (method, route, ok, cells) in MATRIX {
        for (cell, token) in cells.iter().zip([None, Some(INGEST), Some(READ), Some(ANNOTATE), Some(RULES), Some(ADMIN)]) {
            let path = matrix_path(addr, method, route, &fx).await;
            let body = matrix_body(method, route, &fx);
            let (status, resp) = send(addr, method, &path, token, body.as_deref(), false).await;
            check(*cell, *ok, status, &format!("{mode}: {method} {path} token={token:?}\n{resp}"));
        }
        // An unknown token never gets past a protected route.
        let path = matrix_path(addr, method, route, &fx).await;
        let body = matrix_body(method, route, &fx);
        let (status, _) = send(addr, method, &path, Some("not-a-real-token"), body.as_deref(), false).await;
        check(if cells[0] == A { A } else { U }, *ok, status, &format!("{mode}: {method} {route} bad token"));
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
            MATRIX.iter().any(|(mm, pp, _, _)| mm == method && pp == path),
            "{method} {path} has no row in the auth_tests MATRIX"
        );
    }
    for (method, path, _, _) in MATRIX.iter() {
        assert!(inventory.iter().any(|(m, p)| m == method && p == path), "MATRIX row {method} {path} is not a router route");
    }
    for (method, path, _) in ROUTE_POLICY {
        assert!(inventory.iter().any(|(m, p)| m == method && p == path), "ROUTE_POLICY entry {method} {path} is not a router route");
    }
    // Each MATRIX row is exactly what `ROUTE_POLICY` plus `Role::covers` give, column by column.
    for (method, path, _, cells) in MATRIX {
        let needed = route_access(&Method::from_bytes(method.as_bytes()).unwrap(), path).unwrap().required_role();
        let roles = [None, Some(Role::Ingest), Some(Role::Read), Some(Role::Annotate), Some(Role::Rules), Some(Role::Admin)];
        for (cell, role) in cells.iter().zip(roles) {
            let want = match (needed, role) {
                (None, _) => A,
                (Some(_), None) => U,
                (Some(n), Some(r)) => if r.covers(n) { A } else { F },
            };
            assert_eq!(*cell, want, "MATRIX {method} {path} role={role:?} disagrees with ROUTE_POLICY");
        }
    }
}

/// `annotate` and `rules` each add one write power on top of `read` and never reach ingest or
/// admin; `admin` covers everything.
#[test]
fn role_covers_is_least_privilege() {
    use Role::{Admin, Annotate, Ingest, Read, Rules};
    let all = [Ingest, Read, Annotate, Rules, Admin];
    let allowed: &[(Role, &[Role])] = &[
        (Ingest, &[Ingest]),
        (Read, &[Read]),
        (Annotate, &[Read, Annotate]),
        (Rules, &[Read, Rules]),
        (Admin, &all),
    ];
    for (holder, can) in allowed {
        for needed in all {
            assert_eq!(holder.covers(needed), can.contains(&needed), "{holder:?} covering {needed:?}");
        }
    }
    let auth = Authenticator::new(&cli_tokens(), true).unwrap();
    assert_eq!(auth.identify(&bearer(ANNOTATE)).unwrap().role, Annotate);
    assert_eq!(&*auth.identify(&bearer(RULES)).unwrap().name, "rules");
    let err = auth.authorize(&bearer(ANNOTATE), Rules).unwrap_err();
    assert!(matches!(err, Denial::Forbidden { role: Annotate, needed: Rules, .. }), "{err:?}");
    let err = auth.authorize(&bearer(RULES), Admin).unwrap_err();
    assert_eq!(err.status(), 403);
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
    let (lo, lo_srv) = spawn(eng.clone(), Authenticator::new(&AuthConfig::default(), true).unwrap()).await;
    let fx = seed(lo).await;
    let (off, off_srv) = spawn(eng.clone(), Authenticator::new(&AuthConfig::default(), false).unwrap()).await;
    for (method, route, ok, cells) in MATRIX {
        let path = matrix_path(lo, method, route, &fx).await;
        let body = matrix_body(method, route, &fx);
        let (status, _) = send(off, method, &path, Some(ADMIN), body.as_deref(), false).await;
        check(if cells[0] == A { A } else { U }, *ok, status, &format!("off-loopback no tokens: {method} {route}"));
    }
    for (method, route, ok, _) in MATRIX {
        let path = matrix_path(lo, method, route, &fx).await;
        let body = matrix_body(method, route, &fx);
        let (status, resp) = send(lo, method, &path, None, body.as_deref(), false).await;
        check(A, *ok, status, &format!("loopback no tokens: {method} {route}\n{resp}"));
    }
    off_srv.abort();
    stop(eng, lo_srv).await;
}

#[tokio::test]
async fn listener_loopback_classification_uses_the_bound_address() {
    for (addr, want) in [
        ("127.0.0.1:9", true),
        ("127.0.0.2:9", true),
        ("[::1]:9", true),
        ("[::ffff:127.0.0.1]:9", true),
        ("0.0.0.0:9", false),
        ("[::]:9", false),
        ("192.168.1.10:9", false),
        ("10.0.0.1:9", false),
    ] {
        assert_eq!(listener_is_loopback(&addr.parse().unwrap()), want, "{addr}");
    }
    // A real listener on every interface is not loopback, so the server enforces tokens.
    for (bind, want) in [("127.0.0.1:0", true), ("0.0.0.0:0", false)] {
        let listener = tokio::net::TcpListener::bind(bind).await.unwrap();
        let is_loopback = listener_is_loopback(&listener.local_addr().unwrap());
        assert_eq!(is_loopback, want, "{bind}");
        let auth = Authenticator::new(&AuthConfig::default(), is_loopback).unwrap();
        assert_eq!(auth.enforcing(), !want, "{bind}: enforcement");
    }
}

#[tokio::test]
async fn unsupported_methods_get_405_and_head_follows_get() {
    let eng = engine().await;
    let (addr, srv) = spawn(eng.clone(), Authenticator::new(&cli_tokens(), false).unwrap()).await;
    for (method, path) in [("GET", "/v1/search"), ("POST", "/v1/stats"), ("DELETE", "/v1/annotations"), ("PUT", "/mcp")] {
        for token in [None, Some(READ), Some(ADMIN)] {
            let (status, resp) = send(addr, method, path, token, None, true).await;
            assert_eq!(status, 405, "{method} {path} token={token:?}: {resp}");
        }
    }
    assert_eq!(send(addr, "GET", "/v1/no-such-route", Some(ADMIN), None, true).await.0, 404);
    // axum answers HEAD on a GET route with the GET handler; the policy treats it as that GET.
    assert_eq!(send(addr, "HEAD", "/v1/stats", Some(READ), None, false).await.0, 200);
    assert_eq!(send(addr, "HEAD", "/v1/stats", Some(INGEST), None, false).await.0, 403);
    assert_eq!(send(addr, "HEAD", "/v1/stats", None, None, false).await.0, 401);
    assert_eq!(send(addr, "HEAD", "/v1/healthz", None, None, false).await.0, 200);
    stop(eng, srv).await;

    // The middleware backstop gives the same answer if axum ever lets such a request through.
    let resp = crate::auth::method_not_allowed("/v1/stats").unwrap();
    assert_eq!(resp.status(), 405);
    assert_eq!(resp.headers()[header::ALLOW], "GET,HEAD");
    assert!(crate::auth::method_not_allowed("/v1/never-registered").is_none());
}

#[tokio::test]
async fn duplicate_authorization_headers_are_rejected() {
    let mut two = bearer(READ);
    two.append(header::AUTHORIZATION, HeaderValue::from_str(&format!("Bearer {ADMIN}")).unwrap());
    let auth = Authenticator::new(&cli_tokens(), true).unwrap();
    assert_eq!(auth.identify(&two).unwrap_err(), Denial::DuplicateAuthorization);
    assert!(crate::auth::bearer_token(&two).is_none());

    let eng = engine().await;
    let (addr, srv) = spawn(eng.clone(), auth).await;
    for (first, second) in [(READ, READ), (READ, ADMIN), ("bogus", ADMIN)] {
        let req = format!(
            "GET /v1/stats HTTP/1.1\r\nHost: {addr}\r\nAuthorization: Bearer {first}\r\nAuthorization: Bearer {second}\r\nConnection: close\r\n\r\n"
        );
        let (status, resp) = send_raw(addr, &req, true).await;
        assert_eq!(status, 401, "{resp}");
        assert!(resp.contains("exactly one Authorization header"), "{resp}");
    }
    stop(eng, srv).await;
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
    assert!(Authenticator::validate(&empty).is_err(), "main checks this before opening the engine");
    let spaced = AuthConfig { read_token: Some("has space".into()), ..AuthConfig::default() };
    assert!(Authenticator::new(&spaced, true).is_err());
    let same = AuthConfig { read_token: Some(READ.into()), admin_token: Some(READ.into()), ..AuthConfig::default() };
    assert!(Authenticator::new(&same, true).is_err(), "one secret cannot hold two roles");
    assert!(Authenticator::validate(&cli_tokens()).is_ok());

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
        assert!(Authenticator::validate(&cfg).is_err(), "validate should reject {bad}");
    }
    let missing = AuthConfig { tokens_file: Some(dir.path().join("absent.json")), ..AuthConfig::default() };
    assert!(Authenticator::new(&missing, true).is_err());
    assert!(Authenticator::validate(&missing).is_err());
}

#[test]
fn tokens_file_errors_never_echo_values() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("t.json");
    let leaky = [
        // A secret pasted into `role` (serde would quote it as an unknown variant).
        r#"{"tokens": [{"name": "a", "role": "LEAKED-SECRET-1", "token": "x1"}]}"#,
        // A secret pasted into `name` with characters names may not contain.
        r#"{"tokens": [{"name": "LEAKED SECRET 2", "role": "read", "token": "x1"}]}"#,
        // A secret used as an unknown field name.
        r#"{"tokens": [{"name": "a", "role": "read", "token": "x1", "LEAKED-SECRET-3": 1}]}"#,
        // A secret pasted into `name` with valid characters, paired with an empty `token`.
        r#"{"tokens": [{"name": "LEAKED-SECRET-5", "role": "read", "token": ""}]}"#,
        // A secret pasted into `name` twice (duplicate name check must use positions, not names).
        r#"{"tokens": [{"name": "LEAKED-SECRET-6", "role": "read", "token": "x1"}, {"name": "LEAKED-SECRET-6", "role": "read", "token": "x2"}]}"#,
        // Syntax error right after a secret value.
        r#"{"tokens": [{"name": "a", "role": "read", "token": "LEAKED-SECRET-4" "#,
    ];
    for body in leaky {
        std::fs::write(&path, body).unwrap();
        let cfg = AuthConfig { tokens_file: Some(path.clone()), ..AuthConfig::default() };
        let msg = Authenticator::new(&cfg, true).err().expect("must be rejected").to_string();
        assert!(!msg.contains("LEAKED"), "error echoed a value: {msg}");
        assert!(msg.contains("line") || msg.contains("tokens[0]"), "error should say where: {msg}");
    }
    std::fs::write(&path, vec![b' '; 1024 * 1024 + 1]).unwrap();
    let cfg = AuthConfig { tokens_file: Some(path.clone()), ..AuthConfig::default() };
    let msg = Authenticator::new(&cfg, true).err().expect("oversized file").to_string();
    assert!(msg.contains("larger than"), "{msg}");
}

#[tokio::test]
async fn duckdb_http_sql_carries_auth_placeholder_only_when_enforced() {
    let eng = engine().await;
    let (addr, srv) = spawn(eng.clone(), Authenticator::new(&cli_tokens(), true).unwrap()).await;
    let (status, resp) = send(addr, "GET", "/v1/duckdb/view.sql?source=http", Some(READ), None, true).await;
    assert_eq!(status, 200, "{resp}");
    assert!(resp.contains("CREATE OR REPLACE SECRET kura_http_auth"), "{resp}");
    assert!(resp.contains("'Authorization': 'Bearer <KURA_READ_TOKEN>'"), "{resp}");
    assert!(resp.contains(&format!("SCOPE 'http://{addr}/'")), "{resp}");
    assert!(!resp.contains(READ), "never echo the caller's real token");
    // A sub-path proxy keeps the trailing `/`, so `/kura/` never prefix-matches `/kura-other/`.
    let proxied = "/v1/duckdb/view.sql?source=http&base_url=https://proxy.example.com/kura";
    let (_, resp) = send(addr, "GET", proxied, Some(READ), None, true).await;
    assert!(resp.contains("SCOPE 'https://proxy.example.com/kura/'"), "{resp}");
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
async fn mcp_read_tools_need_read_and_writes_need_annotate_rules_or_admin() {
    let eng = engine().await;
    let (addr, srv) = spawn(eng.clone(), Authenticator::new(&cli_tokens(), true).unwrap()).await;
    let call = |name: &str, args: Value| json!({"jsonrpc": "2.0", "id": 7, "method": "tools/call", "params": {"name": name, "arguments": args}}).to_string();
    let mut read_tools = vec![
        ("kura_stats", json!({})),
        ("kura_search", json!({"q": "agent:x"})),
        ("kura_aggregate", json!({})),
        ("kura_query_traces", json!({})),
        ("kura_query_threads", json!({})),
        ("kura_get_trace", json!({"trace_id": "01JEZ0000000000000000000AA"})),
        ("kura_get_thread", json!({"thread_id": "th-x"})),
        ("kura_diff_traces", json!({"trace_a": "01JEZ0000000000000000000AA", "trace_b": "01JEZ0000000000000000000AB"})),
        ("kura_trace_variants", json!({"sequence_by": "name", "collapse_repeats": true})),
        ("kura_duckdb_view_sql", json!({})),
        ("kura_list_rules", json!({})),
        ("kura_dry_run_rule", json!({"rule": matrix_rule("draft")})),
    ];
    if cfg!(feature = "sql") {
        read_tools.push(("kura_sql", json!({"sql": "SELECT count(*) FROM kura_spans"})));
    }
    for (tool, args) in &read_tools {
        let body = call(tool, args.clone());
        assert_eq!(send(addr, "POST", "/mcp", None, Some(&body), false).await.0, 401, "{tool}");
        assert_eq!(send(addr, "POST", "/mcp", Some(INGEST), Some(&body), false).await.0, 403, "{tool}");
        for token in [READ, ANNOTATE, RULES] {
            let (status, resp) = send(addr, "POST", "/mcp", Some(token), Some(&body), true).await;
            assert_eq!(status, 200, "{tool} token={token}: {resp}");
            assert!(!resp.contains("forbidden"), "{tool} must work with token {token}: {resp}");
        }
    }
    let forbidden = |resp: &str| resp.contains("\"isError\":true") && resp.contains("forbidden");
    let annotate = call("kura_annotate", json!({"thread_id": "th-x", "key": "triage", "label": "x"}));
    for token in [READ, RULES] {
        let (_, resp) = send(addr, "POST", "/mcp", Some(token), Some(&annotate), true).await;
        assert!(forbidden(&resp), "kura_annotate token={token}: {resp}");
    }
    for token in [ANNOTATE, ADMIN] {
        let (_, resp) = send(addr, "POST", "/mcp", Some(token), Some(&annotate), true).await;
        assert!(resp.contains("\"isError\":false"), "kura_annotate token={token}: {resp}");
    }
    for allowed in [RULES, ADMIN] {
        for (tool, args) in [
            ("kura_save_rule", json!({"rule": matrix_rule("mcp-rule")})),
            ("kura_backfill_rule", json!({"name": "mcp-rule"})),
            ("kura_delete_rule", json!({"name": "mcp-rule"})),
        ] {
            let body = call(tool, args);
            for denied in [READ, ANNOTATE] {
                let (_, resp) = send(addr, "POST", "/mcp", Some(denied), Some(&body), true).await;
                assert!(forbidden(&resp), "{tool} token={denied}: {resp}");
            }
            let (_, resp) = send(addr, "POST", "/mcp", Some(allowed), Some(&body), true).await;
            assert!(resp.contains("\"isError\":false"), "{tool} token={allowed}: {resp}");
        }
    }
    stop(eng, srv).await;
}

#[tokio::test]
async fn mcp_json_rpc_batch_arrays_are_rejected_without_running_any_call() {
    let eng = engine().await;
    let (addr, srv) = spawn(eng.clone(), Authenticator::new(&cli_tokens(), true).unwrap()).await;
    let annotate = json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "kura_annotate", "arguments": {"thread_id": "th-batch", "key": "batch", "label": "x"}}});
    let batch = json!([annotate, {"jsonrpc": "2.0", "id": 2, "method": "ping"}]).to_string();
    for token in [READ, ADMIN] {
        let (status, resp) = send(addr, "POST", "/mcp", Some(token), Some(&batch), true).await;
        assert_eq!(status, 200, "{resp}");
        assert!(resp.contains("-32600"), "batch must get Invalid Request: {resp}");
        assert!(!resp.contains("isError"), "no tool may run from a batch: {resp}");
    }
    let (_, listed) = send(addr, "GET", "/v1/annotations?thread_id=th-batch", Some(READ), None, true).await;
    assert!(!listed.contains("\"key\":\"batch\""), "a batched annotate must not be written: {listed}");
    stop(eng, srv).await;
}

#[tokio::test]
async fn annotate_role_cannot_write_reserved_rule_verdict_namespace() {
    let eng = engine().await;
    let (addr, srv) = spawn(eng.clone(), Authenticator::new(&cli_tokens(), true).unwrap()).await;
    let bad_payloads = [
        json!({"thread_id": "th-r", "key": "rule:no-email", "label": "pass"}).to_string(),
        json!({"thread_id": "th-r", "key": " RULE:Mixed ", "label": "pass"}).to_string(),
        json!({"thread_id": "th-r", "key": "quality", "source": "kura-rule", "label": "pass"}).to_string(),
        json!({"thread_id": "th-r", "key": "quality", "source": " Kura-Rule ", "label": "pass"}).to_string(),
        json!([
            {"thread_id": "th-r", "key": "quality", "label": "ok"},
            {"thread_id": "th-r", "key": "rule:sneaky", "label": "pass"}
        ])
        .to_string(),
    ];
    for body in &bad_payloads {
        let (status, resp) = send(addr, "POST", "/v1/annotations", Some(ANNOTATE), Some(body), true).await;
        assert_eq!(status, 403, "annotate must be refused for {body}: {resp}");
    }
    let mcp_bad = [
        json!({"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "kura_annotate", "arguments": {"thread_id": "th-r", "key": "rule:no-email", "label": "pass"}}}).to_string(),
        json!({"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "kura_annotate", "arguments": {"thread_id": "th-r", "key": "quality", "source": "kura-rule", "label": "pass"}}}).to_string(),
    ];
    for body in &mcp_bad {
        let (status, resp) = send(addr, "POST", "/mcp", Some(ANNOTATE), Some(body), true).await;
        assert_eq!(status, 200, "{resp}");
        assert!(resp.contains("\"isError\":true") && resp.contains("forbidden"), "mcp annotate must refuse {body}: {resp}");
    }
    // Normal keys (including multibyte UTF-8) still work for `annotate`, and `admin` still has full access.
    let utf8_ok = json!({"thread_id": "th-r", "key": "🎉-quality", "source": "kitaru:eval", "label": "pass"}).to_string();
    assert_eq!(send(addr, "POST", "/v1/annotations", Some(ANNOTATE), Some(&utf8_ok), true).await.0, 200);
    let admin_rule = json!({"thread_id": "th-r", "key": "rule:override", "source": "kura-rule", "label": "pass"}).to_string();
    assert_eq!(send(addr, "POST", "/v1/annotations", Some(ADMIN), Some(&admin_rule), true).await.0, 200);
    stop(eng, srv).await;
}
