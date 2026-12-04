//! Thin HTTP server shell (`axum`) over [`Kura`].
//! Streams trace and thread responses as NDJSON so 200 MB traces never buffer a second
//! giant JSON string copy in RAM.

use std::collections::VecDeque;
use std::convert::Infallible;
use std::future::IntoFuture;
use std::sync::Arc;
use std::time::Duration;

use axum::body::{Body, Bytes};
use axum::extract::{DefaultBodyLimit, Path, Query, State};
use axum::http::{header, HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{Html, IntoResponse, Response};
use axum::{Extension, Json, Router};
use futures::{stream, StreamExt as _};
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceResponse;
use prost::Message;
use serde::Deserialize;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::changes::ChangesRequest;
use crate::variants::TraceVariantsRequest;
use crate::paged_search::PagedSearchRequest;
use crate::auth::{with_duckdb_auth, AuthConfig, Authenticator, Caller, RouteTable, TokenGrant};
use crate::engine::{Kura, TailItem, TailSubscription};
use crate::http_util::parse_byte_range;
use crate::mcp::{handle_rpc_value_with_access, McpAccess};
use crate::model::{
    AggregateRequest, AnnotationInput, DeleteRequest, ExportRequest, KuraError, MetadataFilter,
    RetentionRequest, Span, SpanDetailWireOut, TailGapEvent, TailSpanEvent,
    ThreadId, ThreadPatternQuery, TraceDiffRequest, TraceId, TracePatternQuery, TraceSpan,
    TraceSpanWireOut,
};
use crate::wire::{
    decode_json_batch, decode_otlp_json, decode_otlp_protobuf, decompress_http_body,
};

pub(crate) const MAX_HTTP_BODY_BYTES: usize = 256 * 1024 * 1024;
const MAX_CONCURRENT_TAIL_SUBSCRIBERS: usize = 64;
/// How often an idle `/v1/tail` stream re-checks that its token is still valid.
const TAIL_TOKEN_RECHECK: Duration = Duration::from_secs(1);
const EMBEDDED_UI_HTML: &str = include_str!("ui.html");

#[derive(Clone)]
pub(crate) struct ServerState {
    pub(crate) engine: Arc<Kura>,
    ingest_sem: Arc<Semaphore>,
    tail_sem: Arc<Semaphore>,
}

pub(crate) fn map_err(e: KuraError) -> Response {
    match e {
        KuraError::InvalidInput(msg) => (StatusCode::BAD_REQUEST, msg).into_response(),
        KuraError::ReadOnly(msg) => (StatusCode::METHOD_NOT_ALLOWED, msg).into_response(),
        KuraError::StorageUnavailable(msg) => {
            (StatusCode::SERVICE_UNAVAILABLE, msg).into_response()
        }
        KuraError::ManifestConflict(msg) => (StatusCode::CONFLICT, msg).into_response(),
        KuraError::RateLimited(msg) => (
            StatusCode::TOO_MANY_REQUESTS,
            [(header::RETRY_AFTER, "1")],
            msg,
        )
            .into_response(),
        KuraError::QueryTimeout(msg) => (StatusCode::GATEWAY_TIMEOUT, msg).into_response(),
        KuraError::CorruptData(msg) | KuraError::Internal(msg) => {
            (StatusCode::INTERNAL_SERVER_ERROR, msg).into_response()
        }
    }
}

/// On ingest endpoints, map `ManifestConflict` to `503 Service Unavailable` so OpenTelemetry
/// SDKs and retry-capable clients retry transient failovers instead of dropping spans on `409`.
fn map_ingest_err(e: KuraError) -> Response {
    match e {
        KuraError::ManifestConflict(msg) => (StatusCode::SERVICE_UNAVAILABLE, msg).into_response(),
        other => map_err(other),
    }
}

fn stream_spans_ndjson(spans: Vec<TraceSpan>) -> Response {
    let iter = spans.into_iter().map(|span| {
        let mut line = serde_json::to_vec(&TraceSpanWireOut::from(span)).unwrap_or_default();
        line.push(b'\n');
        Ok::<Bytes, std::io::Error>(Bytes::from(line))
    });
    let body = Body::from_stream(stream::iter(iter));
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/x-ndjson")],
        body,
    )
        .into_response()
}

fn stream_full_spans_ndjson(spans: Vec<Span>) -> Response {
    let iter = spans.into_iter().map(|span| {
        let mut line = serde_json::to_vec(&SpanDetailWireOut::from(span)).unwrap_or_default();
        line.push(b'\n');
        Ok::<Bytes, std::io::Error>(Bytes::from(line))
    });
    let body = Body::from_stream(stream::iter(iter));
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/x-ndjson")],
        body,
    )
        .into_response()
}

pub fn router(engine: Arc<Kura>) -> Router {
    router_with_loopback(engine, true)
}

/// Router that enforces only the engine's `admin_token` (if any); used by tests and embedders.
pub fn router_with_loopback(engine: Arc<Kura>, is_loopback: bool) -> Router {
    let cfg = AuthConfig { admin_token: engine.admin_token().map(str::to_owned), ..AuthConfig::default() };
    let auth = Authenticator::new(&cfg, is_loopback).expect("engine admin token must be a valid bearer token");
    router_with_auth(engine, auth)
}

pub fn router_with_auth(engine: Arc<Kura>, auth: Arc<Authenticator>) -> Router {
    let ingest_sem = Arc::new(Semaphore::new(engine.max_concurrent_ingests()));
    let tail_sem = Arc::new(Semaphore::new(MAX_CONCURRENT_TAIL_SUBSCRIBERS));
    let state = ServerState { engine, ingest_sem, tail_sem };
    route_table().into_router(auth).layer(DefaultBodyLimit::max(MAX_HTTP_BODY_BYTES)).with_state(state)
}

/// Every HTTP route. Each needs a matching `auth::ROUTE_POLICY` entry (enforced by tests).
pub(crate) fn route_table() -> RouteTable<ServerState> {
    crate::rules_http::add_routes(RouteTable::default())
        .get("/", handle_ui)
        .get("/metrics", handle_metrics)
        .get("/v1/healthz", handle_healthz)
        .get("/v1/readyz", handle_readyz)
        .get("/v1/stats", handle_stats)
        .post("/v1/traces", handle_otlp_traces)
        .post("/v1/ingest", handle_ingest)
        .post("/v1/compact", handle_compact)
        .post("/v1/admin/gc", handle_admin_gc)
        .post("/v1/admin/retention", handle_admin_retention)
        .post("/v1/admin/delete", handle_admin_delete)
        .get("/v1/threads", handle_list_threads)
        .post("/v1/threads/query", handle_query_threads)
        .post("/v1/traces/query", handle_query_traces)
        .post("/v1/traces/diff", handle_diff_traces)
        .post("/v1/traces/variants", handle_trace_variants)
        .get("/v1/annotations", handle_list_annotations)
        .post("/v1/annotations", handle_add_annotations)
        .get("/v1/annotations.parquet", handle_annotations_parquet)
        .head("/v1/annotations.parquet", handle_head_annotations_parquet)
        .post("/v1/aggregate", handle_aggregate)
        .post("/v1/export", handle_export)
        .post("/mcp", handle_mcp_rpc)
        .get("/v1/runs", handle_list_runs)
        .get("/v1/runs/{run_file}", handle_get_run_range)
        .head("/v1/runs/{run_file}", handle_head_run_range)
        .get("/v1/duckdb/view.sql", handle_duckdb_view_sql)
        .get("/v1/traces/{trace_id}", handle_get_trace)
        .get("/v1/traces/{trace_id}/spans/{span_id}/field", handle_get_span_field)
        .get("/v1/threads/{thread_id}", handle_get_thread)
        .post("/v1/spans/filter", handle_filter)
        .post("/v1/search", handle_complex_search)
        .get("/v1/tail", handle_tail_sse)
        .get("/v1/changes", handle_changes)
        .get("/v1/search/count-by-agent", handle_fts_count)
        .get("/v1/search/spans", handle_fts_search_spans)
        .post("/v1/sql", crate::sql_http::handle_sql)
}

async fn handle_ui() -> Html<&'static str> {
    Html(EMBEDDED_UI_HTML)
}

async fn handle_metrics(State(state): State<ServerState>) -> Response {
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        state.engine.render_metrics().await,
    )
        .into_response()
}

async fn handle_admin_gc(
    State(state): State<ServerState>,
) -> std::result::Result<impl IntoResponse, Response> {
    let report = state.engine.gc_and_retention().await.map_err(map_err)?;
    Ok(Json(report))
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}

pub async fn serve(engine: Arc<Kura>, listen_addr: &str, auth_cfg: AuthConfig) -> std::io::Result<()> {
    let prepared = Authenticator::prepare(&auth_cfg)?;
    serve_with_prepared_auth(engine, listen_addr, prepared).await
}

pub async fn serve_with_prepared_auth(
    engine: Arc<Kura>,
    listen_addr: &str,
    prepared: crate::auth::PreparedAuth,
) -> std::io::Result<()> {
    let listener = tokio::net::TcpListener::bind(listen_addr).await?;
    let is_loopback = listener.local_addr().is_ok_and(|a| crate::auth::listener_is_loopback(&a));
    let auth = prepared.into_authenticator(is_loopback);
    crate::auth::log_startup(&auth, listen_addr, engine.is_read_only(), is_loopback);
    let eng_for_sig = engine.clone();
    let eng_for_shutdown = engine.clone();
    let (drain_tx, drain_rx) = tokio::sync::oneshot::channel::<()>();
    let srv_fut = axum::serve(listener, router_with_auth(engine, auth))
        .with_graceful_shutdown(async move {
            shutdown_signal().await;
            eng_for_sig.begin_shutdown();
            let _ = drain_tx.send(());
        })
        .into_future();
    tokio::pin!(srv_fut);

    // Enforce a 10-second graceful drain deadline after SIGTERM so a stalled/half-open SSE peer
    // can never block `Kura::shutdown()` from draining background workers and exiting cleanly.
    let serve_res = tokio::select! {
        res = &mut srv_fut => res,
        _ = async {
            let _ = drain_rx.await;
            tokio::time::sleep(Duration::from_secs(10)).await;
        } => {
            tracing::warn!("HTTP graceful drain deadline (10s) reached; closing remaining idle/stalled sockets");
            Ok(())
        }
    };
    eng_for_shutdown.shutdown().await;
    serve_res
}

async fn handle_healthz() -> Json<serde_json::Value> {
    Json(serde_json::json!({"status": "ok"}))
}

/// Zero I/O: a fenced flag and the pinned generation (never `stats()`, which may read sidecars).
async fn handle_readyz(State(state): State<ServerState>) -> Response {
    let generation = state.engine.generation();
    if state.engine.is_fenced_out() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({"status": "fenced_out", "generation": generation})),
        )
            .into_response();
    }
    (
        StatusCode::OK,
        Json(serde_json::json!({"status": "ready", "generation": generation})),
    )
        .into_response()
}

async fn handle_stats(State(state): State<ServerState>) -> impl IntoResponse {
    Json(state.engine.stats().await)
}

async fn handle_otlp_traces(
    State(state): State<ServerState>,
    headers: HeaderMap,
    body: Bytes,
) -> std::result::Result<Response, Response> {
    let permit = state
        .ingest_sem
        .clone()
        .acquire_owned()
        .await
        .map_err(|_| (StatusCode::SERVICE_UNAVAILABLE, "ingest semaphore closed".to_string()).into_response())?;
    let ct = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/json")
        .to_string();
    let ce = headers
        .get(header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let is_proto = ct.contains("protobuf") || ct.contains("octet-stream");
    let batch = tokio::task::spawn_blocking(move || {
        let decoded_body = decompress_http_body(&body, ce.as_deref(), MAX_HTTP_BODY_BYTES)?;
        if is_proto {
            decode_otlp_protobuf(&decoded_body)
        } else {
            decode_otlp_json(&decoded_body)
        }
    })
    .await
    .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, format!("decode join: {e}")).into_response())?
    .map_err(map_ingest_err)?;

    let receipt = state
        .engine
        .ingest_with_permit(batch, Some(permit))
        .await
        .map_err(map_ingest_err)?;
    if is_proto {
        let mut resp_headers = HeaderMap::new();
        resp_headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/x-protobuf"),
        );
        if let Ok(v) = HeaderValue::from_str(&receipt.run_id) {
            resp_headers.insert(HeaderName::from_static("x-kura-run-id"), v);
        }
        if let Ok(v) = HeaderValue::from_str(&receipt.spans_accepted.to_string()) {
            resp_headers.insert(HeaderName::from_static("x-kura-spans-accepted"), v);
        }
        let body = ExportTraceServiceResponse::default().encode_to_vec();
        return Ok((StatusCode::OK, resp_headers, body).into_response());
    }
    Ok(Json(receipt).into_response())
}

async fn handle_ingest(
    State(state): State<ServerState>,
    headers: HeaderMap,
    body: Bytes,
) -> std::result::Result<impl IntoResponse, Response> {
    let permit = state
        .ingest_sem
        .clone()
        .acquire_owned()
        .await
        .map_err(|_| (StatusCode::SERVICE_UNAVAILABLE, "ingest semaphore closed".to_string()).into_response())?;
    let ce = headers
        .get(header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let batch = tokio::task::spawn_blocking(move || {
        let decoded_body = decompress_http_body(&body, ce.as_deref(), MAX_HTTP_BODY_BYTES)?;
        decode_json_batch(&decoded_body)
    })
    .await
    .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, format!("decode join: {e}")).into_response())?
    .map_err(map_ingest_err)?;

    let receipt = state
        .engine
        .ingest_with_permit(batch, Some(permit))
        .await
        .map_err(map_ingest_err)?;
    Ok(Json(receipt))
}

async fn handle_compact(
    State(state): State<ServerState>,
) -> std::result::Result<impl IntoResponse, Response> {
    let report = state.engine.compact_all().await.map_err(map_err)?;
    Ok(Json(report))
}

#[derive(Deserialize, Default)]
struct DetailParams {
    #[serde(default)]
    detail: bool,
}

#[derive(Deserialize, Default)]
struct ListThreadsParams {
    #[serde(default = "default_list_limit")]
    limit: usize,
    #[serde(default)]
    agent: Option<String>,
    #[serde(default)]
    status: Option<String>,
}

fn default_list_limit() -> usize {
    50
}

async fn handle_list_threads(
    State(state): State<ServerState>,
    Query(params): Query<ListThreadsParams>,
) -> std::result::Result<impl IntoResponse, Response> {
    let rows = state
        .engine
        .list_threads(
            params.limit,
            params.agent.as_deref(),
            params.status.as_deref(),
        )
        .await
        .map_err(map_err)?;
    Ok(Json(rows))
}

async fn handle_get_trace(
    State(state): State<ServerState>,
    Path(trace_id_str): Path<String>,
    Query(params): Query<DetailParams>,
) -> std::result::Result<Response, Response> {
    let tid = TraceId::parse(&trace_id_str).map_err(map_err)?;
    if params.detail {
        let spans = state.engine.query_trace_detail(tid).await.map_err(map_err)?;
        return Ok(stream_full_spans_ndjson(spans));
    }
    let spans = state.engine.query_trace(tid).await.map_err(map_err)?;
    Ok(stream_spans_ndjson(spans))
}

/// One byte range of one text field of one span (`span_field.rs`).
async fn handle_get_span_field(
    State(state): State<ServerState>,
    Path((trace_id, span_id)): Path<(String, String)>,
    Query(params): Query<crate::span_field::FieldParams>,
) -> std::result::Result<Response, Response> {
    let body = crate::span_field::http(&state.engine, trace_id, span_id, params).await.map_err(map_err)?;
    Ok(([(header::CONTENT_TYPE, "application/json")], body).into_response())
}

async fn handle_get_thread(
    State(state): State<ServerState>,
    Path(thread_id_str): Path<String>,
    Query(params): Query<DetailParams>,
) -> std::result::Result<Response, Response> {
    let th = ThreadId(thread_id_str);
    if params.detail {
        let spans = state.engine.query_thread_detail(&th).await.map_err(map_err)?;
        return Ok(stream_full_spans_ndjson(spans));
    }
    let spans = state.engine.query_thread(&th).await.map_err(map_err)?;
    Ok(stream_spans_ndjson(spans))
}

async fn handle_filter(
    State(state): State<ServerState>,
    Json(filter): Json<MetadataFilter>,
) -> std::result::Result<impl IntoResponse, Response> {
    let rows = state.engine.query_filter(&filter).await.map_err(map_err)?;
    Ok(Json(rows))
}

#[derive(Deserialize)]
struct SearchParams {
    q: String,
    #[serde(default = "default_list_limit")]
    limit: usize,
}

async fn handle_fts_count(
    State(state): State<ServerState>,
    Query(params): Query<SearchParams>,
) -> std::result::Result<impl IntoResponse, Response> {
    let counts = state
        .engine
        .query_fts_count_by_agent(&params.q)
        .await
        .map_err(map_err)?;
    Ok(Json(counts))
}

async fn handle_complex_search(
    State(state): State<ServerState>,
    Json(req): Json<PagedSearchRequest>,
) -> std::result::Result<impl IntoResponse, Response> {
    let resp = state.engine.search_paged(&req).await.map_err(map_err)?;
    Ok(Json(resp))
}

async fn handle_changes(
    State(state): State<ServerState>,
    Query(req): Query<ChangesRequest>,
) -> std::result::Result<impl IntoResponse, Response> {
    Ok(Json(state.engine.changes(&req).await.map_err(map_err)?))
}

async fn handle_aggregate(
    State(state): State<ServerState>,
    Json(req): Json<AggregateRequest>,
) -> std::result::Result<impl IntoResponse, Response> {
    let resp = state.engine.aggregate(&req).await.map_err(map_err)?;
    Ok(Json(resp))
}

async fn handle_fts_search_spans(
    State(state): State<ServerState>,
    Query(params): Query<SearchParams>,
) -> std::result::Result<impl IntoResponse, Response> {
    let resp = state
        .engine
        .search_spans(&params.q, params.limit)
        .await
        .map_err(map_err)?;
    Ok(Json(resp))
}

async fn handle_list_runs(State(state): State<ServerState>) -> impl IntoResponse {
    Json(state.engine.live_runs_info())
}

#[derive(Deserialize, Default)]
struct DuckDbViewParams {
    #[serde(default)]
    source: Option<String>,
    #[serde(default)]
    base_url: Option<String>,
    #[serde(default)]
    view: Option<String>,
}

async fn handle_duckdb_view_sql(
    State(state): State<ServerState>,
    Extension(caller): Extension<Caller>,
    headers: HeaderMap,
    Query(params): Query<DuckDbViewParams>,
) -> std::result::Result<Response, Response> {
    let source = params.source.as_deref().unwrap_or("http");
    let view = params.view.as_deref().unwrap_or("kura_spans");
    let base_url = params.base_url.unwrap_or_else(|| {
        let host = headers
            .get(header::HOST)
            .and_then(|v| v.to_str().ok())
            .unwrap_or("127.0.0.1:18095");
        format!("http://{host}")
    });
    let sql = state
        .engine
        .duckdb_view_sql(source, &base_url, view).await
        .map_err(map_err)?;
    let sql = with_duckdb_auth(sql, source, &base_url, caller.auth_enforced);
    Ok((
        StatusCode::OK,
        [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
        sql,
    )
        .into_response())
}

fn strip_run_extension(run_file: &str) -> Option<&str> {
    let id = run_file
        .strip_suffix(".parquet")
        .or_else(|| run_file.strip_suffix(".krun"))
        .unwrap_or(run_file);
    if id.is_empty() || id.contains('/') || id.contains('\\') || id.contains("..") {
        None
    } else {
        Some(id)
    }
}

fn run_common_headers(run_id: &str, content_len: u64) -> HeaderMap {
    let mut h = HeaderMap::new();
    h.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/vnd.apache.parquet"),
    );
    h.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    h.insert(
        header::CACHE_CONTROL,
        HeaderValue::from_static("private, no-store"),
    );
    if let Ok(v) = HeaderValue::from_str(&format!("\"{run_id}\"")) {
        h.insert(header::ETAG, v);
    }
    if let Ok(v) = HeaderValue::from_str(&content_len.to_string()) {
        h.insert(header::CONTENT_LENGTH, v);
    }
    h
}

async fn handle_head_run_range(
    State(state): State<ServerState>,
    Path(run_file): Path<String>,
) -> std::result::Result<Response, Response> {
    let Some(run_id) = strip_run_extension(&run_file) else {
        return Err((StatusCode::BAD_REQUEST, "invalid run path".to_string()).into_response());
    };
    let Some(total) = state.engine.run_object_size(run_id) else {
        return Err((StatusCode::NOT_FOUND, format!("run '{run_id}' not found")).into_response());
    };
    let headers = run_common_headers(run_id, total);
    Ok((StatusCode::OK, headers, Body::empty()).into_response())
}

async fn handle_get_run_range(
    State(state): State<ServerState>,
    Path(run_file): Path<String>,
    req_headers: HeaderMap,
) -> std::result::Result<Response, Response> {
    let Some(run_id) = strip_run_extension(&run_file) else {
        return Err((StatusCode::BAD_REQUEST, "invalid run path".to_string()).into_response());
    };
    let Some(total) = state.engine.run_object_size(run_id) else {
        return Err((StatusCode::NOT_FOUND, format!("run '{run_id}' not found")).into_response());
    };

    let expected_etag = format!("\"{run_id}\"");
    let if_range_matches = match req_headers.get(header::IF_RANGE) {
        None => true,
        Some(v) => v.to_str().ok().map(str::trim) == Some(expected_etag.as_str()),
    };

    if if_range_matches {
        if let Some(range_hdr) = req_headers.get(header::RANGE).and_then(|v| v.to_str().ok()) {
            let Ok((start, end)) = parse_byte_range(range_hdr, total) else {
                let mut h = HeaderMap::new();
                if let Ok(v) = HeaderValue::from_str(&format!("bytes */{total}")) {
                    h.insert(header::CONTENT_RANGE, v);
                }
                return Ok((StatusCode::RANGE_NOT_SATISFIABLE, h, Body::empty()).into_response());
            };
            let len = end - start + 1;
            let Some((bytes, total_sz)) = state
                .engine
                .read_run_range(run_id, start, len)
                .await
                .map_err(map_err)?
            else {
                return Err((StatusCode::NOT_FOUND, format!("run '{run_id}' not found")).into_response());
            };
            let mut h = run_common_headers(run_id, bytes.len() as u64);
            if let Ok(v) = HeaderValue::from_str(&format!("bytes {start}-{end}/{total_sz}")) {
                h.insert(header::CONTENT_RANGE, v);
            }
            return Ok((StatusCode::PARTIAL_CONTENT, h, bytes).into_response());
        }
    }

    let Some((bytes, _)) = state
        .engine
        .read_run_range(run_id, 0, total)
        .await
        .map_err(map_err)?
    else {
        return Err((StatusCode::NOT_FOUND, format!("run '{run_id}' not found")).into_response());
    };
    let h = run_common_headers(run_id, bytes.len() as u64);
    Ok((StatusCode::OK, h, bytes).into_response())
}

// ===========================================================================
// Wave 5A / 5B / 5C / Wave 7 HTTP handlers
// ===========================================================================

async fn handle_query_traces(
    State(state): State<ServerState>,
    Json(req): Json<TracePatternQuery>,
) -> std::result::Result<impl IntoResponse, Response> {
    let resp = state.engine.query_traces(&req).await.map_err(map_err)?;
    Ok(Json(resp))
}

async fn handle_query_threads(
    State(state): State<ServerState>,
    Json(req): Json<ThreadPatternQuery>,
) -> std::result::Result<impl IntoResponse, Response> {
    let resp = state.engine.query_threads(&req).await.map_err(map_err)?;
    Ok(Json(resp))
}

async fn handle_trace_variants(
    State(state): State<ServerState>,
    body: std::result::Result<Json<TraceVariantsRequest>, axum::extract::rejection::JsonRejection>,
) -> std::result::Result<impl IntoResponse, Response> {
    let Json(req) = body.map_err(|e| map_err(KuraError::InvalidInput(e.body_text())))?;
    Ok(Json(state.engine.trace_variants(&req).await.map_err(map_err)?))
}

async fn handle_diff_traces(
    State(state): State<ServerState>,
    Json(req): Json<TraceDiffRequest>,
) -> std::result::Result<impl IntoResponse, Response> {
    let resp = state.engine.diff_traces(&req).await.map_err(map_err)?;
    Ok(Json(resp))
}

#[derive(Deserialize)]
#[serde(untagged)]
enum AnnotationPayload {
    One(AnnotationInput),
    Many(Vec<AnnotationInput>),
}

/// `POST /v1/annotations?skip_missing=true` drops items whose target has no live span.
#[derive(Deserialize, Default)]
struct AddAnnotationsParams {
    #[serde(default)]
    skip_missing: bool,
}

async fn handle_add_annotations(
    State(state): State<ServerState>,
    Extension(caller): Extension<Caller>,
    Query(params): Query<AddAnnotationsParams>,
    body: Bytes,
) -> std::result::Result<impl IntoResponse, Response> {
    let payload: AnnotationPayload = serde_json::from_slice(&body)
        .map_err(|e| (StatusCode::BAD_REQUEST, format!("invalid annotation payload: {e}")).into_response())?;
    let inputs = match payload {
        AnnotationPayload::One(one) => vec![one],
        AnnotationPayload::Many(many) => many,
    };
    if !caller.role.covers(crate::auth::Role::Admin)
        && inputs.iter().any(|i| crate::auth::is_reserved_rule_annotation(&i.key, &i.source))
    {
        return Err((
            StatusCode::FORBIDDEN,
            Json(serde_json::json!({
                "error": "forbidden: key prefix 'rule:' and source 'kura-rule' are reserved for saved-rule verdicts (requires admin)"
            })),
        )
            .into_response());
    }
    let receipt = if params.skip_missing {
        state.engine.add_annotations_skip_missing(inputs).await
    } else {
        state.engine.add_annotations(inputs).await
    }
    .map_err(map_ingest_err)?;
    Ok(Json(receipt))
}

#[derive(Deserialize, Default)]
struct ListAnnotationsParams {
    #[serde(default)]
    trace_id: Option<String>,
    #[serde(default)]
    thread_id: Option<String>,
    #[serde(default)]
    key: Option<String>,
}

async fn handle_list_annotations(
    State(state): State<ServerState>,
    Query(params): Query<ListAnnotationsParams>,
) -> std::result::Result<impl IntoResponse, Response> {
    let anns = state
        .engine
        .list_annotations(
            params.trace_id.as_deref(),
            params.thread_id.as_deref(),
            params.key.as_deref(),
        )
        .await
        .map_err(map_err)?;
    Ok(Json(anns))
}

async fn handle_head_annotations_parquet(
    State(state): State<ServerState>,
) -> std::result::Result<Response, Response> {
    let (bytes, etag_id) = state
        .engine
        .cached_annotations_parquet()
        .await
        .map_err(map_err)?;
    let h = run_common_headers(&etag_id, bytes.len() as u64);
    Ok((StatusCode::OK, h, Body::empty()).into_response())
}

async fn handle_annotations_parquet(
    State(state): State<ServerState>,
    req_headers: HeaderMap,
) -> std::result::Result<Response, Response> {
    let (bytes, etag_id) = state
        .engine
        .cached_annotations_parquet()
        .await
        .map_err(map_err)?;
    let total = bytes.len() as u64;
    let expected_etag = format!("\"{etag_id}\"");

    // Honor RFC 9110 `If-Match` (used by DuckDB 2.0.1 httpfs across HEAD -> Range GET) so
    // an annotation update mid-read returns 412 instead of mixing bytes from two Parquet files!
    if let Some(if_match) = req_headers.get(header::IF_MATCH).and_then(|v| v.to_str().ok()) {
        let trimmed = if_match.trim();
        let matches = trimmed == "*"
            || trimmed
                .split(',')
                .any(|cand| cand.trim() == expected_etag.as_str());
        if !matches {
            return Ok((
                StatusCode::PRECONDITION_FAILED,
                [(header::ETAG, expected_etag)],
                "annotations snapshot changed; retry read",
            )
                .into_response());
        }
    }

    let if_range_matches = match req_headers.get(header::IF_RANGE) {
        None => true,
        Some(v) => v.to_str().ok().map(str::trim) == Some(expected_etag.as_str()),
    };
    if if_range_matches {
        if let Some(range_hdr) = req_headers.get(header::RANGE).and_then(|v| v.to_str().ok()) {
            let Ok((start, end)) = parse_byte_range(range_hdr, total) else {
                let mut h = HeaderMap::new();
                if let Ok(v) = HeaderValue::from_str(&format!("bytes */{total}")) {
                    h.insert(header::CONTENT_RANGE, v);
                }
                return Ok((StatusCode::RANGE_NOT_SATISFIABLE, h, Body::empty()).into_response());
            };
            let slice = bytes.slice(start as usize..=end as usize);
            let mut h = run_common_headers(&etag_id, slice.len() as u64);
            if let Ok(v) = HeaderValue::from_str(&format!("bytes {start}-{end}/{total}")) {
                h.insert(header::CONTENT_RANGE, v);
            }
            return Ok((StatusCode::PARTIAL_CONTENT, h, slice).into_response());
        }
    }
    let h = run_common_headers(&etag_id, total);
    Ok((StatusCode::OK, h, bytes).into_response())
}

async fn handle_admin_retention(
    State(state): State<ServerState>,
    body: Bytes,
) -> std::result::Result<impl IntoResponse, Response> {
    let req: RetentionRequest = serde_json::from_slice(&body)
        .map_err(|e| (StatusCode::BAD_REQUEST, format!("invalid retention request: {e}")).into_response())?;
    let report = state.engine.apply_retention(&req).await.map_err(map_err)?;
    Ok(Json(report))
}

async fn handle_admin_delete(
    State(state): State<ServerState>,
    body: Bytes,
) -> std::result::Result<impl IntoResponse, Response> {
    let req: DeleteRequest = serde_json::from_slice(&body)
        .map_err(|e| (StatusCode::BAD_REQUEST, format!("invalid delete request: {e}")).into_response())?;
    let report = state.engine.delete_data(&req).await.map_err(map_err)?;
    Ok(Json(report))
}

async fn handle_export(
    State(state): State<ServerState>,
    Json(req): Json<ExportRequest>,
) -> std::result::Result<Response, Response> {
    let page = state.engine.export_page(&req).await.map_err(map_err)?;
    let mut headers = HeaderMap::new();
    headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(page.content_type));
    if let Some(c) = page.next_cursor.and_then(|c| HeaderValue::from_str(&c).ok()) {
        headers.insert(HeaderName::from_static("x-kura-next-cursor"), c);
    }
    Ok((StatusCode::OK, headers, page.bytes).into_response())
}

async fn handle_mcp_rpc(
    State(state): State<ServerState>,
    Extension(caller): Extension<Caller>,
    body: Bytes,
) -> Response {
    let req: serde_json::Value = match serde_json::from_slice(&body) {
        Ok(v) => v,
        Err(e) => {
            return (
                StatusCode::OK,
                Json(serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": serde_json::Value::Null,
                    "error": { "code": -32700, "message": format!("Parse error: {e}") }
                })),
            )
                .into_response();
        }
    };
    let access = McpAccess { role: caller.role, auth_enforced: caller.auth_enforced };
    match handle_rpc_value_with_access(&state.engine, req, access).await {
        Some(resp) => (StatusCode::OK, Json(resp)).into_response(),
        None => StatusCode::ACCEPTED.into_response(),
    }
}

#[derive(Deserialize, Default)]
struct TailParams {
    #[serde(default)]
    q: String,
}

struct TailStreamState {
    sub: TailSubscription,
    pending: VecDeque<TailSpanEvent>,
    pending_gap: Option<TailGapEvent>,
    _permit: OwnedSemaphorePermit,
}

async fn handle_tail_sse(
    State(state): State<ServerState>,
    Extension(grant): Extension<TokenGrant>,
    Query(params): Query<TailParams>,
) -> std::result::Result<Response, Response> {
    // The auth middleware has already checked the read token before we take one of the 64 slots.
    let permit = state.tail_sem.clone().try_acquire_owned().map_err(|_| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            format!("too many concurrent /v1/tail subscribers (limit {MAX_CONCURRENT_TAIL_SUBSCRIBERS})"),
        )
            .into_response()
    })?;
    let sub = state.engine.subscribe_tail(&params.q).map_err(map_err)?;
    let init = TailStreamState {
        sub,
        pending: VecDeque::new(),
        pending_gap: None,
        _permit: permit,
    };
    // Two checks close the stream once its token is revoked (removed from `--tokens-file`):
    // one before every event, and a timer for idle streams. The timer ends the stream with
    // `take_until`, which drops the inner stream instead of cancelling `next_item` mid-poll.
    let event_grant = grant.clone();
    let event_stream = stream::unfold(init, move |mut st| {
        let grant = event_grant.clone();
        async move {
            loop {
                // Check shutdown BEFORE popping queued events so SIGTERM closes streams immediately.
                if st.sub.is_shutting_down() || !grant.still_authorized() {
                    return None;
                }
                if let Some(sp) = st.pending.pop_front() {
                    // Never emit queued events whose source run was revoked by GDPR delete mid-stream!
                    if st.sub.is_run_revoked(&sp.run_id) {
                        let revoked_id = sp.run_id.clone();
                        st.pending.retain(|e| e.run_id != revoked_id);
                        let gap = TailGapEvent {
                            reason: format!("run '{revoked_id}' was revoked during tail stream; omitted"),
                            skipped_batches: Some(1),
                            generation: Some(sp.generation),
                        };
                        let data = serde_json::to_string(&gap).unwrap_or_else(|_| "{}".into());
                        return Some((Ok::<Event, Infallible>(Event::default().event("gap").data(data)), st));
                    }
                    let evt_id = format!("{}:{}", sp.generation, sp.run_id);
                    if let Ok(data) = serde_json::to_string(&sp) {
                        return Some((
                            Ok::<Event, Infallible>(Event::default().id(evt_id).event("span").data(data)),
                            st,
                        ));
                    }
                    continue;
                }
                if let Some(gap) = st.pending_gap.take() {
                    let data = serde_json::to_string(&gap).unwrap_or_else(|_| "{}".into());
                    return Some((Ok::<Event, Infallible>(Event::default().event("gap").data(data)), st));
                }
                match st.sub.next_item().await {
                    None => return None,
                    Some(TailItem::Gap(gap)) => {
                        let data = serde_json::to_string(&gap).unwrap_or_else(|_| "{}".into());
                        return Some((Ok::<Event, Infallible>(Event::default().event("gap").data(data)), st));
                    }
                    Some(TailItem::Spans { spans, truncated }) => {
                        st.pending.extend(spans);
                        if truncated {
                            st.pending_gap = Some(TailGapEvent {
                                reason: "batch exceeded per-batch tail cap (500 spans); backfill via POST /v1/spans/filter"
                                    .into(),
                                skipped_batches: Some(1),
                                generation: None,
                            });
                        }
                    }
                }
            }
        }
    });
    let revoked = async move {
        loop {
            tokio::time::sleep(TAIL_TOKEN_RECHECK).await;
            if !grant.still_authorized() {
                return;
            }
        }
    };
    let event_stream = event_stream.take_until(revoked);
    let sse = Sse::new(event_stream).keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(15))
            .text("keepalive"),
    );
    Ok(sse.into_response())
}
