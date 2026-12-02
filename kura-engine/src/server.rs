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
use axum::routing::{get, post};
use axum::{Json, Router};
use futures::stream;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceResponse;
use prost::Message;
use serde::Deserialize;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::engine::{Kura, TailItem, TailSubscription};
use crate::mcp::handle_rpc_value_with_auth;
use crate::model::{
    AggregateRequest, AnnotationInput, DeleteRequest, ExportRequest, KuraError, MetadataFilter,
    RetentionRequest, SearchRequest, Span, SpanDetailWireOut, TailGapEvent, TailSpanEvent,
    ThreadId, ThreadPatternQuery, TraceDiffRequest, TraceId, TracePatternQuery, TraceSpan,
    TraceSpanWireOut,
};
use crate::wire::{
    decode_json_batch, decode_otlp_json, decode_otlp_protobuf, decompress_http_body,
};

const MAX_HTTP_BODY_BYTES: usize = 256 * 1024 * 1024;
const MAX_CONCURRENT_TAIL_SUBSCRIBERS: usize = 64;
const EMBEDDED_UI_HTML: &str = include_str!("ui.html");

#[derive(Clone)]
struct ServerState {
    engine: Arc<Kura>,
    ingest_sem: Arc<Semaphore>,
    tail_sem: Arc<Semaphore>,
    is_loopback: bool,
}

fn map_err(e: KuraError) -> Response {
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

fn verify_admin_auth(state: &ServerState, headers: &HeaderMap) -> std::result::Result<(), Response> {
    let Some(expected) = state.engine.admin_token() else {
        if state.is_loopback {
            return Ok(());
        }
        return Err((
            StatusCode::UNAUTHORIZED,
            "admin token required on non-loopback listener (set --admin-token / KURA_ADMIN_TOKEN)"
                .to_string(),
        )
            .into_response());
    };
    let provided = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.strip_prefix("Bearer "));
    let Some(token) = provided else {
        return Err((StatusCode::UNAUTHORIZED, "missing admin bearer token".to_string()).into_response());
    };
    let a = token.as_bytes();
    let b = expected.as_bytes();
    let mut diff = a.len() ^ b.len();
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= (x ^ y) as usize;
    }
    if diff != 0 {
        return Err((StatusCode::UNAUTHORIZED, "invalid admin bearer token".to_string()).into_response());
    }
    Ok(())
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

pub fn router_with_loopback(engine: Arc<Kura>, is_loopback: bool) -> Router {
    let ingest_sem = Arc::new(Semaphore::new(engine.max_concurrent_ingests()));
    let tail_sem = Arc::new(Semaphore::new(MAX_CONCURRENT_TAIL_SUBSCRIBERS));
    let state = ServerState {
        engine,
        ingest_sem,
        tail_sem,
        is_loopback,
    };
    Router::new()
        .route("/", get(handle_ui))
        .route("/metrics", get(handle_metrics))
        .route("/v1/healthz", get(handle_healthz))
        .route("/v1/readyz", get(handle_readyz))
        .route("/v1/stats", get(handle_stats))
        .route("/v1/traces", post(handle_otlp_traces))
        .route("/v1/ingest", post(handle_ingest))
        .route("/v1/compact", post(handle_compact))
        .route("/v1/admin/gc", post(handle_admin_gc))
        .route("/v1/admin/retention", post(handle_admin_retention))
        .route("/v1/admin/delete", post(handle_admin_delete))
        .route("/v1/threads", get(handle_list_threads))
        .route("/v1/threads/query", post(handle_query_threads))
        .route("/v1/traces/query", post(handle_query_traces))
        .route("/v1/traces/diff", post(handle_diff_traces))
        .route(
            "/v1/annotations",
            get(handle_list_annotations).post(handle_add_annotations),
        )
        .route(
            "/v1/annotations.parquet",
            get(handle_annotations_parquet).head(handle_head_annotations_parquet),
        )
        .route("/v1/aggregate", post(handle_aggregate))
        .route("/v1/export", post(handle_export))
        .route("/mcp", post(handle_mcp_rpc))
        .route("/v1/runs", get(handle_list_runs))
        .route(
            "/v1/runs/{run_file}",
            get(handle_get_run_range).head(handle_head_run_range),
        )
        .route("/v1/duckdb/view.sql", get(handle_duckdb_view_sql))
        .route("/v1/traces/{trace_id}", get(handle_get_trace))
        .route("/v1/threads/{thread_id}", get(handle_get_thread))
        .route("/v1/spans/filter", post(handle_filter))
        .route("/v1/search", post(handle_complex_search))
        .route("/v1/tail", get(handle_tail_sse))
        .route("/v1/search/count-by-agent", get(handle_fts_count))
        .route("/v1/search/spans", get(handle_fts_search_spans))
        .layer(DefaultBodyLimit::max(MAX_HTTP_BODY_BYTES))
        .with_state(state)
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
        state.engine.render_metrics(),
    )
        .into_response()
}

async fn handle_admin_gc(
    State(state): State<ServerState>,
    headers: HeaderMap,
) -> std::result::Result<impl IntoResponse, Response> {
    verify_admin_auth(&state, &headers)?;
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

pub async fn serve(engine: Arc<Kura>, listen_addr: &str) -> std::io::Result<()> {
    let listener = tokio::net::TcpListener::bind(listen_addr).await?;
    let is_loopback = listener.local_addr().map(|a| a.ip().is_loopback()).unwrap_or(false);
    tracing::info!(
        addr = %listen_addr,
        read_only = engine.is_read_only(),
        loopback = is_loopback,
        "kura http server listening"
    );
    let eng_for_sig = engine.clone();
    let eng_for_shutdown = engine.clone();
    let (drain_tx, drain_rx) = tokio::sync::oneshot::channel::<()>();
    let srv_fut = axum::serve(listener, router_with_loopback(engine, is_loopback))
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

async fn handle_readyz(State(state): State<ServerState>) -> Response {
    let st = state.engine.stats();
    if state.engine.is_fenced_out() {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({"status": "fenced_out", "generation": st.generation})),
        )
            .into_response();
    }
    (
        StatusCode::OK,
        Json(serde_json::json!({"status": "ready", "generation": st.generation})),
    )
        .into_response()
}

async fn handle_stats(State(state): State<ServerState>) -> impl IntoResponse {
    Json(state.engine.stats())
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
    headers: HeaderMap,
) -> std::result::Result<impl IntoResponse, Response> {
    verify_admin_auth(&state, &headers)?;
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
    Json(req): Json<SearchRequest>,
) -> std::result::Result<impl IntoResponse, Response> {
    let resp = state.engine.search(&req).await.map_err(map_err)?;
    Ok(Json(resp))
}

async fn handle_aggregate(
    State(state): State<ServerState>,
    headers: HeaderMap,
    Json(req): Json<AggregateRequest>,
) -> std::result::Result<impl IntoResponse, Response> {
    verify_admin_auth(&state, &headers)?;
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
        .duckdb_view_sql(source, &base_url, view)
        .map_err(map_err)?;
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

fn parse_byte_range(header_val: &str, total: u64) -> std::result::Result<(u64, u64), ()> {
    if total == 0 {
        return Err(());
    }
    let spec = header_val.trim().strip_prefix("bytes=").ok_or(())?;
    if spec.contains(',') {
        return Err(());
    }
    let (start_s, end_s) = spec.split_once('-').ok_or(())?;
    if start_s.is_empty() {
        let suffix: u64 = end_s.trim().parse().map_err(|_| ())?;
        if suffix == 0 {
            return Err(());
        }
        let start = total.saturating_sub(suffix);
        return Ok((start, total - 1));
    }
    let start: u64 = start_s.trim().parse().map_err(|_| ())?;
    if start >= total {
        return Err(());
    }
    let end = if end_s.trim().is_empty() {
        total - 1
    } else {
        let parsed: u64 = end_s.trim().parse().map_err(|_| ())?;
        if parsed < start {
            return Err(());
        }
        parsed.min(total - 1)
    };
    Ok((start, end))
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

async fn handle_add_annotations(
    State(state): State<ServerState>,
    headers: HeaderMap,
    body: Bytes,
) -> std::result::Result<impl IntoResponse, Response> {
    verify_admin_auth(&state, &headers)?;
    let payload: AnnotationPayload = serde_json::from_slice(&body)
        .map_err(|e| (StatusCode::BAD_REQUEST, format!("invalid annotation payload: {e}")).into_response())?;
    let inputs = match payload {
        AnnotationPayload::One(one) => vec![one],
        AnnotationPayload::Many(many) => many,
    };
    let receipt = state
        .engine
        .add_annotations(inputs)
        .await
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
    headers: HeaderMap,
    Query(params): Query<ListAnnotationsParams>,
) -> std::result::Result<impl IntoResponse, Response> {
    verify_admin_auth(&state, &headers)?;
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
    headers: HeaderMap,
) -> std::result::Result<Response, Response> {
    verify_admin_auth(&state, &headers)?;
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
    verify_admin_auth(&state, &req_headers)?;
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
    headers: HeaderMap,
    body: Bytes,
) -> std::result::Result<impl IntoResponse, Response> {
    verify_admin_auth(&state, &headers)?;
    let req: RetentionRequest = serde_json::from_slice(&body)
        .map_err(|e| (StatusCode::BAD_REQUEST, format!("invalid retention request: {e}")).into_response())?;
    let report = state.engine.apply_retention(&req).await.map_err(map_err)?;
    Ok(Json(report))
}

async fn handle_admin_delete(
    State(state): State<ServerState>,
    headers: HeaderMap,
    body: Bytes,
) -> std::result::Result<impl IntoResponse, Response> {
    verify_admin_auth(&state, &headers)?;
    let req: DeleteRequest = serde_json::from_slice(&body)
        .map_err(|e| (StatusCode::BAD_REQUEST, format!("invalid delete request: {e}")).into_response())?;
    let report = state.engine.delete_data(&req).await.map_err(map_err)?;
    Ok(Json(report))
}

async fn handle_export(
    State(state): State<ServerState>,
    headers: HeaderMap,
    Json(req): Json<ExportRequest>,
) -> std::result::Result<Response, Response> {
    verify_admin_auth(&state, &headers)?;
    let (bytes, content_type) = state.engine.export_dataset(&req).await.map_err(map_err)?;
    Ok((
        StatusCode::OK,
        [(header::CONTENT_TYPE, content_type)],
        bytes,
    )
        .into_response())
}

async fn handle_mcp_rpc(
    State(state): State<ServerState>,
    headers: HeaderMap,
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
    let allow_writes = verify_admin_auth(&state, &headers).is_ok();
    match handle_rpc_value_with_auth(&state.engine, req, allow_writes).await {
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
    headers: HeaderMap,
    Query(params): Query<TailParams>,
) -> std::result::Result<Response, Response> {
    // Require admin auth on non-loopback listeners or whenever `--admin-token` is configured
    // BEFORE allocating one of the 64 tail slots.
    verify_admin_auth(&state, &headers)?;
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
    let event_stream = stream::unfold(init, |mut st| async move {
        loop {
            // Check shutdown BEFORE popping queued events so SIGTERM closes streams immediately.
            if st.sub.is_shutting_down() {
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
    });
    let sse = Sse::new(event_stream).keep_alive(
        KeepAlive::new()
            .interval(Duration::from_secs(15))
            .text("keepalive"),
    );
    Ok(sse.into_response())
}
