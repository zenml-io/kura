//! Thin HTTP server shell (`axum`) over [`Kura`].
//! Streams trace and thread responses as NDJSON so 200 MB traces never buffer a second
//! giant JSON string copy in RAM.

use std::sync::Arc;

use axum::body::{Body, Bytes};
use axum::extract::{DefaultBodyLimit, Path, Query, State};
use axum::http::{header, HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures::stream;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceResponse;
use prost::Message;
use serde::{Deserialize, Serialize};

use crate::engine::Kura;
use crate::model::{KuraError, MetadataFilter, SpanId, ThreadId, TraceId, TraceSpan};
use crate::wire::{decode_json_batch, decode_otlp_json, decode_otlp_protobuf};

const MAX_HTTP_BODY_BYTES: usize = 256 * 1024 * 1024;

#[derive(Serialize)]
struct SpanWireOut {
    trace_id: String,
    span_id: String,
    parent_span_id: Option<String>,
    thread_id: String,
    turn_index: i32,
    agent: String,
    name: String,
    span_type: String,
    status: String,
    start_time_ms: i64,
    end_time_ms: i64,
    prompt: Option<String>,
    completion: Option<String>,
    tool_io_text: Option<String>,
}

impl From<TraceSpan> for SpanWireOut {
    fn from(s: TraceSpan) -> Self {
        Self {
            trace_id: s.trace_id.to_ulid_string(),
            span_id: s.span_id.to_ulid_string(),
            parent_span_id: s.parent_span_id.map(SpanId::to_ulid_string),
            thread_id: s.thread_id.0,
            turn_index: s.turn_index,
            agent: s.agent,
            name: s.name,
            span_type: s.span_type,
            status: s.status,
            start_time_ms: s.start_time_ms,
            end_time_ms: s.end_time_ms,
            prompt: s.prompt,
            completion: s.completion,
            tool_io_text: s.tool_io_text,
        }
    }
}

fn map_err(e: KuraError) -> (StatusCode, String) {
    match e {
        KuraError::InvalidInput(msg) => (StatusCode::BAD_REQUEST, msg),
        KuraError::StorageUnavailable(msg) => (StatusCode::SERVICE_UNAVAILABLE, msg),
        KuraError::ManifestConflict(msg) => (StatusCode::CONFLICT, msg),
        KuraError::CorruptData(msg) | KuraError::Internal(msg) => {
            (StatusCode::INTERNAL_SERVER_ERROR, msg)
        }
    }
}

fn stream_spans_ndjson(spans: Vec<TraceSpan>) -> Response {
    let iter = spans.into_iter().map(|span| {
        let mut line = serde_json::to_vec(&SpanWireOut::from(span)).unwrap_or_default();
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
    Router::new()
        .route("/v1/healthz", get(handle_healthz))
        .route("/v1/readyz", get(handle_readyz))
        .route("/v1/stats", get(handle_stats))
        .route("/v1/traces", post(handle_otlp_traces))
        .route("/v1/ingest", post(handle_ingest))
        .route("/v1/compact", post(handle_compact))
        .route("/v1/traces/{trace_id}", get(handle_get_trace))
        .route("/v1/threads/{thread_id}", get(handle_get_thread))
        .route("/v1/spans/filter", post(handle_filter))
        .route("/v1/search/count-by-agent", get(handle_fts_count))
        .layer(DefaultBodyLimit::max(MAX_HTTP_BODY_BYTES))
        .with_state(engine)
}

pub async fn serve(engine: Arc<Kura>, listen_addr: &str) -> std::io::Result<()> {
    let listener = tokio::net::TcpListener::bind(listen_addr).await?;
    tracing::info!(addr = %listen_addr, "kura http server listening");
    axum::serve(listener, router(engine)).await
}

async fn handle_healthz() -> Json<serde_json::Value> {
    Json(serde_json::json!({"status": "ok"}))
}

async fn handle_readyz(State(engine): State<Arc<Kura>>) -> Response {
    let st = engine.stats();
    if engine.is_fenced_out() {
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

async fn handle_stats(State(engine): State<Arc<Kura>>) -> impl IntoResponse {
    Json(engine.stats())
}

async fn handle_otlp_traces(
    State(engine): State<Arc<Kura>>,
    headers: HeaderMap,
    body: Bytes,
) -> std::result::Result<Response, (StatusCode, String)> {
    let ct = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("application/json");
    let is_proto = ct.contains("protobuf") || ct.contains("octet-stream");
    let batch = if is_proto {
        decode_otlp_protobuf(&body).map_err(map_err)?
    } else {
        decode_otlp_json(&body).map_err(map_err)?
    };
    let receipt = engine.ingest(batch).await.map_err(map_err)?;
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
    State(engine): State<Arc<Kura>>,
    body: Bytes,
) -> std::result::Result<impl IntoResponse, (StatusCode, String)> {
    let batch = decode_json_batch(&body).map_err(map_err)?;
    let receipt = engine.ingest(batch).await.map_err(map_err)?;
    Ok(Json(receipt))
}

async fn handle_compact(
    State(engine): State<Arc<Kura>>,
) -> std::result::Result<impl IntoResponse, (StatusCode, String)> {
    let report = engine.compact_all().await.map_err(map_err)?;
    Ok(Json(report))
}

async fn handle_get_trace(
    State(engine): State<Arc<Kura>>,
    Path(trace_id_str): Path<String>,
) -> std::result::Result<Response, (StatusCode, String)> {
    let tid = TraceId::parse(&trace_id_str).map_err(map_err)?;
    let spans = engine.query_trace(tid).await.map_err(map_err)?;
    Ok(stream_spans_ndjson(spans))
}

async fn handle_get_thread(
    State(engine): State<Arc<Kura>>,
    Path(thread_id_str): Path<String>,
) -> std::result::Result<Response, (StatusCode, String)> {
    let spans = engine
        .query_thread(&ThreadId(thread_id_str))
        .await
        .map_err(map_err)?;
    Ok(stream_spans_ndjson(spans))
}

async fn handle_filter(
    State(engine): State<Arc<Kura>>,
    Json(filter): Json<MetadataFilter>,
) -> std::result::Result<impl IntoResponse, (StatusCode, String)> {
    let rows = engine.query_filter(&filter).await.map_err(map_err)?;
    Ok(Json(rows))
}

#[derive(Deserialize)]
struct SearchParams {
    q: String,
}

async fn handle_fts_count(
    State(engine): State<Arc<Kura>>,
    Query(params): Query<SearchParams>,
) -> std::result::Result<impl IntoResponse, (StatusCode, String)> {
    let counts = engine
        .query_fts_count_by_agent(&params.q)
        .await
        .map_err(map_err)?;
    Ok(Json(counts))
}
