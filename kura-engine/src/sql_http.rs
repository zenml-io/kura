//! `POST /v1/sql` request type and handler, compiled into every build.
//!
//! The route is always registered (with the `read` role), so the auth route table, the policy and
//! the route-by-role test matrix are the same in every build. Without `--features sql` the handler
//! answers `501 Not Implemented` with a JSON error naming the build flag; with it, the handler runs
//! the query through `Kura::sql` (`sql.rs`).

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
#[cfg(feature = "sql")]
use serde::{Deserialize, Serialize};

use crate::server::ServerState;

/// Default `--sql-memory-limit-mb`.
pub(crate) fn default_sql_memory_limit_mb() -> u64 {
    256
}

/// Body of `POST /v1/sql` (and the arguments of MCP `kura_sql`, minus the budget options).
#[cfg(feature = "sql")]
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SqlRequest {
    /// One read-only `SELECT` over `kura_spans`, `kura_traces`, `kura_threads`, `kura_annotations`.
    pub sql: String,
    /// Rows per page (default 100, max 1000).
    #[serde(default)]
    pub limit: Option<usize>,
    /// `next_cursor` of the previous page, sent with the same `sql`.
    #[serde(default)]
    pub cursor: Option<String>,
}

#[cfg(not(feature = "sql"))]
pub(crate) async fn handle_sql(State(_state): State<ServerState>) -> Response {
    let body = serde_json::json!({"error": "SQL endpoint is not enabled in this build; rebuild with --features sql"});
    (StatusCode::NOT_IMPLEMENTED, Json(body)).into_response()
}

#[cfg(feature = "sql")]
pub(crate) async fn handle_sql(State(state): State<ServerState>, Json(req): Json<SqlRequest>) -> Response {
    match state.engine.sql(&req).await {
        Ok(resp) => (StatusCode::OK, Json(resp)).into_response(),
        Err(e) => crate::server::map_err(e),
    }
}
