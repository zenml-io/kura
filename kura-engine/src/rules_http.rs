//! HTTP routes for saved rules (`/v1/rules`). Roles live in `auth::ROUTE_POLICY`: listing,
//! reading and dry-run need `read`; create, replace, delete and backfill need `admin`.

use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde::de::DeserializeOwned;

use crate::auth::RouteTable;
use crate::rules::RuleSpec;
use crate::rules_eval::{RuleBackfillRequest, RuleDryRunRequest};
use crate::server::{map_err, ServerState};

type HttpResult = std::result::Result<Response, Response>;

pub(crate) fn add_routes(t: RouteTable<ServerState>) -> RouteTable<ServerState> {
    t.get("/v1/rules", list)
        .post("/v1/rules", create)
        .post("/v1/rules/dry-run", dry_run)
        .get("/v1/rules/{name}", get)
        .put("/v1/rules/{name}", put)
        .delete("/v1/rules/{name}", delete)
        .post("/v1/rules/{name}/backfill", backfill)
}

fn parse<T: DeserializeOwned>(body: &Bytes, what: &str) -> std::result::Result<T, Response> {
    let body: &[u8] = if body.iter().all(u8::is_ascii_whitespace) { b"{}" } else { body };
    serde_json::from_slice(body).map_err(|e| (StatusCode::BAD_REQUEST, format!("invalid {what}: {e}")).into_response())
}

fn not_found(name: &str) -> Response {
    (StatusCode::NOT_FOUND, format!("no saved rule named '{name}'")).into_response()
}

async fn list(State(state): State<ServerState>) -> HttpResult {
    let eng = &state.engine;
    let rules = eng.run_guarded_query(eng.list_rules()).await.map_err(map_err)?;
    Ok(Json(serde_json::json!({ "rules": rules })).into_response())
}

async fn get(State(state): State<ServerState>, Path(name): Path<String>) -> HttpResult {
    let eng = &state.engine;
    match eng.run_guarded_query(eng.get_rule(&name)).await.map_err(map_err)? {
        Some(rule) => Ok(Json(rule).into_response()),
        None => Err(not_found(&name)),
    }
}

async fn create(State(state): State<ServerState>, body: Bytes) -> HttpResult {
    let spec: RuleSpec = parse(&body, "rule")?;
    let rule = state.engine.create_rule(spec).await.map_err(map_err)?;
    Ok((StatusCode::CREATED, Json(rule)).into_response())
}

async fn put(State(state): State<ServerState>, Path(name): Path<String>, body: Bytes) -> HttpResult {
    let spec: RuleSpec = parse(&body, "rule")?;
    let rule = state.engine.put_rule(&name, spec).await.map_err(map_err)?;
    Ok(Json(rule).into_response())
}

async fn delete(State(state): State<ServerState>, Path(name): Path<String>) -> HttpResult {
    if state.engine.delete_rule(&name).await.map_err(map_err)? {
        Ok(Json(serde_json::json!({ "deleted": name })).into_response())
    } else {
        Err(not_found(&name))
    }
}

async fn dry_run(State(state): State<ServerState>, body: Bytes) -> HttpResult {
    let req: RuleDryRunRequest = parse(&body, "dry-run request")?;
    let resp = state.engine.dry_run_rule(&req).await.map_err(map_err)?;
    Ok(Json(resp).into_response())
}

async fn backfill(State(state): State<ServerState>, Path(name): Path<String>, body: Bytes) -> HttpResult {
    let req: RuleBackfillRequest = parse(&body, "backfill request")?;
    if state.engine.get_rule(&name).await.map_err(map_err)?.is_none() {
        return Err(not_found(&name));
    }
    let resp = state.engine.backfill_rule(&name, &req).await.map_err(map_err)?;
    Ok(Json(resp).into_response())
}
