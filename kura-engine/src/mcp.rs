//! Built-in zero-dependency Model Context Protocol (MCP) JSON-RPC 2.0 server over both
//! HTTP (`POST /mcp`) and stdio (`kura --mcp-stdio --data-dir ./traces`).
//!
//! Exposes Kura's search, tree/trajectory pattern queries, session frustration queries,
//! trace/thread inspection, trajectory diffing, trace variants, annotations, the change feed, and DuckDB view SQL directly to
//! coding agents and monitoring agents.

use std::sync::Arc;

use serde_json::{json, Value};
use tokio::io::{self, AsyncBufReadExt, AsyncWriteExt, BufReader};

use crate::auth::Role;
use crate::engine::Kura;
use crate::mcp_budget::{clip_error, fit_with_nonce, pick_nonce, take_budget, BudgetArgs, DEFAULT_MAX_BYTES, MAX_MAX_BYTES};
use crate::mcp_hints::parse_args;
use crate::mcp_schema::{budget_shape, tool_definitions};
use crate::model::AnnotationInput;

const MCP_PROTOCOL_VERSION: &str = "2024-11-05";

/// What the MCP caller may do. On HTTP `/mcp` this comes from the caller's token; stdio gets
/// full access because it runs as the local user with direct storage credentials.
#[derive(Clone, Copy, Debug)]
pub struct McpAccess {
    /// The caller's role. `kura_annotate` needs one that covers [`Role::Annotate`]; the saved-rule
    /// write tools need one that covers [`Role::Rules`]. Stdio runs as [`Role::Admin`].
    pub role: Role,
    /// The HTTP server enforces tokens, so generated DuckDB HTTP SQL must carry one.
    pub auth_enforced: bool,
}

enum ToolCallErr {
    UnknownTool(String),
    Execution(String),
}

/// Pretty JSON when it fits `max_bytes`, else the value shortened to fit (with `marker_nonce`
/// naming the marker its cut notices carry).
fn json_answer(v: Value, max_bytes: usize) -> Result<String, String> {
    let pretty = serde_json::to_string_pretty(&v).unwrap_or_else(|_| "{}".into());
    if pretty.len() <= max_bytes {
        return Ok(pretty);
    }
    let text = v.to_string();
    fit_with_nonce(&v, max_bytes, &pick_nonce(|n| text.contains(n)))
}

fn to_value(v: impl serde::Serialize) -> Result<Value, String> {
    serde_json::to_value(v).map_err(|e| e.to_string())
}

async fn execute_tool(engine: &Kura, name: &str, mut args: Value, access: McpAccess) -> Result<String, ToolCallErr> {
    const TOOLS: &[&str] = &[
        "kura_stats", "kura_search", "kura_aggregate", "kura_query_traces", "kura_query_threads", "kura_get_trace", "kura_get_thread",
        "kura_get_span_field", "kura_diff_traces", "kura_trace_variants", "kura_annotate", "kura_changes", "kura_duckdb_view_sql",
        "kura_list_rules", "kura_dry_run_rule", "kura_save_rule", "kura_delete_rule", "kura_backfill_rule",
        #[cfg(feature = "sql")]
        "kura_sql",
    ];
    if !TOOLS.contains(&name) {
        let msg = format!("unknown MCP tool '{name}'; available: {}", TOOLS.join(", "));
        return Err(ToolCallErr::UnknownTool(clip_error(msg, DEFAULT_MAX_BYTES)));
    }
    let (default_max, compact, fields) = budget_shape(name);
    let b = take_budget(&mut args, BudgetArgs { default_max, compact, fields })
        .map_err(|e| ToolCallErr::Execution(clip_error(e.msg, e.max_bytes)))?;
    let out = match name {
        "kura_search" => crate::mcp_lists::search(engine, args, b).await,
        "kura_aggregate" => crate::mcp_lists::aggregate(engine, args, b).await,
        "kura_query_traces" => crate::mcp_lists::query_traces(engine, args, b).await,
        "kura_query_threads" => crate::mcp_lists::query_threads(engine, args, b).await,
        "kura_changes" => crate::mcp_spans::changes(engine, args, b).await,
        "kura_get_trace" => crate::mcp_spans::get_trace(engine, args, b).await,
        "kura_get_thread" => crate::mcp_spans::get_thread(engine, args, b).await,
        "kura_diff_traces" => crate::mcp_diff::diff(engine, args, b).await,
        "kura_trace_variants" => crate::mcp_lists::variants(engine, args, b).await,
        "kura_get_span_field" => crate::span_field::tool(engine, args, b.max_bytes).await,
        "kura_stats" => to_value(engine.stats().await).and_then(|v| json_answer(v, b.max_bytes)),
        "kura_annotate" => annotate(engine, args, access).await.and_then(|v| json_answer(v, b.max_bytes)),
        "kura_duckdb_view_sql" => duckdb_view_sql(engine, &args, access, b.max_bytes).await,
        #[cfg(feature = "sql")]
        "kura_sql" => crate::sql_mcp::tool(engine, args, b).await,
        rule_tool => match crate::rules_mcp::execute(engine, rule_tool, args, access.role).await {
            Some(res) => res.and_then(|v| json_answer(v, b.max_bytes)),
            None => Err(format!("unknown MCP tool '{rule_tool}'")),
        },
    };
    out.map_err(|e| ToolCallErr::Execution(clip_error(e, b.max_bytes)))
}

async fn annotate(engine: &Kura, mut args: Value, access: McpAccess) -> Result<Value, String> {
    if !access.role.covers(Role::Annotate) {
        return Err("forbidden: kura_annotate requires an annotate or admin token on HTTP /mcp".into());
    }
    crate::mcp_spans::resolve_step(engine, &mut args).await?;
    let inp: AnnotationInput = parse_args("kura_annotate", args)?;
    if !access.role.covers(Role::Admin)
        && crate::auth::is_reserved_rule_annotation(&inp.key, &inp.source)
    {
        return Err(
            "forbidden: key prefix 'rule:' and source 'kura-rule' are reserved for saved-rule verdicts (requires admin)".into(),
        );
    }
    to_value(engine.add_annotations(vec![inp]).await.map_err(|e| e.to_string())?)
}

/// The view SQL whole, or an error: cut SQL would be broken SQL, never a usable answer.
async fn duckdb_view_sql(engine: &Kura, args: &Value, access: McpAccess, max_bytes: usize) -> Result<String, String> {
    let arg = |k: &str, d: &'static str| args.get(k).and_then(Value::as_str).unwrap_or(d).to_string();
    let (source, base_url, view) = (arg("source", "local"), arg("base_url", "http://127.0.0.1:18095"), arg("view", "kura_spans"));
    let sql = engine.duckdb_view_sql(&source, &base_url, &view).await.map_err(|e| e.to_string())?;
    let v = json!({ "sql": crate::auth::with_duckdb_auth(sql, &source, &base_url, access.auth_enforced) });
    let pretty = serde_json::to_string_pretty(&v).unwrap_or_default();
    if pretty.len() <= max_bytes {
        return Ok(pretty);
    }
    let text = v.to_string();
    if text.len() <= max_bytes {
        return Ok(text);
    }
    Err(format!("the view SQL answer is {} bytes, more than max_bytes {max_bytes}; raise max_bytes to at least {} (limit {MAX_MAX_BYTES})", text.len(), text.len()))
}

/// Handle one MCP JSON-RPC 2.0 request object (with writes enabled; used by `--mcp-stdio` and tests).
pub async fn handle_rpc_value(engine: &Kura, req: Value) -> Option<Value> {
    handle_rpc_value_with_auth(engine, req, true).await
}

/// Handle one MCP JSON-RPC 2.0 request object with writes allowed (as `admin`) or refused (as
/// `read`).
pub async fn handle_rpc_value_with_auth(
    engine: &Kura,
    req: Value,
    allow_writes: bool,
) -> Option<Value> {
    let role = if allow_writes { Role::Admin } else { Role::Read };
    handle_rpc_value_with_access(engine, req, McpAccess { role, auth_enforced: false }).await
}

/// Handle one MCP JSON-RPC 2.0 request object (returns `None` for notifications with no `id`).
pub async fn handle_rpc_value_with_access(
    engine: &Kura,
    req: Value,
    access: McpAccess,
) -> Option<Value> {
    let Some(obj) = req.as_object() else {
        return Some(json!({
            "jsonrpc": "2.0",
            "id": Value::Null,
            "error": { "code": -32600, "message": "Invalid Request: expected JSON-RPC object" }
        }));
    };
    let Some(method) = obj.get("method").and_then(Value::as_str) else {
        let id_val = obj.get("id").cloned().unwrap_or(Value::Null);
        return Some(json!({
            "jsonrpc": "2.0",
            "id": id_val,
            "error": { "code": -32600, "message": "Invalid Request: missing string 'method'" }
        }));
    };
    let id = obj.get("id").cloned();

    // JSON-RPC 2.0 notifications omit `id` and expect no response. Never execute mutating
    // `tools/call` or request-only methods as id-less notifications.
    if id.is_none() {
        return None;
    }

    let id_val = id.unwrap_or(Value::Null);
    let params = match obj.get("params") {
        Some(Value::Null) | None => json!({}),
        Some(v) => v.clone(),
    };

    match method {
        "initialize" => Some(json!({
            "jsonrpc": "2.0",
            "id": id_val,
            "result": {
                "protocolVersion": MCP_PROTOCOL_VERSION,
                "capabilities": {
                    "tools": {}
                },
                "serverInfo": {
                    "name": "kura",
                    "version": env!("CARGO_PKG_VERSION")
                }
            }
        })),
        "ping" => Some(json!({
            "jsonrpc": "2.0",
            "id": id_val,
            "result": {}
        })),
        "tools/list" => Some(json!({
            "jsonrpc": "2.0",
            "id": id_val,
            "result": {
                "tools": tool_definitions()
            }
        })),
        "tools/call" => {
            let Some(name) = params.get("name").and_then(Value::as_str) else {
                return Some(json!({
                    "jsonrpc": "2.0",
                    "id": id_val,
                    "error": { "code": -32602, "message": "Invalid params: missing tool 'name'" }
                }));
            };
            let args = match params.get("arguments") {
                Some(Value::Null) | None => json!({}),
                Some(v) => v.clone(),
            };
            match execute_tool(engine, name, args, access).await {
                Ok(text) => {
                    Some(json!({
                        "jsonrpc": "2.0",
                        "id": id_val,
                        "result": {
                            "content": [{ "type": "text", "text": text }],
                            "isError": false
                        }
                    }))
                }
                Err(ToolCallErr::UnknownTool(msg)) => Some(json!({
                    "jsonrpc": "2.0",
                    "id": id_val,
                    "error": {
                        "code": -32602,
                        "message": msg
                    }
                })),
                Err(ToolCallErr::Execution(err_msg)) => Some(json!({
                    "jsonrpc": "2.0",
                    "id": id_val,
                    "result": {
                        "content": [{ "type": "text", "text": err_msg }],
                        "isError": true
                    }
                })),
            }
        }
        other => Some(json!({
            "jsonrpc": "2.0",
            "id": id_val,
            "error": {
                "code": -32601,
                "message": format!("Method not found: '{other}'")
            }
        })),
    }
}

/// Run the MCP server over newline-delimited JSON-RPC on stdin/stdout (`kura --mcp-stdio`).
/// Always shuts down `engine` cleanly even on malformed UTF-8 input or broken pipes.
pub async fn serve_stdio(engine: Arc<Kura>) -> io::Result<()> {
    let res = serve_stdio_inner(&engine).await;
    engine.shutdown().await;
    res
}

async fn serve_stdio_inner(engine: &Kura) -> io::Result<()> {
    let stdin = io::stdin();
    let mut stdout = io::stdout();
    let mut reader = BufReader::new(stdin).lines();
    while let Some(line) = reader.next_line().await? {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let resp = match serde_json::from_str::<Value>(trimmed) {
            Ok(req) => handle_rpc_value(engine, req).await,
            Err(e) => Some(json!({
                "jsonrpc": "2.0",
                "id": Value::Null,
                "error": { "code": -32700, "message": format!("Parse error: {e}") }
            })),
        };
        if let Some(val) = resp {
            let mut out = serde_json::to_vec(&val).unwrap_or_default();
            out.push(b'\n');
            stdout.write_all(&out).await?;
            stdout.flush().await?;
        }
    }
    Ok(())
}
