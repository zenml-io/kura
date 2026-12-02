//! Built-in zero-dependency Model Context Protocol (MCP) JSON-RPC 2.0 server over both
//! HTTP (`POST /mcp`) and stdio (`kura --mcp-stdio --data-dir ./traces`).
//!
//! Exposes Kura's search, tree/trajectory pattern queries, session frustration queries,
//! trace/thread inspection, trajectory diffing, annotations, and DuckDB view SQL directly to
//! coding agents and monitoring agents.

use std::sync::Arc;

use serde_json::{json, Value};
use tokio::io::{self, AsyncBufReadExt, AsyncWriteExt, BufReader};

use crate::engine::Kura;
use crate::model::{
    AnnotationInput, SearchRequest, ThreadId, ThreadPatternQuery, TraceDiffRequest, TraceId,
    TracePatternQuery,
};

const MCP_PROTOCOL_VERSION: &str = "2024-11-05";

fn tool_definitions() -> Value {
    json!([
        {
            "name": "kura_stats",
            "description": "Return live Kura engine stats (generation, run counts, total rows, storage breakdown, cache hit metrics).",
            "inputSchema": {
                "type": "object",
                "properties": {}
            }
        },
        {
            "name": "kura_search",
            "description": "Run a complex text + metadata + JSON + score search over AI agent spans. Supports quoted phrases (completion:\"I cannot help with that\"), exact identifiers (tool:rate_limit_exceeded), wildcards (rate_limit*, *watchdog*), boolean AND/OR/NOT, metadata ranges (duration:>30s, cost:>0.05, start:>now-24h), JSON paths (attr.customer.tier:enterprise), and evaluator scores (score.correctness:<0.5, label:flagged).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "q": { "type": "string", "description": "Search query string." },
                    "limit": { "type": "integer", "default": 20 },
                    "count": { "type": "string", "enum": ["exact", "bound", "none"], "default": "exact" },
                    "group_by": { "type": "string", "enum": ["agent", "status", "model", "provider", "tool_name", "span_type"] },
                    "return": { "type": "string", "enum": ["spans", "traces"], "default": "spans" }
                },
                "required": ["q"]
            }
        },
        {
            "name": "kura_query_traces",
            "description": "Run agent-native tree and trajectory pattern queries over traces with zero Parquet reads: root/child predicates (e.g. root ok + any child tool error), per-trace tool call counts (search > 5), sub-agent handoff depth, ordered step sequences, ordering checks (verify before submit), tool loop detection (same tool + same args N times), stuck-agent growing-token streaks, and evaluator score filters.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "agent": { "type": "string" },
                    "window_start_ms": { "type": "integer" },
                    "window_end_ms": { "type": "integer" },
                    "root": { "type": "object" },
                    "any_child": { "type": "object" },
                    "any_node": { "type": "object" },
                    "no_node": { "type": "object" },
                    "tool_count": {
                        "type": "object",
                        "properties": {
                            "tool_name": { "type": "string" },
                            "min_count": { "type": "integer" },
                            "max_count": { "type": "integer" }
                        },
                        "required": ["tool_name"]
                    },
                    "min_depth": { "type": "integer" },
                    "min_handoff_depth": { "type": "integer" },
                    "sequence": { "type": "array", "items": { "type": "object" } },
                    "ordering": { "type": "object" },
                    "min_repeat_tool_loop": { "type": "integer" },
                    "stuck_agent": { "type": "object" },
                    "score_filter": { "type": "object" },
                    "limit": { "type": "integer", "default": 25 }
                }
            }
        },
        {
            "name": "kura_query_threads",
            "description": "Find multi-turn agent sessions/threads matching frustration signals: repeated identical user prompts (min_repeated_prompts >= 2) or conversations ending right after an error (ended_after_error: true).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "agent": { "type": "string" },
                    "min_repeated_prompts": { "type": "integer" },
                    "ended_after_error": { "type": "boolean" },
                    "min_traces": { "type": "integer" },
                    "limit": { "type": "integer", "default": 25 }
                }
            }
        },
        {
            "name": "kura_get_trace",
            "description": "Fetch all spans (with full prompts, completions, tool I/O, attributes) and attached annotations for one trace_id (ULID or 32-char OTel hex).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "trace_id": { "type": "string" }
                },
                "required": ["trace_id"]
            }
        },
        {
            "name": "kura_get_thread",
            "description": "Rebuild a full multi-turn conversation thread in chronological turn order for one thread_id.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "thread_id": { "type": "string" }
                },
                "required": ["thread_id"]
            }
        },
        {
            "name": "kura_diff_traces",
            "description": "Compare two trace trajectories step-by-step, returning the exact first divergence step, tool additions/removals, and token/cost/latency deltas.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "trace_a": { "type": "string" },
                    "trace_b": { "type": "string" }
                },
                "required": ["trace_a", "trace_b"]
            }
        },
        {
            "name": "kura_annotate",
            "description": "Attach a late evaluator score, label, or comment to an existing trace or span (persisted atomically in CURRENT).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "trace_id": { "type": "string" },
                    "span_id": { "type": "string" },
                    "key": { "type": "string" },
                    "score": { "type": "number" },
                    "label": { "type": "string" },
                    "comment": { "type": "string" },
                    "source": { "type": "string", "default": "mcp-agent" }
                },
                "required": ["trace_id", "key"]
            }
        },
        {
            "name": "kura_duckdb_view_sql",
            "description": "Return a ready-to-run DuckDB CREATE OR REPLACE VIEW statement over the exact live Parquet-polyglot .krun files in CURRENT.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "source": { "type": "string", "enum": ["http", "local", "s3"], "default": "local" },
                    "base_url": { "type": "string", "default": "http://127.0.0.1:18095" },
                    "view": { "type": "string", "default": "kura_spans" }
                }
            }
        }
    ])
}

async fn execute_tool(engine: &Kura, name: &str, args: Value) -> Result<Value, String> {
    match name {
        "kura_stats" => serde_json::to_value(engine.stats()).map_err(|e| e.to_string()),
        "kura_search" => {
            let req: SearchRequest =
                serde_json::from_value(args).map_err(|e| format!("invalid kura_search args: {e}"))?;
            let resp = engine.search(&req).await.map_err(|e| e.to_string())?;
            serde_json::to_value(resp).map_err(|e| e.to_string())
        }
        "kura_query_traces" => {
            let req: TracePatternQuery = serde_json::from_value(args)
                .map_err(|e| format!("invalid kura_query_traces args: {e}"))?;
            let resp = engine.query_traces(&req).await.map_err(|e| e.to_string())?;
            serde_json::to_value(resp).map_err(|e| e.to_string())
        }
        "kura_query_threads" => {
            let req: ThreadPatternQuery = serde_json::from_value(args)
                .map_err(|e| format!("invalid kura_query_threads args: {e}"))?;
            let resp = engine.query_threads(&req).await.map_err(|e| e.to_string())?;
            serde_json::to_value(resp).map_err(|e| e.to_string())
        }
        "kura_get_trace" => {
            let tid_str = args
                .get("trace_id")
                .and_then(Value::as_str)
                .ok_or_else(|| "missing trace_id".to_string())?;
            let tid = TraceId::parse(tid_str).map_err(|e| e.to_string())?;
            let spans = engine
                .query_trace_detail(tid)
                .await
                .map_err(|e| e.to_string())?;
            let annotations = engine
                .list_annotations(Some(tid_str), None)
                .await
                .map_err(|e| e.to_string())?;
            Ok(json!({
                "trace_id": tid.to_ulid_string(),
                "span_count": spans.len(),
                "spans": spans,
                "annotations": annotations,
            }))
        }
        "kura_get_thread" => {
            let th_str = args
                .get("thread_id")
                .and_then(Value::as_str)
                .ok_or_else(|| "missing thread_id".to_string())?;
            let spans = engine
                .query_thread_detail(&ThreadId(th_str.to_string()))
                .await
                .map_err(|e| e.to_string())?;
            Ok(json!({
                "thread_id": th_str,
                "span_count": spans.len(),
                "spans": spans,
            }))
        }
        "kura_diff_traces" => {
            let req: TraceDiffRequest = serde_json::from_value(args)
                .map_err(|e| format!("invalid kura_diff_traces args: {e}"))?;
            let resp = engine.diff_traces(&req).await.map_err(|e| e.to_string())?;
            serde_json::to_value(resp).map_err(|e| e.to_string())
        }
        "kura_annotate" => {
            let inp: AnnotationInput = serde_json::from_value(args)
                .map_err(|e| format!("invalid kura_annotate args: {e}"))?;
            let receipt = engine
                .add_annotations(vec![inp])
                .await
                .map_err(|e| e.to_string())?;
            serde_json::to_value(receipt).map_err(|e| e.to_string())
        }
        "kura_duckdb_view_sql" => {
            let source = args
                .get("source")
                .and_then(Value::as_str)
                .unwrap_or("local");
            let base_url = args
                .get("base_url")
                .and_then(Value::as_str)
                .unwrap_or("http://127.0.0.1:18095");
            let view = args
                .get("view")
                .and_then(Value::as_str)
                .unwrap_or("kura_spans");
            let sql = engine
                .duckdb_view_sql(source, base_url, view)
                .map_err(|e| e.to_string())?;
            Ok(json!({ "sql": sql }))
        }
        other => Err(format!("unknown MCP tool '{other}'")),
    }
}

/// Handle one MCP JSON-RPC 2.0 request object (returns `None` for notifications with no `id`).
pub async fn handle_rpc_value(engine: &Kura, req: Value) -> Option<Value> {
    let id = req.get("id").cloned();
    let method = req.get("method").and_then(Value::as_str).unwrap_or("");
    let params = req.get("params").cloned().unwrap_or_else(|| json!({}));

    if method.starts_with("notifications/") && id.is_none() {
        return None;
    }

    let id_val = id.unwrap_or(Value::Null);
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
            let name = params
                .get("name")
                .and_then(Value::as_str)
                .unwrap_or("");
            let args = params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));
            match execute_tool(engine, name, args).await {
                Ok(val) => {
                    let text = serde_json::to_string_pretty(&val).unwrap_or_else(|_| "{}".into());
                    Some(json!({
                        "jsonrpc": "2.0",
                        "id": id_val,
                        "result": {
                            "content": [{ "type": "text", "text": text }],
                            "isError": false
                        }
                    }))
                }
                Err(err_msg) => Some(json!({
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
pub async fn serve_stdio(engine: Arc<Kura>) -> io::Result<()> {
    let stdin = io::stdin();
    let mut stdout = io::stdout();
    let mut reader = BufReader::new(stdin).lines();
    while let Some(line) = reader.next_line().await? {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let resp = match serde_json::from_str::<Value>(trimmed) {
            Ok(req) => handle_rpc_value(&engine, req).await,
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
    engine.shutdown().await;
    Ok(())
}
