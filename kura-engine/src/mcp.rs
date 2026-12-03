//! Built-in zero-dependency Model Context Protocol (MCP) JSON-RPC 2.0 server over both
//! HTTP (`POST /mcp`) and stdio (`kura --mcp-stdio --data-dir ./traces`).
//!
//! Exposes Kura's search, tree/trajectory pattern queries, session frustration queries,
//! trace/thread inspection, trajectory diffing, trace variants, annotations, the change feed, and DuckDB view SQL directly to
//! coding agents and monitoring agents.

use std::sync::Arc;

use serde_json::{json, Value};
use tokio::io::{self, AsyncBufReadExt, AsyncWriteExt, BufReader};

use crate::changes::ChangesRequest;
use crate::engine::Kura;
use crate::paged_search::PagedSearchRequest;
use crate::variants::TraceVariantsRequest;
use crate::model::{
    AggregateRequest, AnnotationInput, SpanDetailWireOut, ThreadId,
    ThreadPatternQuery, TraceDiffRequest, TraceId, TracePatternQuery,
};

const MCP_PROTOCOL_VERSION: &str = "2024-11-05";
const MAX_MCP_SPANS_RETURNED: usize = 500;

/// `kura_trace_variants` tool definition (kept out of the big `json!` literal).
fn trace_variants_tool() -> Value {
    json!({
        "name": "kura_trace_variants",
        "description": "Group traces by the order of their steps to show the most common paths and the outliers. Each row: sequence, trace_count, share, error_rate, p50_duration_ms, avg_cost_usd, example_trace_ids. Steps follow the same order as kura_diff_traces (start time, then tree depth, then span hash). Pass at most one of reference_sequence or reference_trace_id to list traces ordered by where they first leave that path (divergence_index, kind, expected, actual). Reads only sidecars for grouping (only verifying a quoted phrase in q can touch Parquet text columns).",
        "inputSchema": {
            "type": "object",
            "additionalProperties": false,
            "properties": {
                "q": { "type": "string", "description": "Optional search filter (same grammar as kura_search): select traces with at least one matching span." },
                "window_start_ms": { "type": "integer", "description": "Select traces with a (matching) span starting at or after this time." },
                "window_end_ms": { "type": "integer", "description": "Select traces with a (matching) span starting at or before this time." },
                "sequence_by": { "type": "string", "enum": ["tool_name", "span_type", "name"], "default": "tool_name", "description": "Span field that names each step. With tool_name only tool calls are steps." },
                "by": { "type": "string", "enum": ["tool_name", "span_type", "name"], "description": "Alias for sequence_by." },
                "collapse_repeats": { "type": "boolean", "default": false, "description": "Replace a run of 2+ identical consecutive steps A, A, A with `A+` (literal `+` and `\\` are escaped as `\\+` / `\\\\`)." },
                "max_steps": { "type": "integer", "default": 30, "minimum": 1, "maximum": 200, "description": "Steps kept per sequence; longer traces group on their first max_steps steps with truncated=true." },
                "limit": { "type": "integer", "default": 20, "minimum": 1, "maximum": 1000 },
                "examples": { "type": "integer", "default": 3, "minimum": 0, "maximum": 20 },
                "rename_rules": {
                    "type": "array",
                    "maxItems": 64,
                    "description": "Clean noisy step names before grouping. First rule matching the whole value wins; replace \"\" drops the step.",
                    "items": {
                        "type": "object",
                        "additionalProperties": false,
                        "properties": {
                            "match": { "type": "string", "enum": ["exact", "prefix", "glob"], "default": "exact" },
                            "pattern": { "type": "string" },
                            "replace": { "type": "string" }
                        },
                        "required": ["pattern", "replace"]
                    }
                },
                "reference_sequence": { "type": "array", "maxItems": 1000, "items": { "type": "string" }, "description": "Expected step sequence, compared verbatim with each trace's final sequence (mutually exclusive with reference_trace_id)." },
                "reference_trace_id": { "type": "string", "description": "Use this trace's sequence (built with the same options) as the reference (mutually exclusive with reference_sequence)." },
                "deviation_limit": { "type": "integer", "default": 50, "minimum": 0, "maximum": 1000 }
            }
        }
    })
}

/// JSON Schema for `step_pattern` on `kura_query_traces` (kept out of the big `json!` literal).
fn step_pattern_schema(pred: &Value) -> Value {
    json!({
        "type": "object",
        "additionalProperties": false,
        "description": "Ordered step pattern inside one trace (steps = spans by start time, then tree depth, then span hash). `sequence` elements are adjacent unless a gap sits between them; matching is linear in trace length. Hits carry step_match.steps = [{element, step_index, span_hash, start_time_ms}]. Example (tool fails, same tool retried within 3 steps, later submit ok, and no verify before the failure): {\"sequence\":[{\"step\":{\"span_type\":\"tool\",\"status\":\"error\"}},{\"gap\":{\"max_steps\":3}},{\"step\":{},\"same_tool_as_prev\":true},{\"gap\":{}},{\"step\":{\"tool_name\":\"submit\",\"status\":\"ok\"}}],\"absent\":[{\"step\":{\"tool_name\":\"verify\"},\"before\":0}]}",
        "properties": {
            "sequence": {
                "type": "array",
                "minItems": 1,
                "maxItems": 32,
                "description": "Each element sets exactly one of `step` or `gap`.",
                "items": {
                    "type": "object",
                    "additionalProperties": false,
                    "properties": {
                        "step": pred,
                        "gap": {
                            "type": "object",
                            "additionalProperties": false,
                            "description": "Skip any steps; {} means any number including none.",
                            "properties": {
                                "min_steps": { "type": "integer", "default": 0 },
                                "max_steps": { "type": "integer", "description": "Omit for unbounded." }
                            }
                        },
                        "min": { "type": "integer", "default": 1, "description": "Minimum consecutive repeats of `step` (0 = optional)." },
                        "max": { "type": "integer", "description": "Maximum repeats (default: same as min, or 1 when min is 0)." },
                        "or_more": { "type": "boolean", "description": "No upper bound on repeats (min or more)." },
                        "same_tool_as_prev": { "type": "boolean", "description": "First step must call the same tool as the last step of the preceding step element (at most one gap between)." },
                        "same_input_as_prev": { "type": "boolean", "description": "Like same_tool_as_prev, comparing the tool input/output hash." },
                        "repeat_same_tool": { "type": "boolean", "description": "Every repeat calls the same tool as the repeat before it." },
                        "repeat_same_input": { "type": "boolean", "description": "Every repeat has the same tool input/output hash as the repeat before it." }
                    }
                }
            },
            "among": pred,
            "anchor_start": { "type": "boolean", "description": "First element must start at the first step of the trace." },
            "anchor_end": { "type": "boolean", "description": "Last element must end at the last step of the trace." },
            "absent": {
                "type": "array",
                "maxItems": 16,
                "description": "No step matching `step` may occur strictly between sequence elements `after` and `before` (omit `after` = from trace start, omit `before` = to trace end).",
                "items": {
                    "type": "object",
                    "additionalProperties": false,
                    "properties": {
                        "step": pred,
                        "after": { "type": "integer" },
                        "before": { "type": "integer" }
                    },
                    "required": ["step"]
                }
            }
        },
        "required": ["sequence"]
    })
}

fn span_predicate_schema() -> Value {
    json!({
        "type": "object",
        "additionalProperties": false,
        "properties": {
            "agent": { "type": "string" },
            "status": { "type": "string" },
            "span_type": { "type": "string" },
            "tool_name": { "type": "string" },
            "model": { "type": "string" },
            "name": { "type": "string" },
            "min_duration_ms": { "type": "integer" },
            "max_duration_ms": { "type": "integer" },
            "min_input_tokens": { "type": "integer" },
            "min_cost_usd": { "type": "number" }
        }
    })
}

fn tool_definitions() -> Value {
    let pred = span_predicate_schema();
    let step_pattern = step_pattern_schema(&pred);
    let mut tools = json!([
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
            "description": "Run a complex text + metadata + JSON + score search over AI agent spans. Supports quoted phrases (completion:\"I cannot help with that\"), exact identifiers (tool:rate_limit_exceeded), wildcards (rate_limit*, *watchdog*), boolean AND/OR/NOT, metadata ranges (duration:>30s, cost:>0.05, start:>now-24h), JSON paths (attr.customer.tier:enterprise), and evaluator scores (score.correctness:<0.5, label:flagged, label.cluster:tool-timeout).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "q": { "type": "string", "description": "Search query string." },
                    "limit": { "type": "integer", "default": 20 },
                    "count": { "type": "string", "enum": ["exact", "bound", "none"], "default": "exact" },
                    "group_by": { "type": "string", "enum": ["agent", "status", "model", "provider", "tool_name", "span_type"] },
                    "return": { "type": "string", "enum": ["spans", "traces"], "default": "spans" },
                    "cursor": { "type": "string", "description": "next_cursor from the previous page; resend the same query with it to get the next page." },
                    "sample": {
                        "type": "object",
                        "additionalProperties": false,
                        "description": "Deterministic sample: the n matching traces with the lowest hash of (seed, trace_id); one hit per trace, same traces after compaction and restarts.",
                        "properties": { "n": { "type": "integer", "minimum": 1 }, "seed": { "type": "integer", "minimum": 0 } },
                        "required": ["n"]
                    }
                },
                "required": ["q"]
            }
        },
        {
            "name": "kura_aggregate",
            "description": "Compute time-bucketed and grouped aggregate analytics (counts, error rates, latency p50/p95/p99, token/cost sums, and per-key annotation score averages) across spans, traces, or threads directly from Kura sidecars without reading Parquet. For traces and threads grains, `q` and window bounds select complete entities (all spans of each matching trace/thread are rolled up, invariant to compaction) and bucket assignment uses each entity's earliest start timestamp.",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "q": { "type": "string", "description": "Optional Kura search query to filter matching spans (or select matching traces/threads)." },
                    "window_start_ms": { "type": "integer" },
                    "window_end_ms": { "type": "integer" },
                    "grain": { "type": "string", "enum": ["spans", "traces", "threads"], "default": "spans" },
                    "bucket": { "type": "string", "description": "Optional time bucket width: 1m, 5m, 15m, 1h, 6h, 1d, 7d, 30d." },
                    "group_by": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Up to 4 dimensions: agent, model, provider, tool_name, status, span_type, name, attr.<path>, or label.<key>."
                    },
                    "score_keys": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Up to 8 annotation score keys to average per bucket."
                    },
                    "sort_by": {
                        "type": "string",
                        "enum": ["count", "error_rate", "p95_duration_ms", "sum_cost_usd", "sum_tokens", "bucket_start_ms"],
                        "description": "Sort metric (defaults to bucket_start_ms when bucket is set, otherwise count)."
                    },
                    "limit": { "type": "integer", "default": 100 }
                }
            }
        },
        {
            "name": "kura_query_traces",
            "description": "Run agent-native tree and trajectory pattern queries over traces with zero Parquet reads: root/child predicates (e.g. root ok + any child tool error), per-trace tool call counts (search > 5), sub-agent handoff depth, ordered step sequences, ordered step patterns with repeats/gaps/back-references/absence (`step_pattern`), ordering checks (verify before submit), tool loop detection (same tool + same args N times), stuck-agent growing-token streaks, total cost threshold, and evaluator score filters.",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "agent": { "type": "string" },
                    "window_start_ms": { "type": "integer" },
                    "window_end_ms": { "type": "integer" },
                    "root": pred,
                    "any_child": pred,
                    "any_node": pred,
                    "no_node": pred,
                    "tool_count": {
                        "type": "object",
                        "additionalProperties": false,
                        "properties": {
                            "tool_name": { "type": "string" },
                            "min_count": { "type": "integer" },
                            "max_count": { "type": "integer" }
                        },
                        "required": ["tool_name"]
                    },
                    "min_depth": { "type": "integer" },
                    "min_handoff_depth": { "type": "integer" },
                    "sequence": { "type": "array", "items": pred },
                    "step_pattern": step_pattern,
                    "ordering": {
                        "type": "object",
                        "additionalProperties": false,
                        "properties": {
                            "first": pred,
                            "second": pred,
                            "must_precede": { "type": "boolean", "default": true },
                            "within_ms": { "type": "integer", "minimum": 0 }
                        },
                        "required": ["first", "second"]
                    },
                    "min_repeat_tool_loop": { "type": "integer" },
                    "stuck_agent": {
                        "type": "object",
                        "additionalProperties": false,
                        "properties": {
                            "min_growing_steps": { "type": "integer" },
                            "require_no_final_ok": { "type": "boolean", "default": false }
                        },
                        "required": ["min_growing_steps"]
                    },
                    "score_filter": {
                        "type": "object",
                        "additionalProperties": false,
                        "properties": {
                            "key": { "type": "string" },
                            "cmp": { "type": "string", "enum": ["lt", "lte", "gt", "gte", "eq"] },
                            "value": { "type": "number" },
                            "label": { "type": "string" }
                        }
                    },
                    "min_total_cost_usd": { "type": "number" },
                    "open": {
                        "type": "object",
                        "additionalProperties": false,
                        "description": "Match in-flight traces that have child spans but no root span yet. Optional idle_for_ms restricts to traces idle at least that long (stuck agents).",
                        "properties": {
                            "idle_for_ms": { "type": "integer" }
                        }
                    },
                    "limit": { "type": "integer", "default": 25 },
                    "cursor": { "type": "string", "description": "next_cursor from the previous page of the same query." }
                }
            }
        },
        {
            "name": "kura_query_threads",
            "description": "Find multi-turn agent sessions/threads matching frustration signals (repeated identical user prompts, conversations ending right after an error) or thread/trace annotation score and label filters.",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "agent": { "type": "string" },
                    "window_start_ms": { "type": "integer" },
                    "window_end_ms": { "type": "integer" },
                    "min_repeated_prompts": { "type": "integer" },
                    "ended_after_error": { "type": "boolean" },
                    "min_traces": { "type": "integer" },
                    "score_filter": {
                        "type": "object",
                        "additionalProperties": false,
                        "properties": {
                            "key": { "type": "string" },
                            "cmp": { "type": "string", "enum": ["lt", "lte", "gt", "gte", "eq"] },
                            "value": { "type": "number" },
                            "label": { "type": "string" }
                        }
                    },
                    "limit": { "type": "integer", "default": 25 },
                    "cursor": { "type": "string", "description": "next_cursor from the previous page of the same query." }
                }
            }
        },
        {
            "name": "kura_get_trace",
            "description": "Fetch spans (with full prompts, completions, tool I/O, attributes, capped at 500 spans) and attached annotations for one trace_id (ULID or 32-char OTel hex).",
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
            "description": "Rebuild a full multi-turn conversation thread in chronological turn order for one thread_id (capped at 500 spans).",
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
            "description": "Compare two trace trajectories step-by-step, returning the exact first divergence step, tool additions/removals, and token/cost/latency deltas. Pass align=true for a sequence-aligned diff (first divergence kind such as missing_step, extra_step, different_tool, status_changed, input_changed, plus a compact edit script).",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "trace_a": { "type": "string" },
                    "trace_b": { "type": "string" },
                    "align": { "type": "boolean", "default": false, "description": "Align the two step lists (longest common subsequence over span_type + tool_name + name) so an inserted or skipped step does not make everything after it look different. Adds `alignment` with first_divergence {index_a, index_b, kind, detail}, aligned_prefix_len, counts, and a run-length edit_script (equal / changed / delete / insert). Recommended when comparing a passing run (trace_a) with a failing run (trace_b)." }
                },
                "required": ["trace_a", "trace_b"]
            }
        },
        trace_variants_tool(),
        {
            "name": "kura_annotate",
            "description": "Attach a late evaluator score, label, or comment to an existing trace, span, or conversation thread (at least one of trace_id or thread_id is required; persisted atomically in CURRENT).",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "trace_id": { "type": "string" },
                    "span_id": { "type": "string" },
                    "thread_id": { "type": "string" },
                    "key": { "type": "string" },
                    "score": { "type": "number" },
                    "label": { "type": "string" },
                    "comment": { "type": "string" },
                    "source": { "type": "string", "default": "mcp-agent" },
                    "idempotency_key": { "type": "string" }
                },
                "required": ["key"]
            }
        },
        {
            "name": "kura_changes",
            "description": "Resumable change feed: committed spans after a position, oldest first, with full span content. Pass next_position back as `after` to continue without missing or repeating a span, across compaction and writer failover. settled_for_ms returns only traces whose newest span was ingested at least that long ago (whole traces for importers).",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "after": { "type": "string", "description": "next_position from the previous call; omit to start from the beginning." },
                    "q": { "type": "string", "description": "Optional search filter (same grammar as kura_search)." },
                    "limit": { "type": "integer", "default": 100, "maximum": 1000 },
                    "settled_for_ms": { "type": "integer", "minimum": 0 }
                }
            }
        },
        {
            "name": "kura_duckdb_view_sql",
            "description": "Return ready-to-run DuckDB CREATE OR REPLACE VIEW statements for kura_spans, kura_traces, and kura_threads (plus kura_annotations backed by /v1/annotations.parquet when source=http) over the exact live Parquet-polyglot .krun files in CURRENT.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "source": { "type": "string", "enum": ["http", "local", "s3"], "default": "local" },
                    "base_url": { "type": "string", "default": "http://127.0.0.1:18095" },
                    "view": { "type": "string", "default": "kura_spans" }
                }
            }
        }
    ]);
    if let Some(list) = tools.as_array_mut() {
        list.extend(crate::rules_mcp::tool_definitions());
    }
    tools
}

/// What the MCP caller may do. On HTTP `/mcp` this comes from the caller's token; stdio gets
/// full access because it runs as the local user with direct storage credentials.
#[derive(Clone, Copy, Debug)]
pub struct McpAccess {
    /// `kura_annotate` needs this (admin token on HTTP `/mcp`).
    pub allow_writes: bool,
    /// The HTTP server enforces tokens, so generated DuckDB HTTP SQL must carry one.
    pub auth_enforced: bool,
}

enum ToolCallErr {
    UnknownTool(String),
    Execution(String),
}

async fn execute_tool(
    engine: &Kura,
    name: &str,
    args: Value,
    access: McpAccess,
) -> Result<Value, ToolCallErr> {
    match name {
        "kura_stats" => serde_json::to_value(engine.stats().await).map_err(|e| ToolCallErr::Execution(e.to_string())),
        "kura_search" => {
            let req: PagedSearchRequest = serde_json::from_value(args)
                .map_err(|e| ToolCallErr::Execution(format!("invalid kura_search args: {e}")))?;
            let resp = engine.search_paged(&req).await.map_err(|e| ToolCallErr::Execution(e.to_string()))?;
            serde_json::to_value(resp).map_err(|e| ToolCallErr::Execution(e.to_string()))
        }
        "kura_changes" => {
            let req: ChangesRequest = serde_json::from_value(args)
                .map_err(|e| ToolCallErr::Execution(format!("invalid kura_changes args: {e}")))?;
            let resp = engine.changes(&req).await.map_err(|e| ToolCallErr::Execution(e.to_string()))?;
            serde_json::to_value(resp).map_err(|e| ToolCallErr::Execution(e.to_string()))
        }
        "kura_aggregate" => {
            let req: AggregateRequest = serde_json::from_value(args)
                .map_err(|e| ToolCallErr::Execution(format!("invalid kura_aggregate args: {e}")))?;
            let resp = engine
                .aggregate(&req)
                .await
                .map_err(|e| ToolCallErr::Execution(e.to_string()))?;
            serde_json::to_value(resp).map_err(|e| ToolCallErr::Execution(e.to_string()))
        }
        "kura_query_traces" => {
            let req: TracePatternQuery = serde_json::from_value(args)
                .map_err(|e| ToolCallErr::Execution(format!("invalid kura_query_traces args: {e}")))?;
            let resp = engine
                .query_traces(&req)
                .await
                .map_err(|e| ToolCallErr::Execution(e.to_string()))?;
            serde_json::to_value(resp).map_err(|e| ToolCallErr::Execution(e.to_string()))
        }
        "kura_query_threads" => {
            let req: ThreadPatternQuery = serde_json::from_value(args)
                .map_err(|e| ToolCallErr::Execution(format!("invalid kura_query_threads args: {e}")))?;
            let resp = engine
                .query_threads(&req)
                .await
                .map_err(|e| ToolCallErr::Execution(e.to_string()))?;
            serde_json::to_value(resp).map_err(|e| ToolCallErr::Execution(e.to_string()))
        }
        "kura_get_trace" => {
            let tid_str = args
                .get("trace_id")
                .and_then(Value::as_str)
                .ok_or_else(|| ToolCallErr::Execution("missing trace_id".to_string()))?;
            let tid = TraceId::parse(tid_str).map_err(|e| ToolCallErr::Execution(e.to_string()))?;
            let spans = engine
                .query_trace_detail(tid)
                .await
                .map_err(|e| ToolCallErr::Execution(e.to_string()))?;
            let total_spans = spans.len();
            let truncated = total_spans > MAX_MCP_SPANS_RETURNED;
            let wire_spans: Vec<SpanDetailWireOut> = spans
                .into_iter()
                .take(MAX_MCP_SPANS_RETURNED)
                .map(SpanDetailWireOut::from)
                .collect();
            let annotations = engine
                .list_annotations(Some(tid_str), None, None)
                .await
                .map_err(|e| ToolCallErr::Execution(e.to_string()))?;
            let spans_val =
                serde_json::to_value(wire_spans).map_err(|e| ToolCallErr::Execution(e.to_string()))?;
            let anns_val =
                serde_json::to_value(annotations).map_err(|e| ToolCallErr::Execution(e.to_string()))?;
            Ok(json!({
                "trace_id": tid.to_ulid_string(),
                "total_spans": total_spans,
                "span_count": spans_val.as_array().map_or(0, Vec::len),
                "truncated": truncated,
                "spans": spans_val,
                "annotations": anns_val,
            }))
        }
        "kura_get_thread" => {
            let th_str = args
                .get("thread_id")
                .and_then(Value::as_str)
                .ok_or_else(|| ToolCallErr::Execution("missing thread_id".to_string()))?;
            let spans = engine
                .query_thread_detail(&ThreadId(th_str.to_string()))
                .await
                .map_err(|e| ToolCallErr::Execution(e.to_string()))?;
            let total_spans = spans.len();
            let truncated = total_spans > MAX_MCP_SPANS_RETURNED;
            let wire_spans: Vec<SpanDetailWireOut> = spans
                .into_iter()
                .take(MAX_MCP_SPANS_RETURNED)
                .map(SpanDetailWireOut::from)
                .collect();
            let annotations = engine
                .list_annotations(None, Some(th_str), None)
                .await
                .map_err(|e| ToolCallErr::Execution(e.to_string()))?;
            let spans_val =
                serde_json::to_value(wire_spans).map_err(|e| ToolCallErr::Execution(e.to_string()))?;
            let anns_val =
                serde_json::to_value(annotations).map_err(|e| ToolCallErr::Execution(e.to_string()))?;
            Ok(json!({
                "thread_id": th_str,
                "total_spans": total_spans,
                "span_count": spans_val.as_array().map_or(0, Vec::len),
                "truncated": truncated,
                "spans": spans_val,
                "annotations": anns_val,
            }))
        }
        "kura_trace_variants" => {
            let req: TraceVariantsRequest = serde_json::from_value(args)
                .map_err(|e| ToolCallErr::Execution(format!("invalid kura_trace_variants args: {e}")))?;
            let resp = engine.trace_variants(&req).await.map_err(|e| ToolCallErr::Execution(e.to_string()))?;
            serde_json::to_value(resp).map_err(|e| ToolCallErr::Execution(e.to_string()))
        }
        "kura_diff_traces" => {
            let req: TraceDiffRequest = serde_json::from_value(args)
                .map_err(|e| ToolCallErr::Execution(format!("invalid kura_diff_traces args: {e}")))?;
            let resp = engine
                .diff_traces(&req)
                .await
                .map_err(|e| ToolCallErr::Execution(e.to_string()))?;
            serde_json::to_value(resp).map_err(|e| ToolCallErr::Execution(e.to_string()))
        }
        "kura_annotate" => {
            if !access.allow_writes {
                return Err(ToolCallErr::Execution(
                    "forbidden: kura_annotate requires an admin token on HTTP /mcp".into(),
                ));
            }
            let inp: AnnotationInput = serde_json::from_value(args)
                .map_err(|e| ToolCallErr::Execution(format!("invalid kura_annotate args: {e}")))?;
            let receipt = engine
                .add_annotations(vec![inp])
                .await
                .map_err(|e| ToolCallErr::Execution(e.to_string()))?;
            serde_json::to_value(receipt).map_err(|e| ToolCallErr::Execution(e.to_string()))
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
                .duckdb_view_sql(source, base_url, view).await
                .map_err(|e| ToolCallErr::Execution(e.to_string()))?;
            let sql = crate::auth::with_duckdb_auth(sql, source, base_url, access.auth_enforced);
            Ok(json!({ "sql": sql }))
        }
        other => match crate::rules_mcp::execute(engine, other, args, access.allow_writes).await {
            Some(res) => res.map_err(ToolCallErr::Execution),
            None => Err(ToolCallErr::UnknownTool(format!("unknown MCP tool '{other}'"))),
        },
    }
}

/// Handle one MCP JSON-RPC 2.0 request object (with writes enabled; used by `--mcp-stdio` and tests).
pub async fn handle_rpc_value(engine: &Kura, req: Value) -> Option<Value> {
    handle_rpc_value_with_auth(engine, req, true).await
}

/// Handle one MCP JSON-RPC 2.0 request object with writes allowed or refused.
pub async fn handle_rpc_value_with_auth(
    engine: &Kura,
    req: Value,
    allow_writes: bool,
) -> Option<Value> {
    handle_rpc_value_with_access(engine, req, McpAccess { allow_writes, auth_enforced: false }).await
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
