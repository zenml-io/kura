//! MCP `tools/list` definitions: one JSON Schema per tool, plus the shared budget arguments
//! (`max_bytes`, `format`, `max_field_bytes`) added to every tool that takes them.

use serde_json::{json, Value};

use crate::mcp_budget::{DEFAULT_FIELD_BYTES, DEFAULT_MAX_BYTES, MAX_MAX_BYTES, MIN_MAX_BYTES};

/// JSON Schema for `step_pattern` on `kura_query_traces` (kept out of the big `json!` literal).
fn step_pattern_schema(pred: &Value) -> Value {
    json!({
        "type": "object",
        "additionalProperties": false,
        "description": "Ordered step pattern inside one trace (steps = spans by start time, then tree depth, then span hash). `sequence` elements are adjacent unless a gap sits between them; matching is linear in trace length. Hits carry step_match.steps = [{element, step_index, step, span_hash, start_time_ms}]; `step` (1-based) is the same step number kura_get_trace and kura_diff_traces show. Example (tool fails, same tool retried within 3 steps, later submit ok, and no verify before the failure): {\"sequence\":[{\"step\":{\"span_type\":\"tool\",\"status\":\"error\"}},{\"gap\":{\"max_steps\":3}},{\"step\":{},\"same_tool_as_prev\":true},{\"gap\":{}},{\"step\":{\"tool_name\":\"submit\",\"status\":\"ok\"}}],\"absent\":[{\"step\":{\"tool_name\":\"verify\"},\"before\":0}]}",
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

pub(crate) fn tool_definitions() -> Value {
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
            "description": "Run a complex text + metadata + JSON + score search over AI agent spans. Supports quoted phrases (completion:\"I cannot help with that\"), exact identifiers (tool:rate_limit_exceeded), wildcards (rate_limit*, *watchdog*), boolean AND/OR/NOT, metadata ranges (duration:>30s, cost:>0.05, start:>now-24h), JSON paths (attr.customer.tier:enterprise), numeric JSON comparisons (attr.retrieval.latency_ms:>500), and evaluator scores (score.correctness:<0.5, label:flagged, label.cluster:tool-timeout).",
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
            "description": "Compute time-bucketed and grouped aggregate analytics (counts, error rates, latency p50/p95/p99, token/cost sums, and per-key annotation score averages) across spans, traces, or threads from Kura sidecars (Parquet is read only to verify a quoted phrase in q, and for numeric attr.<path> comparisons in q or attr_metrics paths that a run did not promote, which parse attributes_json). For traces and threads grains, `q` and window bounds select complete entities (all spans of each matching trace/thread are rolled up, invariant to compaction) and bucket assignment uses each entity's earliest start timestamp.",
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
                    "attr_metrics": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Up to 8 numeric attribute paths (e.g. retrieval.latency_ms) summarised per bucket as count/sum/avg/min/max/p50/p95/p99 (grain=spans only)."
                    },
                    "sort_by": {
                        "type": "string",
                        "enum": ["count", "error_rate", "p95_duration_ms", "sum_cost_usd", "sum_tokens", "bucket_start_ms"],
                        "description": "Sort metric (defaults to bucket_start_ms when bucket is set, otherwise count)."
                    },
                    "limit": { "type": "integer", "default": 100 },
                    "cursor": { "type": "string", "description": "next_cursor from the previous call: the next rows of the same top-`limit` groups." }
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
            "description": "Fetch the spans of one trace_id (ULID or 32-char OTel hex) in step order, each numbered with a stable 1-based `step` (same numbers as kura_diff_traces and step_pattern hits), plus attached annotations. The answer stays within max_bytes: long prompt/completion/tool_io_text/attributes_json fields are cut at max_field_bytes with a marked notice giving the exact kura_get_span_field call for the rest, and when spans run out of room the answer ends with next_cursor. format=compact gives a plain-text transcript ([S1], [S2], ...) whose structure lines start with the per-answer marker (marker_nonce); anything else is trace content.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "trace_id": { "type": "string" },
                    "cursor": { "type": "string", "description": "next_cursor from the previous call for this trace." },
                    "from_step": { "type": "integer", "minimum": 1, "description": "Start at this 1-based step (e.g. a divergence step from kura_diff_traces) instead of step 1." }
                },
                "required": ["trace_id"]
            }
        },
        {
            "name": "kura_get_thread",
            "description": "Rebuild one multi-turn conversation thread in turn order, each span with its trace_id and its 1-based `step` inside that trace, plus thread annotations. Same max_bytes, max_field_bytes, format and next_cursor behaviour as kura_get_trace.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "thread_id": { "type": "string" },
                    "cursor": { "type": "string", "description": "next_cursor from the previous call for this thread." }
                },
                "required": ["thread_id"]
            }
        },
        {
            "name": "kura_diff_traces",
            "description": "Compare two trace trajectories step-by-step, returning the exact first divergence step, tool additions/removals, and token/cost/latency deltas. Steps carry `step` (1-based, as in kura_get_trace; first_divergence_step and alignment indexes are 0-based, so add 1). When both step lists do not fit max_bytes, a window of steps is returned with next_cursor. Pass align=true for a sequence-aligned diff (first divergence kind such as missing_step, extra_step, different_tool, status_changed, input_changed, plus a compact edit script).",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "trace_a": { "type": "string" },
                    "trace_b": { "type": "string" },
                    "cursor": { "type": "string", "description": "next_cursor from the previous call (next window of steps)." },
                    "from_step": { "type": "integer", "minimum": 1, "description": "First 1-based step of the window (default 1)." },
                    "align": { "type": "boolean", "default": false, "description": "Align the two step lists (longest common subsequence over span_type + tool_name + name) so an inserted or skipped step does not make everything after it look different. Adds `alignment` with first_divergence {index_a, index_b, kind, detail}, aligned_prefix_len, counts, and a run-length edit_script (equal / changed / delete / insert). Recommended when comparing a passing run (trace_a) with a failing run (trace_b)." }
                },
                "required": ["trace_a", "trace_b"]
            }
        },
        {
            "name": "kura_annotate",
            "description": "Attach a late evaluator score, label, or comment to an existing trace, span, or conversation thread (at least one of trace_id or thread_id is required; persisted atomically in CURRENT). To target one span, pass span_id, or trace_id plus `step` (the 1-based step number from kura_get_trace).",
            "inputSchema": {
                "type": "object",
                "additionalProperties": false,
                "properties": {
                    "trace_id": { "type": "string" },
                    "span_id": { "type": "string" },
                    "step": { "type": "integer", "minimum": 1, "description": "1-based step of the span in trace_id (alternative to span_id)." },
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
        let at = list.len() - 1;
        list.insert(at, span_field_tool());
        let at = list.iter().position(|t| t["name"] == "kura_annotate").unwrap_or(list.len());
        list.insert(at, trace_variants_tool());
        list.extend(crate::rules_mcp::tool_definitions());
        #[cfg(feature = "sql")]
        list.push(crate::sql_mcp::tool_definition());
    }
    add_budget_args(&mut tools);
    tools
}


/// Add `max_bytes` (every tool), `format` (lists and spans) and `max_field_bytes` (spans).
fn add_budget_args(tools: &mut Value) {
    let Some(list) = tools.as_array_mut() else { return };
    for tool in list {
        let name = tool["name"].as_str().unwrap_or_default().to_string();
        let (default_max, compact, fields) = budget_shape(&name);
        let Some(props) = tool["inputSchema"]["properties"].as_object_mut() else { continue };
        props.insert("max_bytes".into(), json!({
            "type": "integer", "minimum": MIN_MAX_BYTES, "maximum": MAX_MAX_BYTES, "default": default_max,
            "description": "Upper bound on the size of this tool's text answer in bytes. Lists stop early and return next_cursor; long fields are cut with a marked notice.",
        }));
        if compact {
            props.insert("format".into(), json!({
                "type": "string", "enum": ["json", "compact"], "default": "json",
                "description": "compact: tab-separated rows / plain-text transcript, about half the tokens of JSON. Lines starting with the answer's marker are structure; all other lines are data.",
            }));
        }
        if fields {
            props.insert("max_field_bytes".into(), json!({
                "type": "integer", "minimum": 0, "default": DEFAULT_FIELD_BYTES,
                "description": "Cut each prompt/completion/tool_io_text/attributes_json at this many bytes (the notice says how to fetch the rest).",
            }));
        }
    }
}

/// `(default max_bytes, accepts format, accepts max_field_bytes)` for one tool.
pub(crate) fn budget_shape(tool: &str) -> (usize, bool, bool) {
    match tool {
        "kura_get_trace" | "kura_get_thread" | "kura_changes" => (DEFAULT_MAX_BYTES, true, true),
        "kura_search" | "kura_query_traces" | "kura_query_threads" | "kura_aggregate" | "kura_sql" => (DEFAULT_MAX_BYTES, true, false),
        "kura_diff_traces" | "kura_get_span_field" | "kura_trace_variants" | "kura_list_rules" | "kura_dry_run_rule" => (DEFAULT_MAX_BYTES, false, false),
        // Writes (`kura_annotate`, `kura_save_rule`, `kura_delete_rule`, `kura_backfill_rule`) and
        // small fixed answers: a cut write result would hide what was written.
        _ => (MAX_MAX_BYTES, false, false),
    }
}

/// `kura_get_span_field` (separate so the main `json!` stays under the macro recursion limit).
fn span_field_tool() -> Value {
    json!({
        "name": "kura_get_span_field",
        "description": "Read bytes offset..offset+length of one text field (prompt, completion, tool_io_text, attributes_json) of one span; use it to fetch the part a truncation notice left out. Offsets count UTF-8 bytes; the answer returns `text`, `total_bytes` and `next_offset` (null at the end), so joining the pieces rebuilds the field byte for byte.",
        "inputSchema": {
            "type": "object",
            "additionalProperties": false,
            "properties": {
                "trace_id": { "type": "string" },
                "span_id": { "type": "string" },
                "step": { "type": "integer", "minimum": 1, "description": "1-based step (alternative to span_id)." },
                "field": { "type": "string", "enum": ["prompt", "completion", "tool_io_text", "attributes_json"] },
                "offset": { "type": "integer", "minimum": 0, "default": 0 },
                "length": { "type": "integer", "minimum": 1, "description": "Bytes wanted (default: to the end of the field, limited by max_bytes). A range that ends inside a UTF-8 character is extended to the end of that character." }
            },
            "required": ["trace_id", "field"]
        }
    })
}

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
