---
name: kura-debug
description: Investigate AI agent failures, latency or cost spikes, tool loops, stuck agents, and regressions stored in Kura via MCP tools or HTTP API (with DuckDB SQL fallback). Use when debugging broken traces, comparing passing vs. failing runs, triaging error spikes, or labeling root causes.
---

# Kura debug

Investigate agent failures in Kura using a **cheap-to-deep funnel**: slice with zero-Parquet sidecars first, pinpoint structural divergence second, and pull wide prompt/tool payloads only for the specific traces that explain the bug. Consult [`references/query-cheatsheet.md`](references/query-cheatsheet.md) for search operators, trajectory rules, and HTTP curl equivalents.

## 1. Orient and pick transport

Use Kura's MCP tools (`kura_stats`, `kura_aggregate`, `kura_query_traces`, `kura_query_threads`, `kura_search`, `kura_diff_traces`, `kura_get_trace`, `kura_get_thread`, `kura_annotate`, `kura_duckdb_view_sql`) when connected. Otherwise call Kura's HTTP API (`KURA_URL`, default `http://127.0.0.1:18095`), passing `-H "Authorization: Bearer $KURA_READ_TOKEN"` (or an admin token) whenever the server has tokens configured or listens off loopback; writing annotations needs an admin token.

Call `kura_stats` (or `GET /v1/stats`) first to confirm data exists and record `total_rows`, `live_runs`, and `generation`.

**Done when:** you know the transport works and the store is non-empty.

## 2. Isolate the spike with sidecar rollups

Run `kura_aggregate` (or `POST /v1/aggregate`) before pulling individual spans:

- Use `grain: "traces"` (or `"threads"` for multi-turn sessions) so Kura rolls up complete entities cleanly across compaction.
- Add `bucket` (`"15m"`, `"1h"`, or `"1d"`) and `group_by` (up to 4 dimensions: `agent`, `model`, `provider`, `tool_name`, `status`, `attr.<path>`, `label.<key>`).
- Sort by `error_rate`, `p95_duration_ms`, `sum_cost_usd`, or `sum_tokens` to identify the exact time window, agent, model, or customer segment that degraded.

**Done when:** you have a concrete scope (`agent`, time window, model, or tool) for the anomaly.

## 3. Hunt structural failure patterns before raw text

Agent bugs frequently hide behind `ok` root spans or retry storms. Pick the narrowest zero-Parquet query that matches the symptom:

- **Silent child failures:** `kura_query_traces` with `root: {"status": "ok"}` and `any_child: {"span_type": "tool", "status": "error"}`.
- **Tool retry loops:** `kura_query_traces` with `min_repeat_tool_loop: 3`.
- **Stuck growing-token agents or runaway spend:** `kura_query_traces` with `stuck_agent: {"min_growing_steps": 4, "require_no_final_ok": true}` or `min_total_cost_usd`.
- **In-flight or stalled runs:** `kura_query_traces` with `open: {"idle_for_ms": 600000}`.
- **Missing safety step:** `kura_query_traces` with `ordering: {"first": ..., "second": ..., "must_precede": false}` (add `within_ms` for "within N ms"). Existing rule verdicts: `kura_search` with `label.rule:<name>:violation`; `kura_list_rules` lists the saved rules.
- **Ordered behaviour (failed then retried, N identical calls in a row, a step that never happened before/after another):** `kura_query_traces` with `step_pattern` (see `references/query-cheatsheet.md`); hits return the matched `step_index` positions in `step_match`.
- **Frustrated multi-turn sessions:** `kura_query_threads` with `min_repeated_prompts: 2` or `ended_after_error: true`.
- **Known error text, refusal phrases, JSON attrs, or scores:** `kura_search` with `"return": "traces"` (use `"count": "bound"` when sampling large stores quickly). Remember boolean operators `AND`, `OR`, `NOT` must be uppercase.

**Done when:** you have 1–3 concrete failing `trace_id`s (or `thread_id`s) and, when investigating a regression, 1 passing baseline `trace_id` for the same agent.

## 4. Diff first, then read full spans

When you have a passing trace and a failing trace, call `kura_diff_traces` (`POST /v1/traces/diff`) with `"align": true` before reading full payloads. `alignment.first_divergence` gives the step in each run and the kind of difference (`missing_step`, `extra_step`, `different_tool`, `status_changed`, `input_changed`). It returns `first_divergence_step`, `divergence_reason`, `tools_added`, `tools_removed`, and latency/token/cost deltas without dumping megabytes of text into context.

Then call `kura_get_trace` (or `kura_get_thread` if the bug spans turns) on the targeted failing ID and inspect the prompt, completion, `tool_io_text`, and `attributes_json` around the failing step. Note that MCP caps returned spans at 500 (`truncated: true`); for larger traces, stream via `GET /v1/traces/{id}?detail=true`.

**Done when:** you can point to the exact span, step index, and concrete failure mechanism (error message, malformed tool argument, bad prompt, or loop trigger).

## 5. Use DuckDB for complex SQL, or annotate findings

- **Cross-trace joins, custom percentiles, or regex/window SQL:** call `kura_duckdb_view_sql` (`GET /v1/duckdb/view.sql`) and query `kura_spans`, `kura_traces`, `kura_threads`, and `kura_annotations` directly in `duckdb`.
- **Live watch during reproduction:** subscribe to `GET /v1/tail?q=<search_expr>` (watch for `event: gap` if batches exceed 500 spans).
- **Persist triage labels (when requested and writable):** call `kura_annotate` or `POST /v1/annotations` targeting `trace_id`, `span_id`, or `thread_id` with a deterministic `idempotency_key`. (A `--read-only` stdio MCP process cannot write; use HTTP `POST /v1/annotations` or HTTP `POST /mcp` with admin auth.)

## Report format

Always ground your conclusion in verifiable Kura evidence:
- **Scope:** affected trace/thread count, time window, error rate, and cost or latency impact.
- **Concrete example:** exact `trace_id` (and `thread_id` if multi-turn), `first_divergence_step` if diffed, and the failing span name + key snippet.
- **Root cause and next action:** what actually failed and the concrete code, prompt, tool, or config fix.
