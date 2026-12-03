# Kura query cheat sheet

## `POST /v1/search` / `kura_search` grammar

- Boolean keywords `AND`, `OR`, `NOT` are **case-sensitive uppercase**. Precedence: `OR` < `AND` (or space) < `NOT` / `-` < `(...)`.
- All text and metadata matching is case-insensitive.
- Quoting `"exact phrase"` verifies exact substring match against Parquet text.
- Wildcards: `prefix*` (FST prefix scan), `*infix*` (min 3 chars inside `*...*`). Compound identifiers like `rate_limit_exceeded` and `claude-sonnet-4-6` match directly.

| Filter | Examples |
| :--- | :--- |
| Text scopes | `prompt:"summarize"`, `completion:"cannot help"`, `tool:rate_limit*`, `error:timeout` (`status:error AND timeout`) |
| Exact metadata | `agent:code-reviewer`, `status:timeout`, `model:claude-sonnet-4-6`, `provider:anthropic`, `tool_name:github_pr_diff`, `span_type:tool`, `name:agent.run` |
| Duration (`ms`,`s`,`m`,`h`,`d`) | `duration:>30s`, `duration:>=500ms` |
| Start time (`now`, `now-<dur>`, epoch ms) | `start:>now-6h`, `start:>=now-7d` |
| Tokens & cost | `tokens:>8000`, `input_tokens:>4000`, `output_tokens:<50`, `cost:>0.05` |
| JSON attributes | `attr.customer.tier:enterprise` |
| Annotations | `score.correctness:<0.5`, `label:flagged`, `label.swarm:user_frustrated:yes`, `has:annotation` |

## HTTP equivalents (when MCP is not connected)

Set `KURA_URL="${KURA_URL:-http://127.0.0.1:18095}"`. When auth is enabled, add `-H "Authorization: Bearer $KURA_READ_TOKEN"` on read routes (`/v1/aggregate`, `/v1/export`, `/v1/tail`, `GET /v1/annotations`). Writing annotations (`POST /v1/annotations`) needs `$KURA_ADMIN_TOKEN`.

### Sidecar rollup (`POST /v1/aggregate`)

```bash
curl -sf "$KURA_URL/v1/aggregate" \
  -H 'content-type: application/json' \
  -d '{
    "q": "start:>now-24h",
    "grain": "traces",
    "bucket": "1h",
    "group_by": ["agent", "model"],
    "score_keys": ["correctness"],
    "sort_by": "error_rate",
    "limit": 50
  }'
```

`grain`: `"spans"` | `"traces"` | `"threads"`.
`bucket`: `1m`..`30d` (e.g. `1m`, `5m`, `15m`, `1h`, `6h`, `1d`).
`group_by` (max 4): `agent`, `model`, `provider`, `tool_name`, `status`, `span_type`, `name`, `attr.<path>`, `label.<key>`.
`sort_by`: `count`, `error_rate`, `p95_duration_ms`, `sum_cost_usd`, `sum_tokens`, `bucket_start_ms`.

### Trajectory pattern query (`POST /v1/traces/query`)

```bash
curl -sf "$KURA_URL/v1/traces/query" \
  -H 'content-type: application/json' \
  -d '{
    "root": {"status": "ok"},
    "any_child": {"span_type": "tool", "status": "error"},
    "limit": 25
  }'
```

Other top-level fields (all optional): `agent`, `window_start_ms`, `window_end_ms`, `any_node`, `no_node`, `tool_count: {"tool_name": "...", "min_count": 3, "max_count": 10}`, `min_depth`, `min_handoff_depth`, `sequence: [SpanPredicate...]`, `step_pattern: {"sequence": [{"step": SpanPredicate, "min": 1, "or_more": false, "same_tool_as_prev": false} | {"gap": {"max_steps": 3}}], "among": SpanPredicate, "anchor_start": false, "anchor_end": false, "absent": [{"step": SpanPredicate, "after": 0, "before": 2}]}` (ordered steps with repeats, gaps, back-references, and absence; hits carry `step_match`), `ordering: {"first": ..., "second": ..., "must_precede": false}`, `min_repeat_tool_loop`, `stuck_agent: {"min_growing_steps": 4, "require_no_final_ok": true}`, `score_filter: {"key": "...", "cmp": "lt|lte|gt|gte|eq", "value": 0.5, "label": "..."}`, `min_total_cost_usd`, `open: {"idle_for_ms": 600000}`.

`SpanPredicate` fields: `agent`, `status`, `span_type`, `tool_name`, `model`, `name`, `min_duration_ms`, `max_duration_ms`, `min_input_tokens`, `min_cost_usd`.

### Thread frustration query (`POST /v1/threads/query`)

```bash
curl -sf "$KURA_URL/v1/threads/query" \
  -H 'content-type: application/json' \
  -d '{"min_repeated_prompts": 2, "ended_after_error": true, "limit": 25}'
```

### Diff and full fetch

```bash
curl -sf "$KURA_URL/v1/traces/diff" \
  -H 'content-type: application/json' \
  -d '{"trace_a": "<good_id>", "trace_b": "<bad_id>", "align": true}'

curl -sf "$KURA_URL/v1/traces/<trace_id>?detail=true"
curl -sf "$KURA_URL/v1/threads/<thread_id>?detail=true"
```

### DuckDB zero-ETL fallback

```bash
duckdb -c "$(curl -sf "$KURA_URL/v1/duckdb/view.sql")" \
       -c "SELECT root_agent, count(*) AS traces, sum(has_error::int) AS err_traces, round(sum(total_cost_usd), 4) AS cost FROM kura_traces GROUP BY 1"
```

Views created: `kura_spans`, `kura_traces`, `kura_threads`, `kura_annotations` (active when `source=http`).
