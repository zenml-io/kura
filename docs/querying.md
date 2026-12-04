# Query, analyze, and export traces

Kura gives you six ways to read stored traces, depending on the question you are answering:

- `POST /v1/search` for keyword, phrase, metadata, JSON attribute, and annotation search.
- `POST /v1/aggregate` for fast sidecar-only counts, error rates, latency percentiles, costs, and score averages.
- `POST /v1/traces/query`, `POST /v1/threads/query`, `POST /v1/traces/diff`, and `POST /v1/traces/variants` for agent failure patterns, trajectory comparisons, and the most common (and rarest) step orders.
- `GET /v1/traces/{trace_id}` and `GET /v1/threads/{thread_id}` for streaming full span payloads.
- `GET /v1/tail` for watching newly committed spans live over Server-Sent Events (SSE).
- `GET /v1/duckdb/view.sql` and `POST /v1/export` for ad-hoc SQL and eval dataset exports.

> **Auth note:** When Kura listens off loopback or has any token configured, every route on this page needs `Authorization: Bearer <token>` with a `read` token (or an `annotate`, `rules` or `admin` token, which cover `read`); writing annotations needs `annotate` or `admin`. The examples omit the header for an open loopback server. See [Lock down authentication](operations.md#lock-down-authentication).

## Search spans and traces

`POST /v1/search` combines full-text search, metadata comparisons, JSON attribute filters, and evaluator scores in one query string `q`.

```bash
curl -s http://127.0.0.1:18095/v1/search \
  -H 'content-type: application/json' \
  -d '{
    "q": "completion:\"I cannot help with that\" AND model:claude-sonnet-4-6 AND duration:>2s AND attr.customer.tier:enterprise",
    "limit": 20,
    "count": "exact",
    "group_by": "agent",
    "return": "spans"
  }'
```

Key query patterns:

- **Boolean operators:** Use uppercase `AND`, `OR`, and `NOT` (or `-term`), plus parentheses `(...)`. Adjacent terms imply `AND`.
- **Text scopes:** Narrow text search to one column with `prompt:`, `completion:`, or `tool:`. Use `error:<term>` as shorthand for `status:error AND <term>`.
- **Exact phrases and wildcards:** Wrap multi-word phrases in double quotes (`"rate limit exceeded"`). Use `prefix*` for prefix scans and `*infix*` for substring scans (minimum 3 characters inside `*...*`). Compound identifiers such as `rate_limit_exceeded` and `claude-sonnet-4-6` match directly from the index.
- **JSON-encoded text:** In a prompt stored as JSON, a line break is the two characters `\n`. Kura reads `\n`, `\r` and `\t` as word breaks, so `prompt:hello` finds `"line1\nhello"` and `prompt:nhello` does not. `*infix*` and quoted phrases still match the raw characters (`*nhello*` finds it). An escaped backslash stays a backslash: `C:\\new` holds the word `new`. Pre-upgrade WAL runs get the new tokenization when compacted; already-compacted pre-upgrade runs keep their old tokens until re-ingested.
- **Metadata filters:** Filter exact strings with `agent:`, `status:`, `model:`, `provider:`, `tool_name:`, `span_type:`, and `name:`. Compare numbers with `>`, `>=`, `<`, `<=`, or `=` on `duration:` (`ms`, `s`, `m`, `h`, `d`), `start:` (`now-24h` or epoch ms), `tokens:`, `input_tokens:`, `output_tokens:`, and `cost:`.
- **JSON attributes:** Filter any leaf value inside `attributes_json` with `attr.<path>:<value>`, such as `attr.customer.tier:enterprise`, and compare numeric attributes with `attr.<path>:<cmp><number>`, such as `attr.retrieval.latency_ms:>500` (see [Custom attributes](instrumentation.md#custom-attributes)).
- **Evaluator annotations:** Filter by score (`score.correctness:<0.5`), any label (`label:flagged`), a key-scoped label (`label.swarm:user_frustrated:yes`), or presence (`has:annotation`).

Set `"return": "traces"` to deduplicate hits by trace ID. Set `"count": "bound"` or `"none"` when you only need top hits and want to skip exact full-corpus counting.

When more hits exist than `limit`, the response carries `next_cursor`. Send the same body again with `"cursor": "<next_cursor>"` to get the next page; see [Page through every result](#page-through-every-result). Add `"sample": {"n": 500, "seed": 42}` to get a repeatable random sample of matching traces instead of the newest ones.

See [the search grammar reference](reference.md#search-query-grammar) for every operator and edge case.

## Page through every result

`POST /v1/search`, `POST /v1/traces/query`, `POST /v1/threads/query` and `POST /v1/export` all page the same way. Each response that has more results carries an opaque `next_cursor`. Resend the **same request body** with `"cursor"` set to it, and stop when a response has no `next_cursor`.

```bash
# Page through every tool error, 500 spans at a time
body='{"q": "status:error AND span_type:tool", "limit": 500, "count": "none"}'
cursor=""
while :; do
  page=$(curl -s http://127.0.0.1:18095/v1/search -H 'content-type: application/json' \
    -d "$(echo "$body" | jq --arg c "$cursor" 'if $c == "" then . else . + {cursor: $c} end')")
  echo "$page" | jq -c '.hits[]'
  cursor=$(echo "$page" | jq -r '.next_cursor // empty')
  [ -z "$cursor" ] && break
done
```

What a cursor guarantees:

- **Every matching row exactly once.** A cursor stores the last returned sort key (search: `start_time_ms` newest first, then `span_id`, then `trace_id`; trace queries: `start_time_ms`, `trace_id`; thread queries: `last_start_ms`, `thread_id`), never a file or row offset. Compaction between two pages changes nothing.
- **Bound to its query.** The cursor holds a hash of the request without `cursor` and `limit`. Sending it with a different `q`, filter, `return` mode or `sample`, or to a different endpoint, fails with `400`. You may change `limit` between pages.
- **Same clock on every page.** The cursor also holds the time page 1 was evaluated at, so relative filters such as `start:>now-1h` (and `open` trace rules) cover the same window on every page.
- **One pass.** Spans that arrive during the pass with a newer start time sort before the cursor and are not returned; use the [change feed](#follow-new-spans-with-the-change-feed) to pick them up. In `"return": "traces"` mode, a trace whose newest match arrives mid-pass moves before the cursor the same way.
- Pages can be shorter than `limit`; only a missing `next_cursor` means you are done. On later search pages `total_matches` still counts the whole query, except for `"return": "spans"` with `"count": "none"`, where it only covers what is left.

### Repeatable samples

`"sample": {"n": 500, "seed": 42}` on `POST /v1/search` or `POST /v1/export` keeps the `n` matching traces with the lowest `BLAKE3(seed, trace_id)`. The result depends only on the data and the seed: the same traces come back after compaction, after a restart, and on a replica, so two evaluation runs can score exactly the same sample. Search returns one hit per sampled trace (its newest matching span) in sample order, `limit` per page with `next_cursor`. `n` must be between 1 and 100,000.

## Compute sidecar rollups with `/v1/aggregate`

`POST /v1/aggregate` computes counts, error rates, p50/p95/p99 latency, token totals, cost totals, and average annotation scores without reading Parquet payloads.

Roll up traces into 1-hour buckets grouped by model and customer tier, including average `correctness` scores:

```bash
curl -s http://127.0.0.1:18095/v1/aggregate \
  -H 'content-type: application/json' \
  -d '{
    "q": "start:>now-24h",
    "grain": "traces",
    "bucket": "1h",
    "group_by": ["model", "attr.customer.tier"],
    "score_keys": ["correctness"],
    "sort_by": "bucket_start_ms",
    "limit": 100
  }'
```

Choose the `grain` that matches your question:

- `"spans"` rolls up individual spans.
- `"traces"` rolls up whole traces. If `q` matches any span in a trace that starts inside `[window_start_ms, window_end_ms]`, Kura rolls up every span in that trace and assigns it to the time bucket of the trace's earliest span. A span that starts before the window and only ends inside it does not select its trace.
- `"threads"` rolls up whole multi-turn threads in the same way, so thread cost and latency stay identical before and after compaction.

`p50`/`p95`/`p99` are exact up to 4,096 spans, traces or threads per row. Above that, Kura keeps the 4,096 whose span, trace or thread id hashes lowest, so compaction and ingest order never change a percentile.

Supported `group_by` dimensions (up to 4): `agent`, `model`, `provider`, `tool_name`, `status`, `span_type`, `name`, `attr.<path>`, and `label.<key>`. Missing values appear as `"(none)"`. Supported `sort_by` values: `count`, `error_rate`, `p95_duration_ms`, `sum_cost_usd`, `sum_tokens`, and `bucket_start_ms`.

### Summarise numeric attributes

With `grain: "spans"`, `attr_metrics` (up to 8 paths) adds a summary of each numeric attribute to every row. For example, the p95 of `retrieval.latency_ms` per customer per hour:

```bash
curl -s http://127.0.0.1:18095/v1/aggregate \
  -H 'content-type: application/json' \
  -d '{"bucket": "1h", "group_by": ["attr.customer.id"], "attr_metrics": ["retrieval.latency_ms"]}'
```

Each row then carries `"attr_metrics": {"retrieval.latency_ms": {"count": 412, "sum": 190331.0, "avg": 461.97, "min": 12.0, "max": 2210.0, "p50": 388.0, "p95": 1204.0, "p99": 1980.0}}`. Only spans where the attribute is a JSON number count; a group with none omits the path. Percentiles use nearest rank over up to 4,096 uniformly sampled values per group, like the duration percentiles. Runs that [promote](instrumentation.md#promote-attributes-to-typed-columns) the attribute answer from sidecar numbers; other runs read `attributes_json` from Parquet, with the same result.

## Find agent failure patterns

Agent failures rarely show up as a single HTTP 500. Kura's trajectory endpoints scan row-aligned sidecars (`KRCL2`) to detect structural problems with zero Parquet reads.

### Hidden child failures under an `ok` root

Find traces where the top-level agent returned `ok`, yet a child tool span failed:

```bash
curl -s http://127.0.0.1:18095/v1/traces/query \
  -H 'content-type: application/json' \
  -d '{
    "root": { "status": "ok" },
    "any_child": { "span_type": "tool", "status": "error" },
    "limit": 25
  }'
```

### Tool retry loops, stuck agents, and expensive runs

Detect traces where the agent called the same tool with identical arguments at least 3 times in a row, or kept growing prompt tokens without finishing `ok`, or exceeded `$0.50`:

```bash
curl -s http://127.0.0.1:18095/v1/traces/query \
  -H 'content-type: application/json' \
  -d '{
    "min_repeat_tool_loop": 3,
    "stuck_agent": { "min_growing_steps": 4, "require_no_final_ok": true },
    "min_total_cost_usd": 0.50
  }'
```

### Step ordering violations

Find traces where the agent called `submit_order` without calling `verify_cart` first (`must_precede: false` returns violations):

```bash
curl -s http://127.0.0.1:18095/v1/traces/query \
  -H 'content-type: application/json' \
  -d '{
    "ordering": {
      "first": { "tool_name": "verify_cart" },
      "second": { "tool_name": "submit_order" },
      "must_precede": false
    }
  }'
```

Add `"within_ms": 300000` to count a `verify_cart` only if it started at most 5 minutes before the `submit_order`. With `must_precede: false` the query then finds every `submit_order` that had no `verify_cart` in the 5 minutes before it; with `must_precede: true` it finds traces where at least one `submit_order` had one.

To ask this question of every new trace automatically, save it as a [rule](#check-every-new-trace-with-saved-rules).

### Ordered step patterns

`step_pattern` matches an **ordered** sequence of steps inside one trace: "tool A failed → retried A → B → success", "the same call three times in a row", "submit without a verify before it". It runs on the same sidecars as the rest of `/v1/traces/query` (zero Parquet reads), combines with every other field (`window_start_ms`, `agent`, `limit`, `score_filter`, ...), and each hit carries a `step_match` naming the steps that matched.

A pattern is a `sequence` of elements. A `step` element matches consecutive steps that satisfy a span predicate (`min`/`max`/`or_more` set how many). A `gap` element skips steps. Two elements are **adjacent** unless a gap sits between them, and the match may start and end anywhere unless you set `anchor_start` / `anchor_end`.

**1. A tool failed, the agent retried the same tool within 3 steps, and `submit` succeeded later:**

```bash
curl -s http://127.0.0.1:18095/v1/traces/query \
  -H 'content-type: application/json' \
  -d '{
    "step_pattern": {
      "sequence": [
        { "step": { "span_type": "tool", "status": "error" } },
        { "gap": { "max_steps": 3 } },
        { "step": { "span_type": "tool" }, "same_tool_as_prev": true },
        { "gap": {} },
        { "step": { "tool_name": "submit", "status": "ok" } }
      ]
    }
  }'
```

`same_tool_as_prev` is a back-reference: the step must call the same tool as the last step matched by the previous step element. Add `"same_input_as_prev": true` to also require identical tool input (`tool_io_hash`).

**2. The same tool called at least 3 times in a row with identical input (a loop), looking only at tool spans:**

```json
{
  "step_pattern": {
    "among": { "span_type": "tool" },
    "sequence": [
      { "step": {}, "min": 3, "or_more": true, "repeat_same_tool": true, "repeat_same_input": true }
    ]
  }
}
```

`among` narrows which spans count as steps, so LLM spans between the tool calls do not break the run.

**3. `submit` happened without a preceding `verify` (absence):**

```json
{
  "step_pattern": {
    "sequence": [ { "step": { "tool_name": "submit" } } ],
    "absent": [ { "step": { "tool_name": "verify" }, "before": 0 } ]
  }
}
```

An `absent` rule forbids matching steps strictly between sequence elements `after` and `before` (indexes into `sequence`). Omit `after` to start at the beginning of the trace; omit `before` to run to its end.

**4. An LLM step, later a tool error, and then nothing else:**

```json
{
  "step_pattern": {
    "sequence": [
      { "step": { "span_type": "llm" } },
      { "gap": {} },
      { "step": { "span_type": "tool", "status": "error" } }
    ],
    "anchor_end": true
  }
}
```

Each hit adds one witness (the steps consumed by `step` elements, in order):

```json
"step_match": {
  "steps": [
    { "element": 0, "step_index": 2, "step": 3, "span_hash": "9c1f4e0a77b3d215", "start_time_ms": 1767225600200 },
    { "element": 2, "step_index": 4, "step": 5, "span_hash": "03ab5d91c2e86f40", "start_time_ms": 1767225600400 }
  ]
}
```

`step_index` is the 0-based position of the span in the trace's step order: spans sorted by `start_time_ms`, then tree depth (a parent before its children), then `span_hash`. `step` is the same position counted from 1: the [step number](reference.md#step-numbers) that `POST /v1/traces/diff` and the MCP `kura_get_trace` tool show for that span, before and after compaction. See [the step pattern reference](reference.md#step-pattern-reference) for every field, the limits, and the matching guarantees.

### In-flight or stalled traces

Find open traces that already have child spans, still have no root span, and have been idle for at least 10 minutes (`600000` ms):

```bash
curl -s http://127.0.0.1:18095/v1/traces/query \
  -H 'content-type: application/json' \
  -d '{ "open": { "idle_for_ms": 600000 } }'
```

### Frustrated multi-turn threads

Find conversations where a user repeated the same prompt at least twice, or where the session ended right after an error:

```bash
curl -s http://127.0.0.1:18095/v1/threads/query \
  -H 'content-type: application/json' \
  -d '{ "min_repeated_prompts": 2, "ended_after_error": true }'
```

### Diff two trace trajectories

Compare a passing trace and a failing trace step by step to pinpoint the first step where tool calls, statuses, or arguments diverged, along with latency, token, and cost deltas:

```bash
curl -s http://127.0.0.1:18095/v1/traces/diff \
  -H 'content-type: application/json' \
  -d '{ "trace_a": "<good_trace_id>", "trace_b": "<bad_trace_id>" }'
```

That comparison is positional (step `i` against step `i`), so one skipped or repeated step makes every later step look different. Add `"align": true` to align the two trajectories first:

```bash
curl -s http://127.0.0.1:18095/v1/traces/diff \
  -H 'content-type: application/json' \
  -d '{ "trace_a": "<good_trace_id>", "trace_b": "<bad_trace_id>", "align": true }'
```

Kura matches up the steps of both runs (longest common subsequence over `span_type` + `tool_name` + `name`) and adds an `alignment` object. For a passing run `agent → llm → search → verify → submit` and a failing run that skipped `verify` and whose `submit` failed:

```json
"alignment": {
  "algorithm": "lcs",
  "exact": true,
  "steps_a": 5,
  "steps_b": 4,
  "aligned_prefix_len": 3,
  "aligned_steps": 4,
  "changed_steps": 1,
  "deleted_steps": 1,
  "inserted_steps": 0,
  "first_divergence": {
    "index_a": 3,
    "index_b": 3,
    "kind": "missing_step",
    "detail": "B is missing tool 'verify' (tool.verify) from A"
  },
  "edit_script": [
    { "op": "equal", "a_start": 0, "b_start": 0, "len": 3 },
    { "op": "delete", "a_start": 3, "len": 1 },
    { "op": "changed", "a_start": 4, "b_start": 3, "len": 1, "changes": ["status"] }
  ],
  "edit_script_truncated": false
}
```

Every entry of `steps_a` and `steps_b` also carries `step`, the span's 1-based [step number](reference.md#step-numbers) (`step_index + 1`); MCP `kura_get_trace` shows the same numbers. Read it as: the first three steps are identical, then run B is missing `verify`, and the `submit` step that follows exists in both runs but with a different status. `index_a` / `index_b` index `steps_a` / `steps_b` in the same response. See [the aligned diff reference](reference.md#aligned-trace-diff-reference) for every `kind` and the cost bound on long traces.

### Group traces by step order (variants)

Every query above needs you to know what to look for. `POST /v1/traces/variants` answers a question that needs no guess: what do runs usually look like, and which ones are unusual? Kura turns each trace into its sequence of steps, groups traces with the same sequence, and returns one row per group, most common first:

```bash
curl -s http://127.0.0.1:18095/v1/traces/variants \
  -H 'content-type: application/json' \
  -d '{
    "q": "agent:refund-bot",
    "window_start_ms": 1767225600000,
    "sequence_by": "tool_name",
    "collapse_repeats": true,
    "rename_rules": [{ "match": "glob", "pattern": "lookup_order_v*", "replace": "lookup_order" }],
    "limit": 10
  }'
```

```json
{
  "sequence_by": "tool_name",
  "collapse_repeats": true,
  "max_steps": 30,
  "total_traces": 1000,
  "distinct_variants": 4,
  "variants": [
    { "sequence": ["verify_identity", "lookup_order", "issue_refund"], "truncated": false, "trace_count": 710, "share": 0.71,
      "error_count": 7, "error_rate": 0.01, "p50_duration_ms": 8200, "avg_cost_usd": 0.031, "example_trace_ids": ["01JF..."] },
    { "sequence": ["verify_identity", "lookup_order+", "issue_refund"], "truncated": false, "trace_count": 220, "share": 0.22,
      "error_count": 7, "error_rate": 0.03, "p50_duration_ms": 11900, "avg_cost_usd": 0.044, "example_trace_ids": ["01JF..."] },
    { "sequence": ["lookup_order", "issue_refund"], "truncated": false, "trace_count": 30, "share": 0.03,
      "error_count": 12, "error_rate": 0.4, "p50_duration_ms": 5100, "avg_cost_usd": 0.019, "example_trace_ids": ["01JF..."] }
  ],
  "other_variants": 1,
  "other_traces": 40,
  "spans_scanned": 6120
}
```

The third row is the finding: 3% of runs skip `verify_identity`, and they fail far more often. Put one example trace from a common row and one from a rare row into `POST /v1/traces/diff` to see the difference step by step.

How each trace becomes a sequence:

1. Kura puts the trace's spans in the same step order that `POST /v1/traces/diff` and step patterns use: `start_time_ms`, then tree depth (a parent before its children), then `span_hash`. Spans that overlap in time (sub-agents, parallel tool calls) always come out in the same order.
2. Each span gives one step named by `sequence_by`: `tool_name` (default; only tool calls count), `span_type`, or `name`. Spans with an empty value are skipped.
3. `rename_rules` clean noisy names. A rule matches the whole value (`exact`, `prefix`, or `glob` with `*` and `?`), the first matching rule wins, and the value becomes `replace`. `"replace": ""` drops the step.
4. `collapse_repeats: true` turns two or more identical steps in a row (`A, A, A`) into one step `A+`. A single `A` stays `A`, so `[A, B]` and `[A+, B]` are different rows.
5. Rows group traces by their first `max_steps` steps (default 30, at most 200). `truncated: true` marks a row of traces that had more steps.

`q` and the window choose the traces: a trace is included when at least one of its spans matches `q` and starts inside `[window_start_ms, window_end_ms]`, and then all of its spans count. Kura computes everything from the `cols` and `routes` sidecars, so no prompt, completion, or tool payload is read (only checking a `q` phrase match can read text columns). Repeated copies of a span count once, as their winning copy.

To find traces that leave an expected path, add `reference_sequence` (a list of final step names, compared as written) or `reference_trace_id` (that trace's sequence, built with the same options). The response gains a `reference` object listing traces ordered by where they first differ:

```json
"reference": {
  "sequence": ["verify_identity", "lookup_order", "issue_refund"],
  "matching_traces": 710,
  "deviating_traces": 290,
  "deviations": [
    { "trace_id": "01JF...", "divergence_index": 0, "kind": "different_step", "expected": "verify_identity", "actual": "lookup_order",
      "steps": 2, "error": true, "duration_ms": 5200, "cost_usd": 0.02 }
  ],
  "deviations_truncated": true
}
```

`kind` is `different_step`, `missing_step` (the trace ended before the reference did), or `extra_step` (the trace kept going after the reference ended). See [the trace variants reference](reference.md#trace-variants-reference) for every field and limit.

## Fetch a full trace or thread

Stream all spans in one trace or thread as newline-delimited JSON (NDJSON). Both endpoints accept either a 26-character ULID or a 32-character hex OpenTelemetry trace ID. Pass `?detail=true` to include all 22 columns (tokens, cost, model, provider, tool name, and `attributes_json`).

```bash
curl -s "http://127.0.0.1:18095/v1/traces/<trace_id>?detail=true"
curl -s "http://127.0.0.1:18095/v1/threads/thread-pr-review-482?detail=true"
```

Read one byte range of one long field (for example the part of a 2 MB prompt that an MCP cut notice left out). `offset` counts UTF-8 bytes; follow `next_offset` until it is `null`:

```bash
curl -s "http://127.0.0.1:18095/v1/traces/<trace_id>/spans/<span_id>/field?field=prompt&offset=4096&length=65536"
```

List recent threads without reading Parquet payloads:

```bash
curl -s "http://127.0.0.1:18095/v1/threads?limit=25&agent=code-reviewer"
```

## Watch live spans with SSE tailing

Subscribe to `GET /v1/tail` with any `POST /v1/search` query expression to stream matching spans as they commit:

```bash
curl -N "http://127.0.0.1:18095/v1/tail?q=status:error%20OR%20duration:>10s"
```

Kura emits two Server-Sent Event types (plus a `: keepalive` comment every 15 seconds):

- `event: span` carries narrow span metadata (`trace_id`, `thread_id`, `agent`, `name`, `status`, `model`, `tool_name`, `duration_ms`, tokens, `cost_usd`, and the manifest `generation`). It omits wide prompt and tool payloads to keep streaming cheap.
- `event: gap` warns your client when a batch exceeded the 500-span per-batch tail cap, a subscriber fell behind, a run was compacted or revoked before emission, or a `--read-only` replica skipped a compacted batch between polls. Backfill missed spans with `POST /v1/search` or `POST /v1/spans/filter`.

Up to 64 concurrent `/v1/tail` subscribers can connect at once (the 65th receives `503 Service Unavailable`).

## Follow new spans with the change feed

`GET /v1/tail` is live but can skip spans and cannot resume after a disconnect. For an importer or a sweeping agent that needs "everything committed since my last run", use the change feed:

```bash
# First call: start from the beginning
curl -s "http://127.0.0.1:18095/v1/changes?limit=100"
# Later calls: pass back next_position as after
curl -s "http://127.0.0.1:18095/v1/changes?after=p1.1764770000123.01J...&limit=100&q=status:error"
```

Each response holds `changes` (full spans, each with its `position`), `next_position`, `has_more`, `horizon_ms` and `held_back_traces`. Store `next_position` after you have processed a page; if your importer crashes, restart from the stored value and you get every span exactly once from there on.

- **Order and position.** Spans come in commit order: `(feed_ms, trace_id, span_id)`. `feed_ms` is a stamp the writer gives every span of an ingest request when it arrives: the server clock, or one more than the previous stamp if the clock has not moved on. It is separate from `arrival_time_ms`, which keeps the value the client (or the OTLP decoder) set, because [repeated-span](reference.md#ingest) handling and retention use that. Stamps never go backwards, even after a failover to a writer whose clock is 10 s behind: the new writer continues above the highest stamp in `CURRENT`. Kura stores each span's stamp in the run's `cols` sidecar, and compaction, retention rewrites and GDPR rewrites copy it, so positions stay valid. Spans written before stamps existed use their `arrival_time_ms` (capped at the time their file was written) as their stamp.
- **Horizon.** Concurrent ingest requests can commit in a different order than they were stamped. Kura only returns spans up to `horizon_ms`, the point below which every span that will ever commit already has; newer spans appear on a later call. When an ingest fails, the horizon moves past it at once. When an ingest ends with an uncertain outcome (the storage response was lost, so its commit may still land), spans that other requests committed while it was in flight can wait for the next ingest.
- **Whole traces.** Add `settled_for_ms=60000` to return only spans of traces whose newest span was stamped at least 60 s ago. The stamp is the server's ingest time, so a backfill of spans with old timestamps waits too. The feed stops at the first span of a trace that is still active, so `next_position` never moves past it; `held_back_traces` counts the active traces that stopped the page. A trace can still be split across two pages when its spans straddle an active trace, so import by `trace_id` and upsert.
- **Repeated spans.** The feed shows each span once, like every query. When a span is sent again and the new copy wins (a later `arrival_time_ms`), the new copy appears at its own, later position, so an importer sees the update; a losing copy never appears.
- **Deletes.** After `POST /v1/admin/delete` returns, the writer never returns deleted spans, including to readers that resume from an older position. A read-only replica keeps serving its previous snapshot until its next poll (`--replica-poll-ms`), so for up to one poll interval it can still return deleted spans, or fail the page once the files are gone.
- `q` filters with the [search grammar](reference.md#search-query-grammar); URL-encode it (`q=status%3Aerror`). Relative times such as `start:>now-1h` use the server clock at each call. `limit` defaults to `100` (max `1000`).

## Attach evaluator scores and labels

Evaluators and human reviewers often score traces or threads hours after ingestion. `POST /v1/annotations` writes scores, labels, and comments into immutable `.kannot` objects without rewriting Parquet runs. You can post either one JSON object or an array of up to 1,000 objects.

Attach a score to a trace or a specific span, or label an entire conversation thread:

```bash
curl -s http://127.0.0.1:18095/v1/annotations \
  -H 'content-type: application/json' \
  -d '[
    {
      "trace_id": "<trace_id>",
      "key": "correctness",
      "score": 0.92,
      "label": "pass",
      "comment": "Cited the exact failing file and line.",
      "source": "llm-judge-v2",
      "idempotency_key": "eval-run-2026-12-03-batch-1"
    },
    {
      "thread_id": "thread-pr-review-482",
      "key": "swarm:user_frustrated",
      "score": 0.15,
      "label": "no",
      "source": "kura-swarm-v1",
      "idempotency_key": "eval-run-2026-12-03-batch-1"
    }
  ]'
```

Rules to know:

- Provide at least one of `trace_id` or `thread_id`. If you set `span_id`, you must also set `trace_id`.
- If you pass `idempotency_key` in a batch, every object in that batch must use the same key.
- For an end-to-end classifier loop over recent threads (heuristic or OpenAI-compatible LLM), see [examples/kura_swarm.py](../examples/kura_swarm.py).

List effective annotations, newest commit first, with `GET /v1/annotations?trace_id=...&thread_id=...&key=...`.

### Which annotation wins

Two annotations are the same thing when they share target (`trace_id`, `span_id`, `thread_id`), `key`, and `source`. Kura compares `key` and `source` ASCII case-insensitively. Only one of them is effective: the one committed last.

"Last" means commit order, not the clock. When a batch commits, it gets the `CURRENT` generation of that commit (a counter that goes up by one with every manifest update), and each item gets its index in the batch. A higher generation wins; inside one batch, a later item wins. Kura stores this position with every annotation and keeps it when it compacts batches, so:

- Two batches written in the same millisecond keep the same winner before and after any number of background compactions.
- After a failover to a writer whose clock is behind, a re-score still replaces the earlier score, even though its `created_at_ms` is smaller.

Annotations written before commit positions existed keep working. They count as older than every newer annotation and, among themselves, the larger `created_at_ms` wins.

Different sources never replace each other. If `human` scores `correctness` 0.9 on a trace and `llm-judge` later scores it 0.3, both stay effective:

- `score.correctness:<0.5` and `score.correctness:>0.8` both match the trace. Search, `POST /v1/traces/query` `score_filter`, and `POST /v1/threads/query` match when any source's effective annotation matches (and search unions matches across applicable span, trace, and thread targets).
- `POST /v1/aggregate` `score_keys` and `label.<key>` group-bys use the most recently committed effective annotation **that carries the requested field** (numeric `score` or string `label`) for that key on the target, across sources (here 0.3; a later label-only annotation from another source leaves an earlier numeric score eligible). When a trace average rolls up span scores, each span counts once, with its most recent score.
- `GET /v1/annotations` (query parameters: `trace_id`, `thread_id`, `key`) and the `kura_annotations` DuckDB view return one row per effective source, with `source` on every row. In DuckDB, add `WHERE source = '...'` to select one evaluator.

## Check every new trace with saved rules

A saved rule is a `POST /v1/traces/query` (or `POST /v1/threads/query`) body that Kura checks against every new trace and records as an annotation. There is no new query language: if a query finds the bad traces today, the same JSON becomes a rule.

Example: "`send_email` is never called unless `get_approval` was called in the 5 minutes before it".

```bash
curl -s http://127.0.0.1:18095/v1/rules \
  -H 'content-type: application/json' \
  -d '{
    "name": "approval-before-email",
    "traces": {
      "ordering": {
        "first": { "tool_name": "get_approval" },
        "second": { "tool_name": "send_email" },
        "must_precede": false,
        "within_ms": 300000
      }
    },
    "match_means": "violation"
  }'
```

What happens next, step by step:

1. Kura stores the rule in `rules/CURRENT` (next to the manifest, never inside it) at `version: 1`. It survives restarts, and `--read-only` replicas can list it.
2. A background task on the writer reads the [change feed](#follow-new-spans-with-the-change-feed). It notices every trace that receives spans.
3. Once a trace has received no new spans for 30 s (`--rules-settled-ms`, or the rule's own `settled_for_ms`), Kura judges it with the same code that answers `POST /v1/traces/query`.
4. Kura writes one annotation per rule and trace: `key: "rule:approval-before-email"`, `source: "kura-rule"`, `label: "violation"` or `"pass"`, `score: 1` or `0`, and a comment such as `v1 violation: ordering: tool_name=send_email without an earlier tool_name=get_approval within 300000 ms (step 4, span 01J...)`.

Because verdicts are annotations, the rest of Kura sees them at once:

- Find violations with `POST /v1/search` and `q: "label.rule:approval-before-email:violation"`.
- Count them per agent with `POST /v1/aggregate` and `grain: "traces"`, `group_by: ["label.rule:approval-before-email", "agent"]`. `score_keys: ["rule:approval-before-email"]` gives the violation rate.
- Kura does not send alerts, and `GET /v1/tail` streams spans, not annotations, so it never shows a verdict. To alert, poll `POST /v1/search` with `q: "label.rule:approval-before-email:violation"` (or `GET /v1/annotations?key=rule:approval-before-email`) and alert on new results.

Rule fields:

- `match_means: "violation"` means a matching trace breaks the rule. `match_means: "pass"` means a matching trace follows it, so a trace that does not match breaks it. For example, "a trace never contains a failed tool call" is `{"traces": {"no_node": {"status": "error", "span_type": "tool"}}, "match_means": "pass"}`.
- `q` limits which traces the rule applies to, with the [search grammar](reference.md#search-query-grammar). A rule about refunds can set `q: "prompt:refund"`; traces without a matching span get no verdict at all.
- `threads` instead of `traces` judges whole conversations (`POST /v1/threads/query` body); the verdict then targets the `thread_id`. A thread is judged again whenever one of its traces settles. A trace whose spans carry several `thread_id`s re-judges every one of those threads; spans with a blank `thread_id` belong to no thread.

Try a rule before saving it. Dry-run judges every trace in a window and writes nothing:

```bash
curl -s http://127.0.0.1:18095/v1/rules/dry-run \
  -H 'content-type: application/json' \
  -d '{"rule": {"traces": {"no_node": {"status": "error"}}, "match_means": "pass"}, "window_start_ms": 1764720000000}'
```

It returns `judged`, `violations` and `passes` counts plus up to `limit` verdicts with the step and span id that broke the rule (`include_passes: true` lists passes too). Pass `{"name": "approval-before-email"}` instead of `rule` to dry-run a saved rule.

A new rule judges traces that arrive from now on. To judge traces you already have, backfill it; the call pages through traces with the same cursors as `POST /v1/traces/query`:

```bash
curl -s -X POST http://127.0.0.1:18095/v1/rules/approval-before-email/backfill \
  -H 'content-type: application/json' -d '{"max_targets": 5000}'
# => {"judged": 5000, "violations": 12, "written": 5000, "next_cursor": "kc1..."}
# Send {"cursor": "kc1..."} next to continue.
```

How verdicts stay correct over time:

- **Late spans.** If spans arrive after a trace was judged, Kura judges it again once it settles. The newer verdict replaces the older one, because both share the annotation identity `(trace, "rule:<name>", "kura-rule")` and [the later commit wins](#which-annotation-wins).
- **No duplicates.** Kura writes a verdict only when its label or comment changed, and each batch carries an idempotency key made from its content and the id of the verdict it replaces. Judging the same rule version on the same spans twice writes nothing the second time, while a trace that goes `pass`, then `violation`, then `pass` again gets all three verdicts. The watcher and a backfill never write the same verdict twice: they take turns comparing and writing.
- **Rule changes.** `PUT /v1/rules/{name}` with a changed definition bumps `version`. Traces judged after that get comments starting `v2`; run backfill to re-judge older traces. Re-sending an identical definition keeps the version. A verdict computed with an older version (say, a backfill that was still running when the `PUT` landed) is dropped instead of written, so it never replaces a newer version's verdict. `DELETE /v1/rules/{name}` stops judging; verdicts already written stay.
- **Failover.** Only the writer judges traces, never a `--read-only` replica. It saves its position in the change feed to `rules/STATE` every few seconds, always before the oldest trace it has not finished. A new writer resumes from there, re-judges a few traces, and writes nothing new for the ones whose verdict did not change. The saved position never moves backwards. If a writer crashes before saving any position, the next one starts from the change-feed position recorded when the oldest rule was created, so traces from that gap are still judged.
- **Compaction.** The verdict depends only on a trace's live spans, so it is the same before and after compaction and whichever copy of a re-sent span wins.

All routes and fields: [Saved rules](reference.md#saved-rules) and [saved rule reference](reference.md#saved-rule-reference).

## Export eval datasets

Export matching traces as either newline-delimited JSON (`jsonl`, default) or a single Parquet file (`parquet`) for offline evaluation suites and fine-tuning jobs.

```bash
# Export up to 200 traces containing tool errors as JSONL
curl -s http://127.0.0.1:18095/v1/export \
  -H 'content-type: application/json' \
  -d '{"q": "status:error AND span_type:tool", "format": "jsonl", "limit": 200}' \
  > tool_errors.jsonl

# Export explicit trace IDs as a Parquet file
curl -s http://127.0.0.1:18095/v1/export \
  -H 'content-type: application/json' \
  -d '{"trace_ids": ["<trace_id_1>", "<trace_id_2>"], "format": "parquet"}' \
  > eval_subset.parquet
```

Exports enforce safety caps of 2,000 traces, 50,000 spans, and 64 MiB per request. To export more, page: send `"cursor": ""` for the first page, then pass back the `X-Kura-Next-Cursor` response header as `cursor` until the header is absent. A paged export ends a page cleanly before the trace that would cross a cap instead of failing, and never splits a trace across pages. The 64 MiB cap is checked against the encoded bytes (escaped JSONL lines, or the final Parquet file), so only a single trace that alone exceeds a cap returns `400`. The cursor stays about 120 bytes even when thousands of traces share one millisecond. Omit both `q` and `trace_ids` (`{}`) to export every live trace, newest first; an explicit `"trace_ids": []` exports zero traces. Page either `q` or `trace_ids`, not both. `"sample": {"n": ..., "seed": ...}` exports a [repeatable sample](#repeatable-samples) of the matching (or listed) traces.

```bash
cursor=""; i=0
while :; do
  curl -s -D headers.txt http://127.0.0.1:18095/v1/export -H 'content-type: application/json' \
    -d "{\"q\": \"status:error\", \"limit\": 2000, \"cursor\": \"$cursor\"}" > "errors_$i.jsonl"
  cursor=$(grep -i '^x-kura-next-cursor:' headers.txt | cut -d' ' -f2 | tr -d '\r')
  [ -z "$cursor" ] && break; i=$((i+1))
done
```

For bulk analytics, query the Parquet files directly through DuckDB.

## Run SQL inside Kura with `POST /v1/sql`

Builds compiled with `--features sql` run one read-only SQL `SELECT` inside Kura, over the same four tables the DuckDB view creates. Use it when a question needs a join, a window function, `HAVING` or a computed column, and you cannot run DuckDB next to Kura (for example, an agent that only has Kura's MCP connection, through `kura_sql`). The typed endpoints above stay faster for the questions they cover.

```bash
cd kura-engine && cargo build --release --features sql   # the default build answers 501
```

```bash
curl -s -X POST http://127.0.0.1:18095/v1/sql \
  -H "Authorization: Bearer $KURA_READ_TOKEN" -H 'Content-Type: application/json' \
  -d '{"sql": "SELECT s.agent, count(*) AS flagged FROM kura_spans s JOIN kura_annotations a ON a.trace_id = s.trace_id WHERE a.label = '"'"'bad'"'"' GROUP BY s.agent ORDER BY flagged DESC", "limit": 50}'
# => {"columns": [{"name": "agent", "data_type": "Utf8"}, {"name": "flagged", "data_type": "Int64"}],
#     "rows": [["planner", 12], ["writer", 3]], "row_count": 2, "has_more": false, "truncated": false,
#     "row_offset": 0, "manifest_generation": 41, "elapsed_ms": 9}
```

Tables:

- `kura_spans`: one row per `(trace_id, span_id)`, the same copy Kura's own reads return, with the 22 span columns and one typed `attr.<path>` column per promoted attribute (quote it: `"attr.retrieval.latency_ms"`).
- `kura_traces`, `kura_threads`: the same rollup columns as the DuckDB views.
- `kura_annotations`: the effective (latest-wins) scores and labels, with the columns of `/v1/annotations.parquet`.

Every table of one query reads the same snapshot (`manifest_generation` in the answer). Rows removed by `POST /v1/admin/delete` never appear, even while the old run files wait for deletion. If a delete commits while a query runs and touches what the query read, the query answers `503` instead of returning erased rows; send it again.

Rules and limits:

- **One read-only `SELECT`.** `INSERT`, `UPDATE`, `DELETE`, `DROP`, `CREATE`, `COPY`, `SET`, `SHOW`, `EXPLAIN`, `SELECT ... INTO`, a bare `VALUES (...)` or `TABLE t`, file paths (`FROM '/path'`), `read_parquet(...)` and a second `;`-separated statement are rejected with `400`. `WITH ... SELECT` and `UNION` / `INTERSECT` / `EXCEPT` of `SELECT`s are fine. `generate_series`, `range` and `unnest` are the only table functions.
- **Size.** At most 64 KiB and 4,096 tokens of SQL, at most 256 operators chained into one another (`a + b + c` is 2; use `IN (...)` instead of a long `OR` chain), and at most 128 `SELECT`s in one `UNION` chain.
- **Value-building functions.** `repeat`, `lpad`, `rpad`, `array_repeat`, `array_resize` and the list-returning `range(...)` / `generate_series(...)` in a `SELECT` list may build at most 1 MiB (lists: 10,000 elements) per value, at most `--sql-memory-limit-mb / 16` bytes per batch of rows, and a query may call them at most 16 times, because the memory limit cannot see what they build. The `generate_series(...)` table function in `FROM` streams rows and has no such cap.
- **Pages.** `limit` is 1 to 1000 rows (default 100). When more rows exist, the answer has `"has_more": true` and a `next_cursor`; send the same `sql` with `"cursor": "<next_cursor>"` for the next page. Each page runs the query again on the newest snapshot, so add an `ORDER BY` that sorts every row uniquely if pages must not overlap. Cursors stop after 100,000 rows: a page whose next offset would pass that has `"has_more": true`, no `next_cursor`, and a `notice` (add a `WHERE` on the `ORDER BY` key to read further). A page also ends early (with `"truncated": true`) when the whole answer would pass 8 MiB of JSON; a single row larger than that is a `400` (select `substr(prompt, 1, 2000)` instead of `prompt`).
- **Values.** Numbers and booleans are JSON numbers and booleans, text is a string, NULL is `null`, non-finite floats are `"NaN"`, `"inf"`, `"-inf"`, and other types (timestamps, decimals, lists) are their text form.
- **Guards.** The usual `--max-concurrent-queries` (`429`) and `--query-timeout-secs` (`504`) apply; a timed-out query stops running. Each query may use `--sql-memory-limit-mb` of memory (default 256); a query that needs more fails with `400` and a hint instead of growing the process. SQL runs on its own pool of at most 8 threads.

**Dialect.** Kura uses Apache DataFusion with its DuckDB dialect, close to but not the same as DuckDB:

| DuckDB | In `POST /v1/sql` |
|---|---|
| `arg_min(agent, (start_time_ms, span_id))`, `any_value(x)` | `first_value(agent ORDER BY start_time_ms, span_id)` |
| `... QUALIFY row_number() OVER (...) = 1` | filter the window function in a subquery: `SELECT * FROM (SELECT ..., row_number() OVER (...) AS rn FROM kura_spans) WHERE rn = 1` |
| `json_extract_string(attributes_json, '$.customer.tier')` | `kura_attr_str(attributes_json, 'customer.tier')` (also `kura_attr_f64`, `kura_attr_i64`, `kura_attr_bool`; same key rules as `attr.<path>` search) |
| `epoch_ms(start_time_ms)` | `to_timestamp_millis(start_time_ms)` |
| `regexp_matches(s, re)` | `regexp_like(s, re)` |
| `read_parquet(...)`, `'file.parquet'` | not available: only the four tables |

`count(*) FILTER (WHERE ...)`, `ILIKE`, `NULLS FIRST`, CTEs, window functions, `HAVING` and `CASE` work as in DuckDB.

## Query live runs directly with DuckDB, PyArrow, or Polars

Every `.krun` object places the standard Parquet footer at the end of the file, so analytical tools read live Kura runs with zero ETL.

Fetch ready-to-run SQL from `GET /v1/duckdb/view.sql`:

```bash
duckdb -c "$(curl -s http://127.0.0.1:18095/v1/duckdb/view.sql)" \
       -c "
         SELECT
           t.agent,
           a.label AS frustrated,
           count(*) AS threads,
           round(sum(t.total_cost_usd), 4) AS cost_usd
         FROM kura_threads t
         LEFT JOIN kura_annotations a
           ON a.thread_id = t.thread_id
          AND a.key = 'swarm:user_frustrated'
         GROUP BY 1, 2
       "
```

`GET /v1/duckdb/view.sql` creates four views by default:

1. `kura_spans` — All 22 span columns across every live `.krun` file in `CURRENT`, one row per `(trace_id, span_id)`. When the snapshot holds superseded copies of repeated spans (see [repeated spans](instrumentation.md#handle-retries-and-validation-limits)), or a run written before span dedup, the view reads `read_parquet(..., filename = true, file_row_number = true)` and adds `QUALIFY row_number() OVER (PARTITION BY trace_id, span_id ORDER BY arrival_time_ms DESC, end_time_ms DESC, <run commit order> DESC, file_row_number DESC) = 1`, so DuckDB keeps the same copy Kura serves, ties inside one file included. With no repeats the view is a plain `read_parquet` and pays no window cost.
   With `--promote-attr`, `kura_spans` also has one typed column per promoted attribute (`attr.retrieval.latency_ms DOUBLE`, `attr.customer.id VARCHAR`, ...), listed after the 22 span columns. Runs written before the attribute was promoted lack the Parquet column, so the view reads every file with `union_by_name = true` and fills those rows from `attributes_json` (`COALESCE("attr.p", <value at p in attributes_json>)`). The JSON fallback finds the same value Kura's own search does: keys match case-insensitively, and flat (`"a.b"`), nested (`{"a": {"b": ...}}`), and partly dotted key chains all resolve (one exception: a JSON object that repeats a key, which only raw `attributes_json` sent to `POST /v1/ingest` can contain, reads as NULL in the view, while Kura uses the last copy). If live runs promoted one attribute with different types (say `f64` in older runs and `i64` in newer ones), DuckDB would merge the stored columns into one type and lose values (`1.5` read as `2`, or `9007199254740993` rounded to a double), so the view then reads that attribute from `attributes_json` for every row. The column takes the configured type, or for an attribute no longer configured, the type the newest run stored. With no promoted attributes the view is unchanged.
2. `kura_traces` — Trace-level rollup (`root_agent`, `root_status`, `duration_ms`, `span_count`, `error_span_count`, `has_error`, token and cost sums).
3. `kura_threads` — Thread-level rollup (`agent`, `trace_count`, `span_count`, `duration_ms`, `has_error`, token and cost sums).
4. `kura_annotations` — Effective live annotations served from Kura's cached `/v1/annotations.parquet` snapshot (active when `?source=http`; included as a commented hint for `?source=s3` and `?source=local`).

You can choose how DuckDB reads the Parquet files via the `source` query parameter:

- `?source=http` (default) reads through Kura's HTTP Range endpoints (`/v1/runs/{id}.parquet` and `/v1/annotations.parquet`), using Kura's RAM and NVMe caches. Both endpoints need a `read` token when tokens are enforced. In that case the generated SQL starts with a DuckDB HTTP secret that adds the header for this server only:

  ```sql
  CREATE OR REPLACE SECRET kura_http_auth (
      TYPE http,
      EXTRA_HTTP_HEADERS MAP {'Authorization': 'Bearer <KURA_READ_TOKEN>'},
      SCOPE 'http://127.0.0.1:18095/'
  );
  ```

  `SCOPE` ends in `/`, so DuckDB sends the header only to URLs under this server's base URL (for a proxy path such as `https://proxy.example.com/kura/`, never to `https://proxy.example.com/kura-other/`).

  Kura never puts your real token in the SQL. Replace `<KURA_READ_TOKEN>` before running it. Avoid `sed "s/<KURA_READ_TOKEN>/$KURA_READ_TOKEN/"`: a token containing `/`, `&` or `\` breaks or changes the `sed` replacement, and one containing `'` ends the SQL string early. This version escapes `'` for SQL and treats every other character literally (export `KURA_READ_TOKEN` first so Python can read it):

  ```bash
  curl -s -H "Authorization: Bearer $KURA_READ_TOKEN" "$KURA_URL/v1/duckdb/view.sql" \
    | python3 -c 'import os, sys; sql = sys.stdin.read(); tok = os.environ["KURA_READ_TOKEN"].replace(chr(39), chr(39) * 2); sys.stdout.write(sql.replace("<KURA_READ_TOKEN>", tok))' \
    | duckdb
  ```

  If you leave the placeholder in, DuckDB fails with `HTTP 401 Unauthorized`.

  **Behind a TLS-terminating reverse proxy**, Kura itself only sees plain HTTP, so by default it builds `http://<Host header>` URLs. DuckDB would then send your bearer token unencrypted. Pass the public HTTPS address explicitly: `GET /v1/duckdb/view.sql?source=http&base_url=https://kura.example.com`. The generated `read_parquet` URLs and the secret's `SCOPE` then both use `https://`.
- `?source=local` points directly at local `.krun` paths when Kura runs with `--data-dir`.
- `?source=s3` points directly at `s3://<bucket>/<prefix>/runs/<id>.krun` URIs when Kura runs against S3.

You can also fetch the live run list as JSON from `GET /v1/runs` and load those paths directly in PyArrow or Polars.
