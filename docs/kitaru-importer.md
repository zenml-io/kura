# Import Kura traces into Kitaru

[`examples/kura_kitaru_importer.py`](../examples/kura_kitaru_importer.py) moves traces from Kura into Kitaru. It is a self-contained Kitaru importer script (phase 1 of issue #23): nothing lives in the Kitaru repo, and a Kitaru admin registers the file directly.

The script runs inside a Kitaru worker's Python (3.11 or newer) and needs only what the worker already has: `kitaru`, `pydantic` and `httpx`. It needs **Kitaru 0.27.0 or newer**; the script's PEP 723 header and the repo's `dev` extra both ask for `kitaru>=0.27.0`. It reads Kura in two ways:

- **From a file.** You run `POST /v1/export` yourself, check what is in the file, and hand it over. Only what is in the file leaves Kura.
- **From a running Kura.** A Kitaru worker calls Kura's HTTP API with a Kura search query as the filter. Only traces that match the query leave Kura.

Both ways go through the same parser, so a trace imported from a file and the same trace fetched live become identical Kitaru sessions.

## Try it locally

You need no Kitaru server for these steps.

```bash
# 1. Export some traces from Kura (a time window is required; see "Known gaps").
curl -s http://127.0.0.1:18095/v1/export -H 'content-type: application/json' \
  -H "Authorization: Bearer $KURA_READ_TOKEN" \
  -d '{"q": "start:>now-7d", "limit": 2000}' > kura-export.jsonl

# 2. Dry run: one line per session that would be imported.
uv run --with kitaru examples/kura_kitaru_importer.py kura-export.jsonl
uv run --with kitaru examples/kura_kitaru_importer.py kura-export.jsonl --group-by trace

# 3. Kitaru's own offline check (loads the script in a child process, validates every item).
uv run --with 'kitaru[cli]' kitaru importer test examples/kura_kitaru_importer.py \
  --entrypoint importer --payload kura-export.jsonl --params '{"group_by": "thread"}'
```

The tests live in `tests/test_kura_kitaru_importer.py` (file mode) and `tests/test_kura_kitaru_importer_live.py` (live mode). They use a real Kura export (`tests/fixtures/kura_export.jsonl`) and, when `.cache/.bin/kura` or `KURA_BIN` exists, also run against a real Kura binary.

## Register it with Kitaru (needs authorization)

Registering creates state on a Kitaru server and cannot be repeated with the same name, so only run it once someone has approved it.

```bash
kitaru importer register kura \
  --server "$KITARU_API_URL" \
  --provider kura \
  --script examples/kura_kitaru_importer.py \
  --entrypoint importer \
  --connection-schema examples/kura_kitaru_connection_schema.json \
  --display-version 0.1.0

# Store the Kura URL and read token once, on the Kitaru server:
kitaru connection create kura-prod --importer kura \
  --set KURA_URL=https://kura.internal:18095 --set-secret KURA_READ_TOKEN=...

# After changing the script, register a new immutable version instead:
kitaru importer version register kura --server "$KITARU_API_URL" \
  --script examples/kura_kitaru_importer.py --entrypoint importer --display-version 0.1.1
```

Use `--entrypoint parse` instead of `importer` for a file-only importer that never calls Kura.

Then import:

```bash
# From a file
kitaru session import kura-export.jsonl --importer kura@latest --agent support-agent@latest \
  --params '{"group_by": "thread"}' --media-type application/x-ndjson --wait

# From a running Kura: traces with an error span that started in the last 7 days
kitaru session import --importer kura@latest --agent support-agent@latest \
  --since 7d --query '{"q": "status:error"}' --connection kura-prod --wait

# Everything Kura received since yesterday, through the change feed
kitaru session import --importer kura@latest --agent support-agent@latest \
  --since 1d --query '{"mode": "changes"}' --params '{"group_by": "trace"}' --wait
```

Without a connection, the worker's own environment must hold `KURA_READ_TOKEN` (and `KURA_URL`), and only a worker started with `--selector kitaru/requires-credentials=kura` picks up the task.

## The six decisions

### 1. What one Kitaru session is

**Default: one session per Kura thread** (`thread_id`). Each trace in the thread is one turn. Turns are ordered by `turn_index`, then by start time, then by `trace_id`, exactly as Kura orders a thread.

A trace always stays in one session, even when its spans carry different `thread_id`s. This happens when only the root span has an OpenTelemetry conversation id: Kura gives every span without one the thread `thread-<trace_id>`. Splitting by raw `thread_id` would put the root in one session and its children in another, with every child cut off from its parent. Instead, the whole trace goes to its root span's thread (if the trace has no root, a real conversation id wins over the `thread-<trace_id>` fallback). Each node still keeps its own raw value in `kura.thread_id`. File mode and live mode use the same rule, so both give the same sessions.

Pass `--params '{"group_by": "trace"}'` for **one session per trace** instead.

Concretely: a support conversation with three user messages is one Kura thread with three traces. With the default it becomes one Kitaru session with all three turns. With `group_by: trace` it becomes three Kitaru sessions.

The session is `failed` when any turn's root span failed (status `error` or `timeout`). Its `inputs` is the prompt of the first turn's root span, and its `outputs` is the completion of the last turn's root span. If no root span has a prompt (or completion), that field stays empty rather than borrowing an LLM span's prompt, which usually includes the system prompt.

### 2. The stable id, and threads that keep growing

The session `external_id` is the Kura `thread_id` (or the `trace_id` with `group_by: trace`). Node `external_id`s are Kura `span_id`s.

What Kitaru does today (checked in `src/kitaru/task/importer.py`, Kitaru 0.28.0): Kitaru 0.24.0 and later skip a session whose `(imported_from, external_id, agent_id)` already exists. A skipped session is **not** updated. Inside a single import run, a session yielded twice gets the second copy's nodes added, which is why `fetch` puts every trace of a thread into one payload.

So, a concrete scenario: on Monday you import thread `t-42` with two turns. On Tuesday the user sends a third message and you import again. Kitaru sees `t-42` again and skips it. **The third turn never reaches Kitaru.**

Three ways to live with that, from simplest to most involved:

- **Use `group_by: trace` for incremental imports.** Each new turn is a new trace, so it becomes a new session with a new id. Re-importing old traces is skipped harmlessly. This is the recommended setup for the change feed.
- **Import threads only once they are quiet.** For one-off backfills, pick a time window that ends well before now, so live conversations are not cut off half way.
- **`external_id_mode: snapshot`.** The id becomes `thread_id@<hash>`, where the hash covers the set of `(trace_id, span_id)` identities in the session (not the span contents). The same thread content always gives the same id (re-imports are skipped), and a thread that gained spans gets a new id, so Kitaru creates a fresh session holding the whole thread. The older, shorter session stays in Kitaru; you clean it up yourself.

The same skip applies inside one trace: a span written to an already imported trace later (for example an evaluator span an hour after the run) never reaches Kitaru in `stable` mode. `snapshot` mode catches that case too, because the new span changes the hash.

### 3. Field mapping

Each Kitaru field is filled only when a Kura column supports it without guessing. Every node also keeps its raw Kura values in `metadata` (`kura.span_id`, `kura.thread_id`, `kura.turn_index`, `kura.agent`, `kura.span_type`, `kura.status`, `kura.arrival_time_ms`).

| Kura column | Kitaru node field | Rule |
|---|---|---|
| `span_id` | `external_id` | If two traces of one session share a `span_id` (span ids are unique only per trace), both become `trace_id/span_id`. |
| `parent_span_id` | `parent_external_id` | A parent that is not in the export: the span becomes a root, and `kura.missing_parent_span_id` keeps the original id. Parent loops in hand-made files are cut (`kura.parent_cycle`). |
| `trace_id` | `trace_id` | |
| `span_type` | `node_type` | `llm` → `llm_call`, `tool` → `tool_call`. `agent` → `subagent_call` (with `subagent_id` = the agent name) only when its `agent` differs from its parent's. Every other value, and a root `agent` span, → `span`, with `kura.span_type_unrecognized` for values other than `llm`/`tool`/`agent`. |
| `status` | `status`, `error` | `error`, `timeout` → `failed` (Kura's own definition of an error span). `ok`, `unset` → `completed`. Any other value → `completed` plus `kura.status_unrecognized`, because Kura only stores finished spans and does not count these as errors. `error` is the `exception.type: exception.message` from Kura's preserved `_events`, else `Kura span status: <status>`. |
| `start_time_ms`, `end_time_ms` | `started_at`, `ended_at` | UTC, millisecond exact. |
| `prompt` | `inputs = {"prompt": ...}`, selector `/prompt` | |
| `completion` | `outputs = {"completion": ...}`, selector `/completion` | |
| `tool_io_text` | `outputs = {"tool_io_text": ...}` | **Never split.** See below. |
| `model`, `provider`, `tool_name` | `model`, `model_provider`, `tool_name` | `requested_model` stays empty: Kura keeps one model column and prefers the response model, so request vs response is unknown. |
| `input_tokens`, `output_tokens` | `tokens` | Kura stores "not reported" as `0`, so `tokens` is set only when one of them is above `0`. |
| `cost_usd` | `cost` | Set only when above `0`, for the same reason. |
| `attributes_json` | `attributes` | Decoded JSON; kept as the raw string (with `kura.attributes_not_json`) if it does not decode. |

**Why `tool_io_text` is not split into tool inputs and outputs.** Kura's OTLP decoder writes tool arguments, tool results and exception text into this one column (for example `args: {...}`, then `result: ...` or `exception: ...` on later lines) and does not keep the original attributes. A tool argument can itself contain a line starting with `result: `, so any split would be a guess that is sometimes wrong. The importer puts the whole text under `outputs.tool_io_text` (it is a record of what the call did, and failure text belongs there) and marks the node with `kura.tool_io_combined: true`. A tool node's `inputs` is only set when the span also has a `prompt`.

`framework` stays empty: Kura does not record which agent framework produced a span.

### 4. How the data is fetched

**File mode** (`parse`). Reads Kura's span JSONL: `POST /v1/export`, `GET /v1/traces/{id}?detail=true`, `GET /v1/threads/{id}?detail=true`, or the rows of `GET /v1/changes`. A bad line becomes an `ImportFailure` for that line, and the whole session that line belonged to is skipped too, so Kitaru never stores a session with a hole in it that a re-import could not fix.

Sometimes the parser cannot tell which session a bad line belonged to: the line is not JSON (a truncated export cut off mid-record, say), or it has no `thread_id` (`trace_id` with `group_by: trace`). Then **no session from that payload is imported**, and the only output is the `ImportFailure` for that line. Concretely: an export is cut off half way through a child span of thread `t-42`. Importing the rest would store `t-42` without that child. When you fix the export and import again, Kitaru would skip `t-42` because the id already exists, and the child would never arrive. Failing the payload means the corrected re-import works.

Lines are split on `\n` only. Kura writes U+2028 and U+2029 unescaped inside JSON strings, and a prompt containing one must stay a single record.

**Live mode** (`fetch`). Kitaru passes its import query (`since`, `until`, `trace_ids`, `concurrency`) plus these Kura fields from `--query`:

| Field | Default | Meaning |
|---|---|---|
| `mode` | `export` | `export`: `POST /v1/export` with cursor paging (`"cursor": ""`, then `X-Kura-Next-Cursor` until it is absent). `changes`: walk `GET /v1/changes`, then export every trace it touched. |
| `q` | none | Kura search query. A trace is selected when any of its spans matches; the whole trace is exported. |
| `after` | none | `changes` mode: resume after this feed position. Kitaru still requires `--since` on every import without `trace_ids`, so pass both; `after` then sets the starting position and `since` is not used for it. |
| `settled_for_ms` | `60000` | `changes` mode: hold back traces that received a span in the last minute, so half-finished traces (which Kitaru would never update) are not imported. |
| `expand_threads` | `false` | Also fetch the other traces of each selected thread (`GET /v1/threads/{id}?detail=true`). This sends traces that did **not** match `q`; leave it off when the filter is a data-sharing boundary. |
| `include_annotations` | `false` | See decision 6. |
| `page_limit` | `500` | Traces per export page (Kura caps a page at 2,000 traces, 50,000 spans, 64 MiB). |

What `since` and `until` mean depends on the mode:

- In `export` mode they are a **span start-time** window: Kura gets `(<q>) AND start:>=<since ms> AND start:<<until ms>`.
- In `changes` mode they are a **Kura ingest-time** window: the importer starts the feed just before the first span Kura stamped at or after `since` (position `p1.<since ms - 1>.<max ulid>.<max ulid>`) and stops at the first span stamped at or after `until`. For scheduled runs, start each run's `since` at least `settled_for_ms` before the previous run, so a trace held back last time is picked up; the overlap costs nothing, because Kitaru skips sessions it already has. The importer logs the feed position to resume from (`after`) at `INFO` level when it finishes walking the feed. Save that position as your checkpoint only after Kitaru reports the import itself succeeded; if you save it first and the import then fails, the next run starts after traces that never reached Kitaru.

If Kura answers `has_more: true` with a `next_position` that is missing, unchanged, or one already seen in this walk, the import stops with an error instead of looping forever. `export` mode does the same when Kura returns the same cursor twice.

**Kura's address.** It comes only from `KURA_URL` in the connection or the worker's environment, else `http://127.0.0.1:18095`. The import query has no URL field, and a `base_url` key in `--query` is rejected. The reason: the worker sends the read token to whatever address it calls. If a per-import query could set the address, anyone allowed to start an import could point it at their own server and collect the token.

**Credentials.** The worker sends `Authorization: Bearer $KURA_READ_TOKEN` when that variable is set, the same variable name Kura's own `--read-token` uses. It comes from a Kitaru connection (`examples/kura_kitaru_connection_schema.json`) or from the worker's environment, the same way Kitaru's built-in API importers read their provider keys. It is never read from the import query, because Kitaru stores the query with the import. A `401`/`403` stops the import with a message naming `KURA_READ_TOKEN`. A `429` from Kura's query limiter is retried after `Retry-After` (1 second when the header is missing or not a finite number, at most 60 seconds, at most 10 retries). Any other status outside `2xx` stops the import, redirects included: the client does not follow them, and treating one as success would silently import nothing. The error quotes at most 300 characters of Kura's response body, with control characters replaced and the token (or any `Bearer ...` value) redacted, because Kitaru stores and shows the error text.

`fetch` collects the whole selection before yielding, then yields one payload per thread, oldest first. Memory therefore grows with the size of the selection; narrow `since`/`until` or `q` for very large imports.

### 5. Repeated spans

Kura on `main` stores each `(trace_id, span_id)` once (#9), but an export from an older Kura, or a hand-edited file, can repeat a span. Kitaru's `flatten_nodes` rejects a session with a repeated node id, so one repeated span would fail the whole session.

The parser keeps one copy per `(trace_id, span_id)` using Kura's winner rule: the largest `arrival_time_ms`, then the largest `end_time_ms`, then the copy that appears later in the file (the nearest a file gets to Kura's "later commit"). It records what it dropped: `kura.duplicate_copies_dropped` on the winning node and `kura.duplicate_spans_dropped` on the session.

### 6. Kura annotations

**Off by default; opt in with `"include_annotations": true` in live mode.**

When on, the importer reads `GET /v1/annotations?thread_id=...` for each thread and `GET /v1/annotations?trace_id=...` for each trace, and stores the effective annotations (one per target, key and source, exactly as Kura returns them) under the session's `metadata["kura.annotations"]`. In a file, the same data can be appended as lines of the form `{"kura_annotation": {...}}`.

Why only metadata, and why off by default:

- Kitaru has its own evaluations. Turning a Kura score into a Kitaru evaluation would need a mapping from Kura's free-form `key`/`source` to a Kitaru evaluator, which the data does not give us.
- Kura annotations change after import ("latest wins" by commit order), but a Kitaru session is never updated by a re-import. Imported scores are a snapshot from import time and can go stale, so the user should ask for them knowingly.
- It costs one extra request per thread and per trace.

The reverse direction, Kitaru evaluation scores written into Kura as annotations, is [kitaru-writeback.md](kitaru-writeback.md). It relies on the `external_id` and `kura.grouping` metadata described in decisions 1 and 2.

## Known gaps and follow-ups

- `POST /v1/export` with an empty or missing `q` (and no `trace_ids`) returns no traces, although the search grammar says an empty `q` matches all spans. The importer always sends a time window, so it is not affected, but a hand-run export needs a filter such as `start:>=0`.
- Very large threads are held in memory by `fetch` until the whole selection is read (see decision 4).
- The other direction (Kitaru scores back to Kura as annotations, Kitaru checks as Kura saved rules) is in [kitaru-writeback.md](kitaru-writeback.md).
- Phase 2, once Kura is public: turn this script into `plugins/packages/kura-importer/` in the Kitaru repo, following its importer skill.
