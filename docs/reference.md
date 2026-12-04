# Reference

This page lists Kura's exact CLI options, HTTP endpoints, search query grammar, Parquet column schema, and MCP tools.

## CLI flags and environment variables

Run `kura --help` to inspect the installed binary's options.

| Flag | Environment variable | Default | Description |
| :--- | :--- | :--- | :--- |
| `--listen <ADDR>` | — | `127.0.0.1:18095` | HTTP bind address (`host:port`). |
| `--data-dir <PATH>` | `KURA_DATA_DIR` | unset | Local single-process storage directory (disables S3). |
| `--s3-endpoint <URL>` | `KURA_S3_ENDPOINT` | `http://127.0.0.1:19000` | S3-compatible endpoint URL. |
| `--s3-bucket <NAME>` | `KURA_S3_BUCKET` | `kura-engine` | Target S3 bucket name. |
| `--s3-region <REGION>` | `KURA_S3_REGION` | `us-east-1` | AWS/S3 region. |
| `--s3-access-key <KEY>` | `KURA_S3_ACCESS_KEY` | `kuraadmin` | S3 access key ID. |
| `--s3-secret-key <SECRET>` | `KURA_S3_SECRET_KEY` | `kurabenchpassword` | S3 secret access key. |
| `--s3-session-token <TOKEN>` | `KURA_S3_SESSION_TOKEN` | unset | Optional temporary AWS STS / SSO session token (`x-amz-security-token`). |
| `--s3-prefix <PREFIX>` | `KURA_S3_PREFIX` | `kura` | Key prefix inside the bucket (`<prefix>/CURRENT`, `<prefix>/runs/`, `<prefix>/annotations/`). |
| `--s3-max-retries <N>` | — | `2` | S3 retry attempts on transient errors. object_store also retries `409 Conflict` on `If-Match` this many times, inside each of Kura's 4 attempts (3 Kura retries), so a persistent `409` costs `4 * (1 + N)` requests: 12 at the default, failing after roughly 1.5 to 2.7 s. See [storage answers](operations.md#how-kura-handles-each-storage-answer). |
| `--cache-mb <MB>` | — | `512` | In-memory byte-range and sidecar cache budget in MiB. |
| `--disk-cache-dir <PATH>` | `KURA_DISK_CACHE_DIR` | unset | Optional NVMe persistent cache directory (S3 mode only). |
| `--disk-cache-mb <MB>` | — | `2048` | Maximum NVMe cache size in MiB. |
| `--read-only` | — | `false` | Open without fencing or locking; reject write APIs with `405`. |
| `--replica-poll-ms <MS>` | — | `2000` | Interval for `--read-only` replicas to poll `CURRENT` ETag (minimum effective `100` ms). |
| `--mcp-stdio` | — | `false` | Serve MCP JSON-RPC 2.0 on stdin/stdout instead of HTTP. |
| `--admin-token <TOKEN>` | `KURA_ADMIN_TOKEN` | unset | Bearer token with the `admin` role (every route). Logged as `admin`. |
| `--read-token <TOKEN>` | `KURA_READ_TOKEN` | unset | Bearer token with the `read` role (read, search, export, tail, MCP read tools). Logged as `read`. |
| `--ingest-token <TOKEN>` | `KURA_INGEST_TOKEN` | unset | Bearer token with the `ingest` role (`POST /v1/traces`, `POST /v1/ingest` only). Logged as `ingest`. |
| `--annotate-token <TOKEN>` | `KURA_ANNOTATE_TOKEN` | unset | Bearer token with the `annotate` role (everything `read` covers, plus `POST /v1/annotations` and MCP `kura_annotate`). Logged as `annotate`. |
| `--rules-token <TOKEN>` | `KURA_RULES_TOKEN` | unset | Bearer token with the `rules` role (everything `read` covers, plus creating, replacing, deleting and backfilling saved rules). Logged as `rules`. |
| `--tokens-file <PATH>` | `KURA_TOKENS_FILE` | unset | JSON file of named tokens (`{"tokens": [{"name", "role", "token"}]}`), reloaded within a second of a change. See [operations.md](operations.md#named-tokens-from-a-file-rotation-without-downtime). |
| `--wal-zstd-level <N>` | — | `3` | Zstd compression level for ingested WAL `.krun` files. |
| `--compact-zstd-level <N>` | — | `6` | Zstd compression level for compacted `.krun` files. |
| `--compact-batch-max-rows <N>` | — | `55000` | Maximum rows merged per background compaction step. |
| `--auto-compact-wal-runs <N>` | — | `32` | Trigger compaction when WAL run count reaches `N` (`0` disables background compaction). |
| `--auto-compact-wal-rows <N>` | — | `48000` | Trigger compaction when total WAL rows reach `N`. |
| `--retention-days <DAYS>` | — | unset | Age threshold in days for automatic retention expiry. |
| `--retention-keep-errors` | — | `false` | Keep traces with `error` or `timeout` spans during retention. |
| `--retention-keep-annotated` | — | `false` | Keep traces or threads with annotations during retention. |
| `--orphan-gc-grace-secs <S>` | — | `3600` | Minimum age in seconds before unreferenced `.krun` or `.kannot` objects are deleted. |
| `--retired-deletion-grace-secs <S>` | — | `30` | Delay in seconds before deleting retired runs after local pins drain. |
| `--max-concurrent-ingests <N>` | — | `16` | Maximum concurrent ingest requests. |
| `--max-concurrent-queries <N>` | `KURA_MAX_CONCURRENT_QUERIES` | `8` | Maximum concurrent heavy read queries (`1..=1024`; excess returns `429`). |
| `--query-timeout-secs <S>` | `KURA_QUERY_TIMEOUT_SECS` | `30` | Per-query deadline in seconds (`1..=3600`; timeout returns `504`). |
| `--rules-poll-ms <MS>` | `KURA_RULES_POLL_MS` | `1000` | Pause between passes of the [saved-rule](#saved-rule-reference) watcher on the writer. |
| `--rules-settled-ms <MS>` | `KURA_RULES_SETTLED_MS` | `30000` | How long a trace must receive no new spans before saved rules judge it, for rules without their own `settled_for_ms`. |
| `--sql-memory-limit-mb <MB>` | `KURA_SQL_MEMORY_LIMIT_MB` | `256` | Memory one `POST /v1/sql` / `kura_sql` query may use (`16..=65536`); a query that needs more fails with `400`. Only used by `--features sql` builds. |
| `--promote-attr <PATH:TYPE,...>` | `KURA_PROMOTE_ATTRS` | unset | Attributes written as typed `attr.<path>` Parquet columns plus `cols` sidecar numbers in new runs (`f64`, `i64`, `bool`, `string`; up to 32; repeatable). See [Promote attributes](instrumentation.md#promote-attributes-to-typed-columns). |

### `kura check-store`

`kura check-store` checks an object store (or a `--data-dir`) for what Kura's `CURRENT` protocol needs, then exits: `0` if every check passes (including `cleanup`, which needs `DeleteObject`), `1` if any fails, `2` if it could not run or a server flag was typed before `check-store`. Without a subcommand `kura` runs the server as above. See [Verify your object store](operations.md#verify-your-object-store-kura-check-store).

| Flag | Environment variable | Default | Description |
| :--- | :--- | :--- | :--- |
| `--s3-endpoint`, `--s3-bucket`, `--s3-region`, `--s3-access-key`, `--s3-secret-key`, `--s3-session-token`, `--s3-prefix` | `KURA_S3_*` | as for the server | The bucket and prefix to check. Probe objects go under `<prefix>/_kura_check_store/<ulid>/`; exactly those keys are deleted afterwards. A `user:password@` in the endpoint is printed as `***@`. |
| `--s3-max-retries <N>` | — | `0` | Retries object_store makes on its own (5xx, timeouts, `409` on `If-Match`) before Kura's own `409` retries; `0` shows every raw `409`. |
| `--data-dir <PATH>` | `KURA_DATA_DIR` | unset | Check a local data directory instead (takes its writer lock). |
| `--concurrency <N>` | — | `16` | Concurrent writers per race round (`2..=256`): `If-Match` PUTs in `cas-race`, `If-None-Match: *` creates in `create-race`. |
| `--rounds <N>` | — | `5` | Rounds of each race (`1..=100`); `create-race` creates (and cleanup deletes) one fresh key per round. |
| `--json` | — | `false` | Print the report as JSON (`checks`, `race` counts of `412` / `409` answers and stale-ETag refusals, `create_race` counts of `412` / `409` answers and quiet re-create refusals, `cleanup` with `removed`, `leftover` and `errors`). |

## HTTP endpoints

The **Role** column is the token role a route needs (`admin` covers every role; `annotate` and `rules` also cover `read`). Kura enforces roles whenever `--listen` is not a loopback address or any token is configured; clients send `Authorization: Bearer <token>`. A missing or unknown token gets `401`, a token with the wrong role gets `403`. On a loopback listener with no tokens configured, every route is open. `public` routes never need a token. See [Lock down authentication](operations.md#lock-down-authentication).

### Ingest

| Method & Path | Role | Description |
| :--- | :---: | :--- |
| `POST /v1/traces` | ingest | Ingest OTLP/protobuf (`application/x-protobuf`) or OTLP/JSON (`application/json`). Supports `Content-Encoding: gzip` and `zstd`. Max 256 MiB decompressed. |
| `POST /v1/ingest` | ingest | Ingest canonical JSON `{ "batch_id"?, "spans": [...] }`. Supports `gzip` and `zstd`. Max 256 MiB decompressed. |

Both ingest routes store each span identity `(trace_id, span_id)` once as far as every read is concerned. When the same identity arrives more than once, the winner is the copy with the largest `arrival_time_ms`, then the largest `end_time_ms`, then the latest commit (later position in a batch; across runs, the run whose rows were committed at the later `CURRENT` generation, which a rewrite or compaction output keeps from its sources; inside one run, the later row). Losing copies are dropped before the WAL run is written (repeats inside one batch), at compaction, or hidden at read time when they sit in another run, so `stats.total_rows`, search counts and hits, aggregates, trajectory queries, trace and thread loads, exports and `kura_spans` all count each span once. `spans_accepted` in the ingest receipt counts the rows written after in-batch repeats are dropped. The raw per-run files from `GET /v1/runs/{id}.parquet` still hold every stored copy until compaction removes it, and `GET /v1/tail` emits each ingested batch as it commits, so a re-sent span appears in the tail stream again. Runs written before span dedup may hold two copies of one span in the same file; reads hide the losing copy there too, and compaction removes it.

### Query, search, and analytics

| Method & Path | Role | Description |
| :--- | :---: | :--- |
| `POST /v1/search` | read | Complex full-text, metadata, JSON attribute, and annotation search. Body: `{ q, limit?, count?, group_by?, return?, cursor?, sample? }`. `limit` defaults to `50` (max `500`); `count` is `"exact"`, `"bound"`, or `"none"`; `return` is `"spans"` or `"traces"`. Returns `next_cursor` while more hits remain; `sample: { n, seed }` returns a [seeded sample](#paging-cursors-sampling-and-the-change-feed). |
| `POST /v1/aggregate` | read | Grouped and time-bucketed rollups from sidecars (Parquet is read only to verify a quoted phrase in `q`, and for numeric `attr.<path>:<cmp><number>` clauses in `q` or `attr_metrics` paths that a run did not promote, which parse `attributes_json`). Body: `{ q?, window_start_ms?, window_end_ms?, grain?, bucket?, group_by?, score_keys?, attr_metrics?, sort_by?, limit? }`. `grain`: `"spans"` \| `"traces"` \| `"threads"`. `bucket`: `1m..=30d`. Max 4 `group_by` dims, 8 `score_keys`, 8 `attr_metrics` paths (`grain: "spans"` only; each row gets `attr_metrics.<path>` = `{count, sum, avg, min, max, p50, p95, p99}`; `sum` and `avg` are exact, percentiles are exact up to 4,096 values per group and above that use the 4,096 values whose span ids hash lowest, so compaction never changes a statistic; a leading `attr.` in any case is optional). `p50`/`p95`/`p99_duration_ms` follow the same rule per span, trace or thread id. With `grain: "traces"` or `"threads"`, the window selects traces (threads) that have a span starting inside it (and matching `q`). `limit` `1..=1000` (default `100`). |
| `POST /v1/traces/query` | read | Sidecar-only trace tree and trajectory pattern queries (`root`, `any_child`, `any_node`, `no_node`, `tool_count`, `min_depth`, `min_handoff_depth`, `sequence`, [`step_pattern`](#step-pattern-reference), `ordering` (with optional `within_ms`), `min_repeat_tool_loop`, `stuck_agent`, `score_filter`, `min_total_cost_usd`, `open`, `agent`, `window_start_ms`, `window_end_ms`, `limit` `1..=500`, `cursor`). Returns `next_cursor` while more traces remain. |
| `POST /v1/threads/query` | read | Sidecar-only multi-turn thread pattern queries (`agent`, `window_start_ms`, `window_end_ms`, `min_repeated_prompts`, `ended_after_error`, `min_traces`, `score_filter`, `limit` `1..=500`, `cursor`). Returns `next_cursor` while more threads remain. |
| `POST /v1/traces/diff` | read | Step-by-step trajectory diff. Body: `{ "trace_a": "...", "trace_b": "...", "align"?: false }`. Every step in `steps_a` / `steps_b` has `step_index` (0-based) and `step` (1-based, see [Step numbers](#step-numbers)). `"align": true` adds a sequence-aligned [`alignment`](#aligned-trace-diff-reference). |
| `POST /v1/traces/variants` | read | Sidecar-only grouping of traces by step order, most common first, with optional deviations from a reference path. Body: `{ q?, window_start_ms?, window_end_ms?, sequence_by?, collapse_repeats?, max_steps?, limit?, examples?, rename_rules?, reference_sequence?, reference_trace_id?, deviation_limit? }`. See [trace variants](#trace-variants-reference). |
| `GET /v1/threads` | read | List recent threads from sidecars. Query params: `limit` (default `50`), `agent`, `status`. |
| `GET /v1/traces/{trace_id}` | read | Stream NDJSON spans for one trace (ULID or 32-char hex). Add `?detail=true` for all 22 columns. |
| `GET /v1/traces/{trace_id}/spans/{span_id}/field` | read | One byte range of one text field of one span. Query params: `field` (`prompt`, `completion`, `tool_io_text`, `attributes_json`), `offset` (UTF-8 bytes, default `0`, must fall on a character boundary), `length` (default `65536`, max `4194304`, at least `1`; a range that would end inside a UTF-8 character is rounded up to the end of that character, so `length` can come back a few bytes larger than asked). Returns JSON `{ trace_id, span_id, step, field, present, total_bytes, offset, length, next_offset, remaining_bytes, text }`; follow `next_offset` until it is `null` to read the rest. |
| `GET /v1/threads/{thread_id}` | read | Stream NDJSON spans for one thread in turn order. Add `?detail=true` for all 22 columns. |
| `POST /v1/spans/filter` | read | Top-K narrow metadata filter. Body: `{ agent, status, window_start_ms, window_end_ms, top_k }`. |
| `GET /v1/search/count-by-agent` | read | Legacy substring count grouped by agent (`?q=...`). |
| `GET /v1/search/spans` | read | Legacy substring search with snippets (`?q=...&limit=50`). |
| `GET /v1/tail` | read | Live Server-Sent Events stream of newly committed spans matching `?q=...`. It emits each ingested batch as it commits, so a re-sent span is emitted again (no [repeated-span](#ingest) dedup). Emits `span` and `gap` events plus 15s keepalives. Max 64 concurrent subscribers. |
| `GET /v1/changes` | read | Resumable change feed: committed spans after `?after=<position>` in commit order. Query params: `after`, `q` (URL-encoded [search grammar](#search-query-grammar)), `limit` (default `100`, max `1000`), `settled_for_ms`. Returns `{ changes, next_position, has_more, horizon_ms, held_back_traces }`. |

### Annotations, export, DuckDB, and MCP

| Method & Path | Role | Description |
| :--- | :---: | :--- |
| `GET /v1/annotations` | read | List effective live annotations (one per target, `key`, and `source`), newest commit first. Optional filters: `trace_id`, `thread_id`, `key`. See [Which annotation wins](querying.md#which-annotation-wins). |
| `POST /v1/annotations` | annotate | Append one annotation object or an array of up to 1,000 objects (`trace_id`, `span_id`, `thread_id`, `key`, `score`, `label`, `comment`, `source`, `idempotency_key`). Targets need not exist yet. With `?skip_missing=true`, Kura drops items whose target has no live span when the batch commits (the exact `span_id` for a span target, any span of the trace or thread otherwise), writes the rest, and adds `annotations_skipped` to the receipt; the check and the commit hold the lock `POST /v1/admin/delete` holds, so an erasure can never land between them. A batch whose every item is dropped writes nothing; a batch whose `idempotency_key` already committed is answered as a retry (`annotations_skipped` absent) before targets are checked. A `thread_id` with leading or trailing whitespace is a `400` with `skip_missing` (ingest keeps `"case "` and `"case"` apart). `409` means `CURRENT` kept moving or this writer was fenced out: nothing was written, retry. |
| `GET /v1/annotations.parquet` | read | Cached Zstd Parquet snapshot of effective live annotations with `ETag`, `If-Match`, `If-Range`, and HTTP `Range` support. Also supports `HEAD`. |
| `POST /v1/export` | read | Export matching traces (`{ q?, trace_ids?, format?, limit?, cursor?, sample? }`; omitting both `q` and `trace_ids` exports every live trace, while an explicit `"trace_ids": []` exports zero) as `"jsonl"` (default) or `"parquet"`. Caps per page: 2,000 traces, 50,000 spans, 64 MiB. `"cursor": ""` starts a paged export; the next cursor comes back in the `X-Kura-Next-Cursor` header. |
| `GET /v1/duckdb/view.sql` | read | Return `CREATE OR REPLACE VIEW` SQL for `kura_spans`, `kura_traces`, `kura_threads`, and `kura_annotations`. Query params: `source` (`http`, `s3`, `local`), `view` (default `kura_spans`), `base_url`. With `source=http` on a server that enforces tokens, the SQL starts with a DuckDB `CREATE OR REPLACE SECRET` that sends `Authorization: Bearer <KURA_READ_TOKEN>`; replace the placeholder with a real token. |
| `POST /v1/sql` | read | Run one read-only SQL `SELECT` over `kura_spans`, `kura_traces`, `kura_threads`, `kura_annotations` (`--features sql` builds; otherwise `501 Not Implemented` with `{"error": "..."}`). Body `{ sql, limit?, cursor? }`. See [SQL reference](#sql-reference). |
| `GET /v1/runs` | read | JSON metadata list of all live runs in `CURRENT` (with `http_path`, `s3_uri`, and `local_path`). |
| `GET /v1/runs/{id}.parquet` | read | Cached HTTP Range (`206 Partial Content`) and `HEAD` endpoint over live `.krun` files. |
| `POST /mcp` | read | MCP JSON-RPC 2.0 endpoint (`initialize`, `ping`, `tools/list`, `tools/call`). Every call needs `read` (or a role that covers it); `kura_annotate` also needs `annotate`, and `kura_save_rule`, `kura_delete_rule` and `kura_backfill_rule` need `rules` (`admin` covers both; otherwise they return an MCP tool error). |

### Saved rules

See [Check every new trace with saved rules](querying.md#check-every-new-trace-with-saved-rules) and the [saved rule reference](#saved-rule-reference).

| Method & Path | Role | Description |
| :--- | :---: | :--- |
| `GET /v1/rules` | read | List saved rules: `{ "rules": [...] }`, sorted by name. |
| `POST /v1/rules` | rules | Create a rule at version 1. Returns `201` with the stored rule, `409` if the name is taken. |
| `POST /v1/rules/dry-run` | read | What a saved rule (`{ "name" }`) or an unsaved one (`{ "rule": {...} }`) would decide over `window_start_ms`..`window_end_ms`. Optional `limit` (default `100`, max `1000`) and `include_passes`. Returns counts for every judged trace plus the listed verdicts. Writes nothing. `404` when `name` names no saved rule. |
| `GET /v1/rules/{name}` | read | One rule, or `404`. |
| `PUT /v1/rules/{name}` | rules | Create or replace. A changed definition bumps `version`; re-sending the same definition keeps it. |
| `DELETE /v1/rules/{name}` | rules | Delete a rule (`404` if missing). Verdicts it already wrote stay as annotations. |
| `POST /v1/rules/{name}/backfill` | rules | Judge the rule over existing traces (or threads) and write the verdicts (`404` if missing). Body (all optional): `window_start_ms`, `window_end_ms`, `cursor`, `max_targets` (default `2000`, max `20000`; a call never judges more targets than that). Returns `{ judged, violations, passes, written, next_cursor? }`; pass `next_cursor` back as `cursor` with the same window to continue. |

### Admin, UI, and observability

| Method & Path | Role | Description |
| :--- | :---: | :--- |
| `POST /v1/compact` | admin | Compact all live WAL runs and annotation batches. |
| `POST /v1/admin/gc` | admin | Run configured retention expiry and fenced orphan GC. |
| `POST /v1/admin/retention` | admin | Run content-aware retention (`{ retention_days, keep_errors?, keep_annotated? }`). |
| `POST /v1/admin/delete` | admin | Targeted GDPR/PII erasure (`{ thread_id?, trace_id?, attr_path?, attr_value? }` with `AND` semantics). |
| `GET /` | public | Built-in zero-dependency trace explorer web UI. |
| `GET /v1/healthz` | public | Liveness check (`200 OK`). |
| `GET /v1/readyz` | public | Readiness check (`200 OK` if active, `503` if fenced out). Does no storage I/O. |
| `GET /v1/stats` | read | Live engine generation, run counts, storage bytes, and cache metrics. |
| `GET /metrics` | read | Prometheus text exposition metrics (`0.0.4`). |

### Common HTTP error codes

| Status | Meaning |
| :--- | :--- |
| `404 Not Found` | Unknown saved rule (`/v1/rules/{name}`), or an unknown trace, thread, or run file. |
| `400 Bad Request` | Invalid JSON, bad search syntax, unknown request field, field length violation, malformed cursor or feed position, or a cursor sent with a different query. |
| `401 Unauthorized` | Missing or unknown bearer token, more than one `Authorization` header, or off loopback with no tokens configured. |
| `403 Forbidden` | Valid token whose role does not cover the route (for example an `ingest` token on `POST /v1/search`). |
| `405 Method Not Allowed` | Write or admin mutation sent to a `--read-only` replica, or a method the route does not support (for example `GET /v1/search`). |
| `409 Conflict` | Manifest CAS conflict on a non-ingest operation, a rule name that already exists (`POST /v1/rules`), or `rules/CURRENT` changing under repeated concurrent edits. |
| `412 Precondition Failed` | `If-Match` ETag mismatch on `/v1/annotations.parquet` (retry read). |
| `429 Too Many Requests` | Read concurrency exceeded `--max-concurrent-queries` (includes `Retry-After: 1`). |
| `503 Service Unavailable` | Storage unavailable (including a store that answered `409 Conflict` to every one of Kura's retries, e.g. a locked bucket), fenced out (`/v1/readyz`), ingest failover retry, or `/v1/tail` subscriber cap reached. |
| `504 Gateway Timeout` | Query exceeded `--query-timeout-secs`. |
| `501 Not Implemented` | `POST /v1/sql` on a build without `--features sql`. |

## Search query grammar

Used by `POST /v1/search`, `POST /v1/aggregate` (`q`), `POST /v1/export` (`q`), `GET /v1/tail?q=...`, and MCP `kura_search`.

- **Limits:** Maximum query length `8192` bytes; maximum parenthesis or `NOT` nesting depth `64`. Empty or whitespace-only `q` matches all spans.
- **Operators and precedence (lowest to highest):** `OR`, then `AND` (or whitespace between adjacent terms), then unary `NOT` or `-`, then parentheses `(...)`. Boolean keywords `AND`, `OR`, and `NOT` must be uppercase.
- **Matching rules:** All text and metadata string matches are case-insensitive.
  - Bare ASCII word or compound identifier (`rate_limit_exceeded`, `claude-sonnet-4-6`, 3–64 bytes) uses exact FST lookup.
  - `"quoted phrase"` supports `\"` and `\\` escapes and performs exact case-insensitive substring verification against Parquet text.
  - `prefix*` scans FST prefixes (1–64 bytes of `[A-Za-z0-9_\-.]`).
  - `*infix*` scans FST substrings (minimum 3 characters inside `*...*`).
  - JSON escapes `\n`, `\r` and `\t` (two characters, read left to right so `\\` is one escaped backslash) separate words for bare terms and `prefix*`: `prompt:hello` matches `line1\nhello`, `prompt:nhello` does not. `*infix*`, quoted phrases and the legacy substring count still match the raw characters (`*nhello*` matches). The rule runs on lowercased text, so `\N`, `\R` and `\T` count too; an unescaped Windows path such as `C:\new` therefore indexes `ew`, while its JSON form `C:\\new` indexes `new`. Pre-upgrade WAL runs pick up the new words once compacted; runs that were already compacted before upgrading keep their old words until re-ingested.

| Syntax | Target | Example |
| :--- | :--- | :--- |
| `<term>` / `"phrase"` | `prompt`, `completion`, and `tool_io_text` | `"connection reset"` |
| `prompt:<expr>` | `prompt` column only | `prompt:"summarize this"` |
| `completion:<expr>` | `completion` column only | `completion:"cannot help"` |
| `tool:<expr>` | `tool_io_text` column only | `tool:rate_limit*` |
| `error:<expr>` | Shorthand for `status:error AND <expr>` | `error:timeout` |
| `agent:<val>` | Exact `agent` match | `agent:code-reviewer` |
| `status:<val>` | Exact `status` match | `status:timeout` |
| `model:<val>` | Exact `model` match | `model:claude-sonnet-4-6` |
| `provider:<val>` | Exact `provider` match | `provider:anthropic` |
| `tool_name:<val>` | Exact `tool_name` match | `tool_name:github_pr_diff` |
| `span_type:<val>` | Exact `span_type` match | `span_type:tool` |
| `name:<val>` | Exact span `name` match | `name:agent.run` |
| `duration:<cmp><dur>` | `end_time_ms - start_time_ms` (`ms`, `s`, `m`, `h`, `d`; bare = `ms`) | `duration:>30s` |
| `start:<cmp><ts>` | `start_time_ms` (`now`, `now-<dur>`, or epoch ms) | `start:>now-24h` |
| `tokens:<cmp><n>` | `input_tokens + output_tokens` | `tokens:>=8000` |
| `input_tokens:<cmp><n>` | `input_tokens` | `input_tokens:>4000` |
| `output_tokens:<cmp><n>` | `output_tokens` | `output_tokens:<50` |
| `cost:<cmp><usd>` | `cost_usd` (`f64`) | `cost:>0.05` |
| `attr.<path>:<val>` | Lowercased JSON leaf in `attributes_json` | `attr.customer.tier:enterprise` |
| `attr.<path>:<cmp><number>` | JSON number at `<path>` in `attributes_json` (flat or nested keys, case-insensitive; strings, booleans, and missing values never match; also `!=`). Promoted `f64`/`i64` attributes read sidecar numbers, other runs parse `attributes_json`; the rows are the same | `attr.retrieval.latency_ms:>500` |
| `score.<key>:<cmp><f64>` | Effective annotation score across applicable span, trace, and thread targets; matches if any source's score matches | `score.correctness:<0.5` |
| `label:<val>` | Any effective annotation label | `label:flagged` |
| `label.<key>:<val>` | Key-scoped effective annotation label (supports colon keys); matches if any source's label matches | `label.swarm:user_frustrated:yes` |
| `has:annotation` | Any span, trace, or thread with at least one annotation (also `has:annotations`, `has:score`) | `has:annotation` |

Comparison operators `<cmp>`: `>`, `>=`, `<`, `<=`, `=` (omitting `<cmp>` defaults to `=`). `attr.<path>:` also accepts `!=` and needs an explicit operator: `attr.x:500` stays an exact text match on the indexed value, and a quoted value (`attr.x:">500"`) is always text. The number must be finite: `attr.x:>NaN`, `attr.x:>inf`, and `attr.x:>1e400` are not comparisons but exact text matches on the indexed value (`>nan`, `>inf`, `>1e400`), which a JSON number can never equal, so they match only a string attribute spelled that way. A number in JSON syntax is parsed exactly like a stored value, so `attr.x:=1e-23` matches a stored `1e-23`.

**Effective annotations.** Annotations with the same target (`trace_id`, `span_id`, `thread_id`), `key`, and `source` (`key` and `source` ASCII case-insensitive) replace each other; the one committed last wins. Commit order is `(generation, index)`: the `CURRENT` generation that committed the batch, then the item's index in the batch. Writer clocks (`created_at_ms`) and compaction do not change the winner; only annotations written before commit positions existed fall back to `created_at_ms` (preserving manifest order on ties). Different sources never replace each other: `score.<key>`, `label:<val>`, `label.<key>`, and `score_filter` match if any source matches (search unions matches across applicable span, trace, and thread targets); `POST /v1/aggregate` uses the most recently committed effective annotation carrying the requested field (`score` or `label`) per key and target across sources (span roll-ups count each span once); `GET /v1/annotations` and `kura_annotations` return one row per source. Raw batches are stored as `.kannot` v1 (trace and span targets only) or v2 (with thread targets); compaction and GDPR rewrites write v3, which also stores each annotation's commit position. Upgrade readers/replicas before upgraded writers compact to v3. All three versions stay readable.
## Paging cursors, sampling, and the change feed

| Feature | Endpoints | Order and position | Notes |
| :--- | :--- | :--- | :--- |
| `cursor` / `next_cursor` | `POST /v1/search`, `/v1/traces/query`, `/v1/threads/query`, `/v1/export` (`X-Kura-Next-Cursor` header) | Search spans: `start_time_ms` DESC, `span_id`, `trace_id`. Search traces: newest matching span DESC, `trace_id`. Trace queries: `start_time_ms` DESC, `trace_id`. Thread queries: `last_start_ms` DESC, `thread_id`. Export: like search traces, `trace_ids` order, or sample order. | Opaque (`kc1...`). Holds the last sort key, page 1's clock (for `now-...` filters and `open` rules), and a BLAKE3 hash of the request minus `cursor` and `limit`; a cursor sent with another query or to another endpoint gets `400`. Survives compaction. Missing `next_cursor` = last page. |
| `sample: { n, seed }` | `POST /v1/search`, `POST /v1/export` | `BLAKE3(seed, trace_id)` ascending | Keeps the `n` lowest-hash matching traces (`1..=100000`). Same traces after compaction and restart. Search returns one hit (newest matching span) per trace. |
| `GET /v1/changes` | HTTP and MCP `kura_changes` | `(feed_ms, trace_id, span_id)` ascending; position strings look like `p1.<feed_ms>.<trace>.<span>` | The writer stamps every span of an ingest request with `feed_ms = max(now, previous stamp + 1)`, reading the floor from `CURRENT` after failover; `arrival_time_ms` is left as sent. Stamps live in the `cols` sidecar (`KRCL` v3) and survive compaction and rewrites; older runs use `arrival_time_ms` capped at their file's creation time. Rows are served up to `horizon_ms` (`CURRENT.feed_safe_ms`), below which nothing can still commit. `settled_for_ms` holds back traces whose newest span was stamped within that window, without skipping them. Superseded copies and deleted rows never appear (a replica catches up on its next poll). |

## Step pattern reference

`step_pattern` is an optional field of `POST /v1/traces/query` (and of the `kura_query_traces` MCP tool). Requests without it behave exactly as before; hits only carry `step_match` when the request set `step_pattern`.

**Steps and their order.** The steps of a trace are its spans sorted by `start_time_ms`, then by tree depth (a parent sorts before its children), then by `span_hash` (the 64-bit blake3 prefix of the span id stored in the `cols` sidecar). The order is identical before and after compaction. `among` keeps only the spans matching one predicate as steps.

| Field | Type | Meaning |
| :--- | :--- | :--- |
| `sequence` | array, 1–32 elements | Elements matched in order. Consecutive elements are adjacent unless a `gap` sits between them. |
| `among` | `SpanPredicate` | Only spans matching it count as steps. |
| `anchor_start` | bool (default `false`) | The first element starts at the first step. |
| `anchor_end` | bool (default `false`) | The last element ends at the last step ("then no further steps"). |
| `absent` | array, up to 16 rules | Negation: `{ "step": SpanPredicate, "after"?: i, "before"?: j }`. |

Each `sequence` element sets exactly one of `step` or `gap`:

| Element field | Meaning |
| :--- | :--- |
| `step` | `SpanPredicate` (`agent`, `status`, `span_type`, `tool_name`, `model`, `name`, `min_duration_ms`, `max_duration_ms`, `min_input_tokens`, `min_cost_usd`; strings compare case-insensitively; `{}` matches any step). |
| `min`, `max`, `or_more` | Consecutive repeats of `step`. `min` defaults to `1` (`0` makes the element optional), `max` defaults to `min` (or `1` when `min` is `0`), and `"or_more": true` removes the upper bound. |
| `same_tool_as_prev` | The element's first step calls the same tool as the **last step matched by the preceding step element**. That element must be mandatory (`min >= 1`) and at most one `gap` may sit between the two. |
| `same_input_as_prev` | Same rule, comparing `tool_io_hash` (the hash of the tool input/output payload). Set both for "same tool, same input". |
| `repeat_same_tool`, `repeat_same_input` | Every repeat after the first has the same tool / `tool_io_hash` as the repeat before it. |
| `gap` | `{ "min_steps"?: n, "max_steps"?: m }` skips between `n` (default `0`) and `m` (default unbounded) steps. `{}` skips any number. |

A step without a tool never satisfies a `*_tool` comparison, and a step without a tool payload never satisfies a `*_input` comparison.

**`absent` rules.** No step matching `step` may be consumed by an element positioned strictly between `sequence[after]` and `sequence[before]`. Omit `after` to cover everything from the start of the trace (including the steps before an unanchored match), and omit `before` to cover everything to the end of the trace. The elements `after` and `before` themselves are not restricted. With neither bound, no step of the trace may match.

**Result.** Matching traces are returned like any other `/v1/traces/query` hit (newest first, `limit` `1..=500`, `total_matched_traces` counts all matches) with `"step_pattern(<n>)"` in `matched_reasons` and a `step_match.steps` array of `{ element, step_index, step, span_hash, start_time_ms }`: one entry per step consumed by a `step` element. `element` indexes `sequence`; `step_index` is the 0-based position in the trace's step order (all spans, before `among`) and `step` the 1-based [step number](#step-numbers) (`step_index + 1`); `span_hash` is 16 hex digits. One witness is reported per trace; it is deterministic, and when the end is unanchored and no `absent` rule covers the tail it is a match that ends at the earliest possible step.

**Limits and cost.** A pattern has at most 32 elements and 16 `absent` rules, and must expand to at most 512 matcher states (each element costs `1 + max` states, or `1 + max(min, 1)` when unbounded; a gap costs `1 + max_steps`). Violations return `400`. Matching is a single pass of a non-backtracking automaton: a trace costs at most `steps x states` operations for any pattern, so no pattern can blow up on a long trace. Back-references are deliberately local (the previous step element, or the previous repeat) so they keep that bound; to relate steps that are further apart, use `among` to drop the steps in between. Like the other tree queries, `step_pattern` needs runs with tree columns (run `POST /v1/compact` on legacy v1 runs) and is subject to the 500,000-span scan limit per query.

## Step numbers

Every span in a trace has a **step number**: its 1-based position when the trace's spans are sorted by `start_time_ms`, then tree depth (a parent before its children inside one millisecond), then `span_hash` (a 64-bit hash of the span id), then the span id. The order only uses span content, so a span keeps its step number after compaction, after dedup rewrites, and on every read-only replica.

The same numbers appear everywhere:

| Where | Field |
| :--- | :--- |
| `kura_get_trace` (MCP) | `step` on every span; `[S1]`, `[S2]`, ... in `format: "compact"` |
| `kura_get_thread` (MCP) | `step` = the span's step inside its own trace |
| `POST /v1/traces/diff`, `kura_diff_traces` | `step` on every entry of `steps_a` / `steps_b` (`step_index` = `step - 1`; `first_divergence_step` and `alignment.first_divergence.index_a` / `index_b` are 0-based, so add 1) |
| `POST /v1/traces/query` `step_pattern`, `kura_query_traces` | `step_match.steps[].step` |
| `kura_annotate`, `kura_get_span_field` (MCP) | accept `trace_id` + `step` instead of `span_id` |
| Saved-rule verdicts (`/v1/rules/dry-run`, backfill, the watcher) | `step` on each verdict and `(step N, span ...)` in the annotation comment |

A new span that arrives later with an earlier `start_time_ms` shifts the numbers of the spans after it, so record step numbers once a trace has finished.

## Aligned trace diff reference

`POST /v1/traces/diff` (and the `kura_diff_traces` MCP tool) accepts `"align": true`. Without it the response is unchanged. With it the response gains `alignment`; every other field keeps its positional meaning.

Trace A is the baseline and trace B the candidate. Steps are aligned when their **signature** (`span_type`, `tool_name`, `name`) is equal; `status`, the tool input/output hash, and the prompt hash are compared afterwards on each aligned pair.

| `alignment` field | Meaning |
| :--- | :--- |
| `algorithm`, `exact`, `band` | `lcs` = exact longest common subsequence (`exact: true`). `banded_lcs` = bounded search near the length-scaled diagonal with half-width `band` (a valid alignment that may miss a longer one). `prefix_suffix_only` = only the common start and end were aligned and the middle is reported as replaced. |
| `steps_a`, `steps_b` | Step counts (same order as `steps_a` / `steps_b` in the response). |
| `aligned_prefix_len` | Number of leading aligned steps that are identical in signature, status, tool input, and prompt. |
| `aligned_steps`, `changed_steps`, `deleted_steps`, `inserted_steps` | Aligned pairs; aligned pairs with a secondary difference; steps only in A; steps only in B. |
| `first_divergence` | `null` when the runs are identical, otherwise `{ index_a, index_b, kind, detail }`. An index equals the step count when that trace ended first. |
| `edit_script` | Run-length operations from A to B: `{ op, a_start?, b_start?, len, changes? }` with `op` = `equal`, `changed` (`changes` lists `status`, `tool_input`, `prompt`), `delete` (only in A), or `insert` (only in B). At most 500 operations; `edit_script_truncated` says when it was cut (the counts stay complete). |

`first_divergence.kind` is one of:

| Kind | Meaning |
| :--- | :--- |
| `missing_step` | A has a step that B lacks. |
| `extra_step` | B has a step that A lacks. |
| `different_tool` | Both runs called a tool at this point, but not the same one. |
| `different_step` | Both runs did something at this point that does not align (for example a tool call versus an LLM call). |
| `status_changed` | Same step, different `status`. |
| `input_changed` | Same step and status, different tool input/output hash. |
| `prompt_changed` | Same step, status, and tool input; different prompt hash. |

**Cost bound.** The common signature prefix and suffix are removed first, so two long runs that differ in one place are always aligned exactly. The remaining middle is aligned exactly when its table fits in 4,000,000 cells (about 2,000 x 2,000 differing steps, 16 MB). Larger middles use `banded_lcs` within the same budget, and if no usable band fits, `prefix_suffix_only`. `exact: false` tells you the alignment is valid but may not be the longest one.
## Trace variants reference

`POST /v1/traces/variants` (and the `kura_trace_variants` MCP tool) groups traces by their sequence of steps. Unknown request fields are a `400`.

| Request field | Default | Meaning |
| :--- | :--- | :--- |
| `q` | none | [Search expression](#search-query-grammar). A trace is selected when one of its spans matches and starts inside the window. |
| `window_start_ms`, `window_end_ms` | none | Inclusive bounds on that span's `start_time_ms`. Without `q` and a window, every trace is selected. |
| `sequence_by` (alias `by`) | `tool_name` | Span field that names a step: `tool_name` (only tool calls are steps), `span_type`, or `name`. Spans with an empty value are skipped. |
| `rename_rules` | `[]` | Up to 64 `{ "match"?: "exact" \| "prefix" \| "glob", "pattern": "...", "replace": "..." }` rules (`match` defaults to `exact`; `pattern` 1 to 256 bytes, case-sensitive, matched against the whole value; `glob` supports `*` and `?`). The first matching rule wins and the value becomes `replace`; `""` drops the step. Rules apply before `collapse_repeats`. |
| `collapse_repeats` | `false` | Two or more identical consecutive steps `A, A, A` become one step `A+`; a single `A` stays `A`. Literal `+` and `\` are escaped as `\+` and `\\` so a literal `A+` never merges with collapsed repeats of `A`. |
| `max_steps` | `30` | Steps kept per row (`1..=200`; `400` outside range). |
| `limit` | `20` | Rows returned (`1..=1000`; `400` outside range). |
| `examples` | `3` | Example trace ids per row (`0..=20`; `400` above 20), newest trace first. |
| `reference_sequence` | none | Up to 1,000 step names, compared as written with each trace's final sequence (after renaming and collapsing). |
| `reference_trace_id` | none | Use this trace's sequence, built with the same options, as the reference. It need not be selected; `400` when it does not exist. Pass at most one of the two reference fields. |
| `deviation_limit` | `50` | Deviating traces returned (`0..=1000`; `400` above 1000). |

**Step order.** A trace's live spans are sorted by `start_time_ms`, then tree depth (a parent before its children; a span whose parent is missing has depth 1), then `span_hash` (a 64-bit hash of `span_id`). `steps_a` / `steps_b` of `POST /v1/traces/diff` and the `step_index` of step patterns use the same order. Repeated copies of a span count once, as the [winning copy](#ingest).

| Response field | Meaning |
| :--- | :--- |
| `total_traces` | Selected traces. `trace_count` over all rows (including `other_traces`) adds up to it. |
| `distinct_variants`, `other_variants`, `other_traces` | Distinct rows, and the rows and traces left out by `limit`. |
| `variants[]` | Ordered by `trace_count` (descending), then `sequence`, then `truncated`. Each row: `sequence`, `truncated` (the traces had more than `max_steps` steps), `trace_count`, `share` (of `total_traces`), `error_count` and `error_rate` (traces with any `error` or `timeout` span), `p50_duration_ms` (rounded-rank 50th percentile of first span start to last span end, matching `POST /v1/aggregate`), `avg_cost_usd` (mean of each trace's summed `cost_usd`), `example_trace_ids`. |
| `reference` | Present with a reference: `sequence`, `trace_id?`, `matching_traces`, `deviating_traces`, `deviations_truncated`, and `deviations[]` ordered by `divergence_index`, then `trace_id`. A deviation is `{ trace_id, divergence_index, kind, expected?, actual?, steps, error, duration_ms, cost_usd }` with `kind` = `different_step`, `missing_step` (the trace ended first), or `extra_step` (the reference ended first). Deviations compare whole sequences, not only the first `max_steps` steps. |
| `spans_scanned` | Live spans read for the selected traces. |

**Cost.** Everything comes from the `routes` and `cols` sidecars; prompt, completion, and tool payloads are never read (only verifying a `q` phrase match can read Parquet text columns). A query may read at most 1,000,000 spans and select at most 250,000 traces (`400` beyond that), and runs under `--max-concurrent-queries` and `--query-timeout-secs` like every other query. Legacy runs without tree columns need `POST /v1/compact` first.

## Saved rule reference

A rule is stored configuration that reuses the existing query bodies. Fields of `POST /v1/rules` and `PUT /v1/rules/{name}`:

| Field | Required | Description |
| :--- | :---: | :--- |
| `name` | yes (create) | 1–64 chars of `a-z`, `0-9`, `-`, `_`, `.`, starting with a letter or digit (`dry-run` is reserved). Verdicts use the key `rule:<name>`. |
| `traces` | one of | A `POST /v1/traces/query` body without `window_start_ms`, `window_end_ms` and `cursor` (`limit` is ignored). |
| `threads` | one of | A `POST /v1/threads/query` body with the same restrictions. Verdicts then target the thread. |
| `match_means` | yes | `violation`: a matching trace breaks the rule. `pass`: a matching trace follows it, and an in-scope trace that does not match breaks it. |
| `q` | no | [Search expression](#search-query-grammar). The rule applies only to traces (threads) with at least one span matching it. Only `q` decides scope; everything in the pattern, including `agent`, decides the verdict. |
| `settled_for_ms` | no | Idle time before this rule judges a trace; defaults to `--rules-settled-ms` (30 s). Max 7 days. |
| `enabled` | no | Default `true`. A disabled rule is stored but never judged automatically. |
| `description` | no | Free text (max 1024 bytes). |

Stored rules also carry `version` (1 on create, +1 whenever `PUT` changes the definition), `created_at_ms`, `updated_at_ms`, and `created_feed_ms` (the change-feed position when the rule was first saved; a watcher with no saved position starts there). Rule lookups, pattern checks, dry-runs and backfills run under `--max-concurrent-queries` and `--query-timeout-secs`.

**Verdict annotation.** One per rule and target: `key: "rule:<name>"`, `source: "kura-rule"`, `label: "pass"` or `"violation"`, `score: 0` or `1` (so `score_keys: ["rule:<name>"]` in `POST /v1/aggregate` gives the violation rate), and a `comment` such as `v3 violation: ordering: tool_name=send_email without an earlier tool_name=get_approval within 300000 ms (step 4, span 01J...)`, where `step` is the span's 1-based [step number](#step-numbers), the same one `kura_get_trace` shows. The violating span is named in the comment, not in `span_id`, so every verdict for a trace has the same identity and a newer one always replaces the older one ([which annotation wins](querying.md#which-annotation-wins)). A trace outside `q` gets no verdict.

**Settled.** A trace is settled for a rule once its newest span was ingested (server time, as in `GET /v1/changes?settled_for_ms=`) at least `settled_for_ms` ago. New spans for a judged trace make the watcher judge it again once it settles; the verdict is rewritten only if its label or comment changed.

**`ordering.within_ms`.** In `POST /v1/traces/query` and in rules, an earlier `first` span only counts if it started at most `within_ms` before the `second` span started (`second.start_time_ms - first.start_time_ms <= within_ms`). With `must_precede: true` the trace matches when some `second` has such a `first`; with `must_precede: false` it matches when some `second` has none.

## SQL reference

`POST /v1/sql` and MCP `kura_sql` exist only in builds compiled with `cargo build --release --features sql` (Apache DataFusion 49.0.2). A default build answers `POST /v1/sql` with `501 Not Implemented` and `{"error": "SQL endpoint is not enabled in this build; rebuild with --features sql"}`, and does not list `kura_sql`. Walkthrough and dialect table: [Run SQL inside Kura](querying.md#run-sql-inside-kura-with-post-v1sql).

**Request.** `{ "sql": "<one SELECT>", "limit": 100, "cursor": "<next_cursor>" }`. Unknown fields are rejected. `limit` is `1..=1000` (default `100`); `sql` is at most 64 KiB.

**Response.** `{ columns: [{ name, data_type }], rows: [[...], ...], row_count, has_more, next_cursor?, truncated, row_offset, manifest_generation, elapsed_ms }`. `data_type` is the Arrow type (`Utf8`, `LargeUtf8`, `Int64`, `Float64`, `Boolean`, ...). `truncated` is `true` when the 8 MiB row cap, not `limit`, ended the page. `manifest_generation` is the snapshot every table of this page read.

**Tables.** `kura_spans` (the 22 [span columns](#parquet-span-schema), one row per `(trace_id, span_id)`, plus one typed `attr.<path>` column per promoted attribute), `kura_traces` and `kura_threads` (the DuckDB view rollups), `kura_annotations` (effective annotations: `id`, `trace_id`, `span_id`, `thread_id`, `key`, `score`, `label`, `comment`, `source`, `created_at_ms`).

**Functions.** DataFusion's built-in scalar, aggregate and window functions, plus `kura_attr_f64`, `kura_attr_i64`, `kura_attr_bool`, `kura_attr_str` `(attributes_json, 'path')`, which read one attribute with the `attr.<path>` key rules. Table functions: `generate_series`, `range`, `unnest`.

**Errors.** `400` for anything but one read-only query, parse and planning errors, a query over `--sql-memory-limit-mb`, a single row over the 8 MiB cap, a cursor sent with different SQL, a cursor past 100,000 rows, a query over the size limits (4,096 tokens, 256 chained operators, 128 `UNION` branches), or a value-building function (`repeat`, `lpad`, `rpad`, `array_repeat`, `array_resize`, list `range` / `generate_series`) over its cap (1 MiB or 10,000 elements per value, `--sql-memory-limit-mb / 16` per batch, 16 calls per query). `503` when a GDPR delete committed during the query and erased something it read (retry). `429` / `504` from `--max-concurrent-queries` / `--query-timeout-secs`. `503` when a storage read fails (including a run erased by a GDPR delete while the query ran; retry).

## Parquet span schema

Every `.krun` file stores these 22 columns (also exposed by `kura_spans` in DuckDB and `GET /v1/traces/{id}?detail=true`). Runs written with `--promote-attr` add one nullable column per promoted attribute after column 22, named `attr.<path>` and typed `Float64` (`f64`), `Int64` (`i64`), `Boolean` (`bool`), or `Utf8` (`string`):

| # | Column | Arrow / Parquet type | Nullable | Notes |
| :--- | :--- | :--- | :---: | :--- |
| 1 | `trace_id` | `Utf8` | No | 26-character ULID string. |
| 2 | `span_id` | `Utf8` | No | 26-character ULID string. |
| 3 | `parent_span_id` | `Utf8` | Yes | `null` for root spans. |
| 4 | `thread_id` | `Utf8` | No | Conversation identifier (max 256 bytes). An OTLP span without a conversation key gets `thread-<trace_ulid>` (its trace id as a ULID). |
| 5 | `turn_index` | `Int32` | No | Zero-based conversation turn number. |
| 6 | `agent` | `Utf8` | No | Agent name (max 128 bytes). An OTLP span without an agent key gets the resource `service.name`, or `unknown-agent` when there is none. |
| 7 | `name` | `Utf8` | No | Span operation name (max 256 bytes). |
| 8 | `span_type` | `Utf8` | No | Lowercased type (`agent`, `llm`, `tool`, etc.; max 64 bytes). |
| 9 | `status` | `Utf8` | No | Status string (`ok`, `error`, `timeout`, etc.; max 64 bytes). |
| 10 | `model` | `Utf8` | Yes | Model identifier. |
| 11 | `provider` | `Utf8` | Yes | Model provider or service name. |
| 12 | `tool_name` | `Utf8` | Yes | Tool name for tool spans. |
| 13 | `start_time_ms` | `Int64` | No | Span start timestamp in epoch milliseconds. |
| 14 | `end_time_ms` | `Int64` | No | Span end timestamp in epoch milliseconds. |
| 15 | `arrival_time_ms` | `Int64` | No | Server arrival timestamp in epoch milliseconds (used by retention, and to pick the winner when a span is sent more than once). |
| 16 | `input_tokens` | `Int32` | No | Input / prompt token count. |
| 17 | `output_tokens` | `Int32` | No | Output / completion token count. |
| 18 | `cost_usd` | `Float64` | No | Estimated span cost in USD. |
| 19 | `prompt` | `LargeUtf8` | Yes | Input prompt text (indexed by FTS). |
| 20 | `completion` | `LargeUtf8` | Yes | Model completion text (indexed by FTS). |
| 21 | `tool_io_text` | `LargeUtf8` | Yes | Tool arguments, outputs, and exception text (indexed by FTS). |
| 22 | `attributes_json` | `LargeUtf8` | No | JSON object of remaining span attributes and non-GenAI `_events`. |

## MCP tools summary

All 18 tools are served on both `POST /mcp` and `kura --mcp-stdio`, plus `kura_sql` in builds with `--features sql` (19). Over HTTP, every tool needs a `read` token when tokens are enforced, `kura_annotate` needs `annotate`, and `kura_save_rule`, `kura_delete_rule` and `kura_backfill_rule` need `rules` (`admin` covers both); stdio needs no token.

Every tool takes `max_bytes` (`1024..=4194304`): the tool's text answer (`content[0].text` in the `tools/call` result, error messages included) is never longer; the JSON-RPC envelope is not counted. Tools that return trace content or lists default to `32768`, as do `kura_list_rules` and `kura_dry_run_rule`; `kura_stats`, `kura_annotate`, `kura_save_rule`, `kura_delete_rule`, `kura_backfill_rule` and `kura_duckdb_view_sql` default to `4194304`. See [Answer budgets](#mcp-answer-budgets-and-markers).

- `kura_stats` (`{ max_bytes? }`)
- `kura_search` (`{ q, limit?, count?, group_by?, return?, cursor?, sample?, max_bytes?, format? }`)
- `kura_aggregate` (`{ q?, window_start_ms?, window_end_ms?, grain?, bucket?, group_by?, score_keys?, attr_metrics?, sort_by?, limit?, cursor?, max_bytes?, format? }`; `cursor` pages through the same top-`limit` groups)
- `kura_query_traces` (`TracePatternQuery` including [`step_pattern`](#step-pattern-reference), `limit` default `25`, `cursor?`, `max_bytes?`, `format?`)
- `kura_query_threads` (`ThreadPatternQuery`, `limit` default `25`, `cursor?`, `max_bytes?`, `format?`)
- `kura_changes` (`{ after?, q?, limit?, settled_for_ms?, max_bytes?, max_field_bytes?, format? }`)
- `kura_get_trace` (`{ trace_id, cursor?, from_step?, max_bytes?, max_field_bytes?, format? }`)
- `kura_get_thread` (`{ thread_id, cursor?, max_bytes?, max_field_bytes?, format? }`)
- `kura_get_span_field` (`{ trace_id, span_id? | step?, field, offset?, length?, max_bytes? }`; `length` is at least `1` and rounds up at a UTF-8 character boundary, as on the HTTP `/field` route)
- `kura_diff_traces` (`{ trace_a, trace_b, align?, cursor?, from_step?, max_bytes? }`; `align: true` adds [`alignment`](#aligned-trace-diff-reference))
- `kura_trace_variants` (same body as [`POST /v1/traces/variants`](#trace-variants-reference) plus `max_bytes?`; `by` is an alias for `sequence_by`)
- `kura_annotate` (`{ trace_id?, span_id? | step?, thread_id?, key, score?, label?, comment?, source?, idempotency_key?, max_bytes? }`)
- `kura_duckdb_view_sql` (`{ source?, base_url?, view?, max_bytes? }`)
- `kura_sql` (`{ sql, limit?, cursor?, max_bytes?, format? }`; `--features sql` builds only; see [`POST /v1/sql`](#sql-reference))
- `kura_list_rules` (`{ name?, max_bytes? }`)
- `kura_dry_run_rule` (`{ name? | rule?, window_start_ms?, window_end_ms?, limit?, include_passes?, max_bytes? }`)
- `kura_save_rule` (`{ rule, backfill?, max_bytes? }`; `rules`)
- `kura_delete_rule` (`{ name, max_bytes? }`; `rules`)
- `kura_backfill_rule` (`{ name, window_start_ms?, window_end_ms?, cursor?, max_targets?, max_bytes? }`; `rules`)

### MCP answer budgets and markers

| Argument | Tools | Meaning |
| :--- | :--- | :--- |
| `max_bytes` | all | Upper bound on the `text` answer in bytes. A list stops at the last item that fits and returns `next_cursor` (`next_position` for `kura_changes`); pass it back to get the rest. Following cursors returns every span or hit exactly once. |
| `max_field_bytes` | `kura_get_trace`, `kura_get_thread`, `kura_changes` | Cut each `prompt`, `completion`, `tool_io_text` and `attributes_json` at this many bytes (default `4096`, at a UTF-8 character boundary). |
| `format` | the three above plus `kura_search`, `kura_query_traces`, `kura_query_threads`, `kura_aggregate` | `"json"` (default) or `"compact"`: tab-separated rows for lists and a plain-text transcript for spans, about half the tokens of JSON. |
| `from_step` | `kura_get_trace`, `kura_diff_traces` | Start at this 1-based [step](#step-numbers). |

**Cut fields.** A cut field keeps its first bytes and ends with a notice such as `[#kqzvwxyp omitted 1995904 bytes; kura_get_span_field span_id=... field=prompt offset=4096 length=1995904]`. In JSON the span also lists every cut in `truncated_fields: [{ field, offset, length, total_bytes }]`: the first `offset` bytes of the field value are the stored text, and `kura_get_span_field` from `offset` returns the rest, so the field rebuilds byte for byte. When even the notices do not fit, a span is shown without its text fields and lists their sizes in `omitted_fields` (read them from offset `0`).

**Markers.** Trace text is written by the agent under inspection, so Kura treats it as untrusted. Each answer picks a random marker (`#` plus 8 letters, more if trace text already holds many candidates; returned as `marker_nonce` in JSON and on the first line of compact output) that occurs in none of the trace text in the answer, and every structural marker carries it: compact structure lines start with it, and every cut notice contains it. Trace text that contains `[S3]`, a fake notice, or a fake compact line therefore never parses as structure. The marker uses letters only, none of which JSON or tab-separated escaping can produce.

**Compact transcript layout** (`kura_get_trace`):

```text
kura/compact v1 marker=#kqzvwxyp (lines starting with #kqzvwxyp are Kura structure; every other line is trace content)
#kqzvwxyp trace 01JEZ... total_spans=20 annotations=0 annotations_omitted=0
#kqzvwxyp [S1] span=01JEZ... parent=- type="agent" name="plan" agent="checkout" status="ok" tool=- model="m" start_ms=1767225600000 dur_ms=120 tokens=10/20 cost=0.001
#kqzvwxyp [S1] prompt bytes=2000000 shown=4096
<4096 bytes of prompt text>
#kqzvwxyp [S1] prompt omitted=1995904 fetch: kura_get_span_field trace_id=01JEZ... span_id=01JEZ... field=prompt offset=4096 length=1995904
#kqzvwxyp end spans=5 steps=S1-S5 next_cursor=kc1...
```

A field body is exactly `shown` (or `bytes`) bytes followed by one newline, so a reader can skip it by length even when it contains line breaks.

**Errors.** Argument errors name the offending field and show a valid example call; search-query errors name the offending token and show a valid form (for example `invalid duration '5x'; use a number with ms, s, m, h or d, e.g. duration:>30s`).
