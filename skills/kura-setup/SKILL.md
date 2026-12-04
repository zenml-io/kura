---
name: kura-setup
description: Set up Kura for AI agent tracing. Use when building or starting a kura server (local --data-dir or S3), instrumenting an agent with OpenTelemetry OTLP/protobuf or canonical JSON ingest, verifying traces land cleanly, or connecting coding agents via MCP (--mcp-stdio --read-only or HTTP /mcp).
---

# Kura setup

Get a working Kura trace pipeline running end to end and verify real spans commit before finishing. Consult [`references/otlp-mapping.md`](references/otlp-mapping.md) for attribute names, JSON batch payloads, and MCP config snippets.

## 1. Pick storage mode and start `kura`

Locate the `kura` binary on `PATH` (or build it from `kura-engine/` with `cargo build --release`, requires Rust 1.85+).

- **Local development (default, zero Docker/S3):**
  ```bash
  kura --data-dir ./traces
  ```
  Kura listens on `127.0.0.1:18095` by default and acquires an exclusive `.kura.lock` inside `--data-dir`.
- **S3-backed deployment (AWS S3, Cloudflare R2, VersityGW, or any S3 store supporting conditional `PUT` / `If-Match`):**
  Omit `--data-dir` and set `KURA_S3_ENDPOINT`, `KURA_S3_BUCKET`, `KURA_S3_REGION`, `KURA_S3_PREFIX`, `KURA_S3_ACCESS_KEY`, `KURA_S3_SECRET_KEY`, plus `--disk-cache-dir` for zero-S3-call warm restarts.

Verify readiness before moving on:

```bash
curl -sf http://127.0.0.1:18095/v1/readyz
```

**Done when:** `/v1/readyz` returns `{"status":"ready",...}`.

## 2. Instrument the agent

Inspect the target repository first to see whether it already uses OpenTelemetry, an LLM framework (OpenLLMetry, OpenInference, PydanticAI, CrewAI), or plain HTTP.

- **Existing OTel auto-instrumentation:** set standard OTLP HTTP env vars:
  ```bash
  export OTEL_EXPORTER_OTLP_TRACES_ENDPOINT="http://127.0.0.1:18095/v1/traces"
  export OTEL_EXPORTER_OTLP_PROTOCOL="http/protobuf"
  export OTEL_EXPORTER_OTLP_COMPRESSION="gzip"
  ```
- **Manual Python OpenTelemetry SDK:** use `OTLPSpanExporter(endpoint="http://127.0.0.1:18095/v1/traces", compression=Compression.Gzip)` with a `BatchSpanProcessor`.
- **No OTel SDK:** send canonical JSON batches to `POST /v1/ingest` with a `batch_id` for idempotent retries.

Enforce these three Kura invariants on every instrumented span (see [`references/otlp-mapping.md`](references/otlp-mapping.md) for full aliases and priorities):

1. Set `gen_ai.conversation.id` (or `session.id`) on **every** span in a conversation, including child LLM and tool spans — omitting it on children splits a multi-turn thread into isolated single-trace threads.
2. Increment `turn_index` (`0`, `1`, `2`, ...) per user turn so Kura orders multi-turn transcripts accurately.
3. Put prompts, completions, and tool I/O in recognized GenAI attributes or span events (`gen_ai.user.message`, `gen_ai.choice`, `gen_ai.tool.call.arguments`, `gen_ai.tool.call.result`) so Kura indexes them in FTS without duplicating wide text inside `attributes_json`. Set `gen_ai.agent.name` (or resource `service.name`), `gen_ai.request.model`, token counts, and `gen_ai.usage.cost_usd` when available.

**Done when:** the agent code compiles/imports cleanly and points at Kura's `/v1/traces` or `/v1/ingest` endpoint.

## 3. Prove traces landed

Run one real agent turn (or a minimal smoke call) and flush the exporter (`provider.force_flush()`). Then check three things against Kura:

```bash
curl -sf http://127.0.0.1:18095/v1/stats
curl -sf "http://127.0.0.1:18095/v1/threads?limit=5"
curl -sf http://127.0.0.1:18095/v1/search \
  -H 'content-type: application/json' \
  -d '{"q": "", "limit": 5}'
```

Confirm:
- `total_rows` increased and `generation` incremented.
- The expected `agent` and `thread_id` appear in `/v1/threads` (not `"unknown-agent"` or `"thread-<ulid>"` unless intentional).
- Prompts, completions, or tool outputs appear in `GET /v1/traces/<trace_id>?detail=true` and match a `POST /v1/search` keyword check.

**Done when:** all three checks pass on a real emitted trace.

## 4. Connect MCP for coding agents (when requested)

Read [`references/otlp-mapping.md`](references/otlp-mapping.md) for Claude Code, Cursor, and Codex config blocks.

- **Local `--data-dir` with a running HTTP writer:** always pass `--mcp-stdio --read-only --data-dir <abs-path>`. Omitting `--read-only` fails immediately on `.kura.lock`.
- **Writable MCP (for `kura_annotate`):** point the client at HTTP `POST /mcp` on the running writer (with `Authorization: Bearer <annotate or admin token>` whenever Kura listens off loopback or has tokens configured) instead of spawning a second writer process. Read-only HTTP MCP needs a `read` token.
- Verify stdio MCP replies cleanly with `initialize` and `kura_stats` before finishing.

## 5. Production checklist (only when deploying beyond localhost)

Apply these settings before binding `--listen` off loopback (e.g. `0.0.0.0:18095`):

- Configure tokens: `--ingest-token` for OTel exporters (`OTEL_EXPORTER_OTLP_HEADERS=Authorization=Bearer%20<token>`), `--read-token` for dashboards, DuckDB, and MCP, `--annotate-token` for evaluation jobs that write scores, `--rules-token` for jobs that manage saved rules, `--admin-token` for operators (or named tokens in `--tokens-file`). Off loopback with no tokens configured, every route except `/`, `/v1/healthz`, and `/v1/readyz` returns `401 Unauthorized`.
- Keep **one writer** per `--s3-prefix` and scale read concurrency with stateless `--read-only` replicas (`--replica-poll-ms 2000`, keeping `--retired-deletion-grace-secs` well above poll interval).
- Enable `--disk-cache-dir` for zero-S3-call warm restarts, `--retention-days` (+ `--retention-keep-errors` / `--retention-keep-annotated`) for lifecycle hygiene, and monitor `/v1/readyz` (`503` if fenced out) plus `/metrics`.
