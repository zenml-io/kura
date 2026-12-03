# Kura documentation

Kura is a single-binary storage and query engine for AI agent traces. It writes traces as standard compressed Parquet files with built-in sidecar indexes to S3 or a local folder, without a separate database.

## Start here

- [Quickstart tutorial](quickstart.md) — Build `kura`, start a local server, send OpenTelemetry agent traces, search them, detect a hidden tool error, score threads, and run a grouped rollup.

## Guides

- [Send traces to Kura](instrumentation.md) — Instrument Python and OpenTelemetry agents, map GenAI and OpenInference attributes, track multi-turn threads, and use the JSON batch API.
- [Query, analyze, and export traces](querying.md) — Search text and metadata, compute sidecar rollups, find agent failure patterns and trajectory diffs, tail live spans over SSE, attach evaluator annotations, check every new trace with saved rules, export eval datasets, and query live runs from DuckDB.
- [Connect coding agents over MCP](mcp.md) — Wire Claude Code, Cursor, Codex, or a custom MCP client into Kura using `--mcp-stdio` or HTTP `POST /mcp`.
- [Operate Kura in production](operations.md) — Deploy against S3, scale reads with `--read-only` replicas, configure NVMe caching, lock down access with `ingest` / `read` / `admin` tokens and the access log, tune query guardrails, run content-aware retention and GDPR deletes, and monitor `/metrics`.
- [Import Kura traces into Kitaru](kitaru-importer.md) — Turn a Kura JSONL export or a filtered live query into Kitaru sessions with `examples/kura_kitaru_importer.py`: session grouping, stable ids, field mapping, repeated spans, annotations, and the register commands.
- [Send Kitaru results back to Kura](kitaru-writeback.md) — Write Kitaru evaluation scores into Kura as annotations (`examples/kura_kitaru_writeback.py`) and export Kitaru's tool-order and tool-presence checks as Kura saved rules (`examples/kura_kitaru_rules.py`): target mapping, safe re-runs, refused checks, permissions, re-evaluation, and erased data.

## Reference

- [CLI, HTTP API, search grammar, and schema reference](reference.md) — Exact flags, environment variables, endpoints, authentication rules, query syntax, 22-column Parquet schema, and MCP tool definitions.

## Agent skills

Kura ships two self-contained user-facing skills under [`skills/`](../skills/) (kept separate from Kura's internal contributor skills in `.agents/skills/`):

- [`skills/kura-setup`](../skills/kura-setup/SKILL.md) — Build or run Kura, instrument an agent with OTLP/protobuf or JSON ingest, verify traces land, and wire MCP (`--mcp-stdio --read-only` or HTTP `/mcp`).
- [`skills/kura-debug`](../skills/kura-debug/SKILL.md) — Investigate agent failures, latency/cost spikes, tool loops, stuck agents, and trace diffs using Kura's MCP tools or HTTP API (with DuckDB SQL fallback).

Install them into another repo with `npx skills add zenml-io/kura` or copy the `skills/` folders directly.

## Architecture and internals

- [Architecture overview](ARCHITECTURE.md) — File layout, `CURRENT` manifest protocol, sidecar design, and benchmark comparisons.
- [Formal verification](FORMAL_VERIFICATION.md) — TLA+ specification and deterministic simulation testing for single-writer fencing, retirement grace windows, and orphan garbage collection.
- [Sustained ingest with read-only replicas](INGEST_SCALING.md) — Achieved spans/s, read latency and replica lag at 2k–20k spans/s with 0–4 replicas.
- [Kura vs ClickHouse on a real object store](REAL_OBJECT_STORE.md) — Cold/warm latency, GET counts and request cost on Cloudflare R2 with no simulated latency.
- [`CURRENT` manifest scaling](MANIFEST_SCALING.md) — Measured commit and query latency as live runs accumulate, plus retention/sharding guidance.
- [Manifest v3 design proposal](MANIFEST_V3.md) — Proposed segmented `CURRENT` so commit cost stops growing with retained runs (design only, not implemented).
