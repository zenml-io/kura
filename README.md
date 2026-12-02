# Kura — Phase 1 AI Agent Trace Storage Benchmark & Correctness Harness

Phase 1 freezes a deterministic benchmark, DuckDB ground-truth oracle, wire-level S3 proxy, and fault-injection harness to evaluate existing storage engines (`Polarityinc/zenith`, DuckDB over Parquet, and DuckDB over Vortex) on realistic AI agent trace workloads before designing any custom engine.

## What the harness tests

- **Agent-shaped trace generator** (`src/kura_bench/generator.py`): deterministic ULIDs, multi-turn threads (3–8 traces per `thread_id`), deep nested span trees (depth 3–6), 50 KB–5 MB repeated prompt/tool payloads alongside compact metadata columns, late-arriving spans emitted 4–8 simulated hours after the root span (ordered by `arrival_time_ms`), messy nested JSON attributes, and a 200 MB single-trace stress fixture.
- **DuckDB ground-truth oracle** (`src/kura_bench/oracle.py`): exact result-parity checker (row counts, ordering, and SHA-256 checksums of full wide payloads) so silent skips or truncations fail immediately.
- **Transparent S3 proxy** (`src/kura_bench/s3_proxy.py`): preserves `Host`, AWS SigV4, `If-None-Match` conditional PUTs, and `HEAD` `Content-Length`, while counting exact `bytes_read`/`bytes_written`/`GET`/`HEAD` requests, injecting configurable S3 RTT latency (default `20 ms`), and injecting deterministic PUT faults (`http_500`, `drop_connection`).
- **Fixed query suite (a)–(f) + fault injection** (`src/kura_bench/runner.py`, `src/kura_bench/suites.py`):
  - **(a)** Full trace load by `trace_id` on a 4h+ late-arriving trace (cold S3 + warm cache)
  - **(b)** Recent runs metadata filter (`agent`, `status = error`, 24h window, top-50 newest)
  - **(c)** Full-text search across `prompt`, `completion`, and `tool_io_text` + `GROUP BY agent`
  - **(d)** Multi-turn thread reconstruction across multiple traces
  - **(e)** OTLP ingest-to-query freshness (+ OTLP/protobuf compatibility probe)
  - **(f)** 200 MB single-trace memory ceiling test with 20 ms RSS sampling
  - **Fault injection:** unrecoverable S3 `PUT` failures (HTTP 500 + TCP reset) and mid-ingest writer `SIGKILL` crash recovery.

## Quick start

```bash
# 1. Start local S3 (VersityGW, supports conditional PUTs) and Postgres 16
docker compose -f deploy/docker-compose.bench.yml up -d --wait

# 2. Install harness dependencies
uv sync --extra dev --python 3.14

# 3. Run unit tests
uv run pytest

# 4. Run 5-round alternating baselines (requires Zenith release binary at .cache/.bin/zen)
uv run kura-bench run-baselines --preset dev --iterations 5 --s3-latency-ms 20.0
uv run kura-bench run-baselines --preset medium --iterations 5 --s3-latency-ms 20.0 --shard-rows 10000

# 5. Run 200 MB single-trace stress test and S3/SIGKILL fault injection
uv run kura-bench run-stress-faults --stress-mb 200 --s3-latency-ms 20.0
```
