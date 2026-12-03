# Kura

**Fast, cheap S3 storage for AI agent traces — one Rust binary, no database to run.**

## TL;DR: Why we built this (and what we tried first)

AI agent traces don't look like normal web logs. One trace can hold multi-megabyte prompts and tool dumps, span a multi-turn conversation thread, and receive eval scores 4–8 hours later. We wanted to store all of that directly on S3 (cheap, durable, no Postgres or ClickHouse cluster to babysit) while keeping trace inspection and keyword search snappy.

Before writing a line of engine code, we built a realistic agent-trace benchmark and tested the two obvious options on S3:

- **We tried [Zenith](https://github.com/Polarityinc/zenith)** (a Rust trace store). It is very fast once data is already in RAM, *but* it inflated 1.27 GB of traces into **634 MB** (30× bigger than Parquet), downloaded the entire 634 MB file just to display 9 spans (**2.2 seconds** on a cold read), required a separate Postgres database, rejected binary OpenTelemetry (`HTTP 415`), and had a 1-second bug where fresh queries returned empty right after compaction.
- **We tried DuckDB over Parquet & Vortex on S3.** Parquet compressed those same traces down to **21 MB** (great S3 bills!), *but* searching prompts for an error keyword had to scan every file linearly (**3.4–4.9 seconds** at 1M spans), warm queries still hit S3 to check file headers (~50–84 ms floor), Vortex inflated text 8× and bypassed DuckDB's cache, and neither ships with OpenTelemetry ingestion.

**What Kura does instead:** Kura combines the best half of each. It stores your traces in standard compressed Parquet on S3 (tiny bills — **22 MB** at 50k spans, **462 MB** for 1M spans / 26.7 GB raw), packs three tiny sidecar indexes inside each file, and tracks live files in one S3 manifest (zero Postgres).

- **28× smaller S3 storage than Zenith** and **30–55× faster cold reads** (36–72 ms vs. 2.0–2.3 s).
- **23× faster cold and 2,750× faster warm full-text search than DuckDB** at 1M spans (**1.94 ms** warm RAM / **48 ms** NVMe restart / **278 ms** cold vs. **5.3–6.3 s**).
- **Zero S3 calls after a container restart** when local NVMe caching is enabled (**6–48 ms** post-restart across all 4 queries at 1M spans).
- **Sustained concurrent throughput:** **943 QPS** across 16 concurrent readers (writer + stateless `--read-only` replica, `p50 = 10.9 ms`, `p99 = 63.2 ms`) while simultaneously committing live gzipped OTLP/protobuf writes at `p95 = 66.9 ms` with **0 errors**.
- **Production-ready ops:** stateless `--read-only` replicas (ETag polling, replica deletion grace window, zero Postgres), `--data-dir` local single-process mode (zero Docker/S3), `--retention-days` TTL + fenced orphan GC, CRC32-verified NVMe cache, Prometheus `/metrics`, optional `--admin-token` auth, graceful `SIGTERM` task draining, and native OTLP/protobuf (`gzip`/`zstd`) + OTLP/JSON.
- **Complex text search, sidecar analytics & zero-ETL DuckDB views:** `POST /v1/search` supports boolean `AND`/`OR`/`NOT`, exact `"quoted phrases"`, `prefix*` & `*infix*` wildcards, exact identifiers (`rate_limit_exceeded`), field scopes (`prompt:`, `completion:`, `tool:`, `error:`), metadata ranges (`duration:>30s`, `start:>now-24h`, `cost:>0.05`), JSON paths (`attr.customer.tier:enterprise`), and evaluator scores (`score.correctness:<0.5`, `label.cluster:tool-timeout`, `label.swarm:user_frustrated:yes`) — exact counts in **0.34–6.3 ms** and count + newest 20 hits with snippets in **5.0–12.1 ms** (Apple M5 Pro), with 100% DuckDB parity (counts + newest-20 hit IDs) on a 45k-word vocabulary. `POST /v1/aggregate` computes grouped and time-bucketed rollups (counts, error rates, p50/p95/p99 latency, token/cost totals, and per-key score averages) across `spans`, `traces`, or `threads` straight from Kura sidecars without touching Parquet. Every `.krun` file puts the Parquet footer last, so stock **DuckDB, PyArrow, and Polars** query `kura_spans`, `kura_traces`, `kura_threads`, and `kura_annotations` (via `GET /v1/duckdb/view.sql`, `/v1/runs/{id}.parquet`, and cached `/v1/annotations.parquet`) with zero ETL.
- **Agent-native trajectory queries, live SSE tail, thread annotations, query guardrails & built-in MCP:** `POST /v1/traces/query`, `/v1/threads/query`, and `/v1/traces/diff` detect hidden child tool failures under `ok` roots, tool loops, stuck growing-token streaks, in-flight/idle `open` traces, high-cost traces (`min_total_cost_usd`), repeated user prompts, and exact step-level divergence with zero Parquet reads (`KRCL2`). `GET /v1/tail?q=...` streams live newly-committed spans over Server-Sent Events (SSE) using the full `/v1/search` filter language (with `gap` events on lag/compaction and clean `SIGTERM` closing). `POST /v1/annotations` attaches late evaluator scores/labels to traces, spans, or whole conversation threads (`thread_id`) in immutable automatically compacted `.kannot` objects (see [examples/kura_swarm.py](examples/kura_swarm.py) for an external classifier loop); `POST /v1/admin/retention` (`--retention-keep-errors` / `--retention-keep-annotated`) and `POST /v1/admin/delete` handle content-aware retention and targeted GDPR erasure; `POST /v1/export` exports JSONL or Parquet eval datasets; `--max-concurrent-queries` / `--query-timeout-secs` enforce `429 Too Many Requests` (`Retry-After: 1`) and `504 Gateway Timeout` guardrails; and Kura speaks **MCP JSON-RPC 2.0** (10 tools including `kura_aggregate`) over both `POST /mcp` and `--mcp-stdio` out of the box.

---

## Benchmarks

The S3 benchmarks use a frozen synthetic AI agent workload (multi-turn threads, 50 KB–5 MB prompts/tool outputs, 4–8h late-arriving eval spans) with **20 ms simulated network RTT**. Every query result is verified for exact row, order, and payload SHA-256 parity against DuckDB.

### 1. Head-to-head at 50,000 spans (1.27 GB raw)

![Cold S3 vs. Warm Cache Query Latency](docs/assets/benchmark_latency.svg)

![Storage Footprint and Cold S3 Read Amplification](docs/assets/storage_and_read_amp.svg)

### 2. Scaling to 1,000,000 spans (26.7 GB raw)

At 20× the data (1,000,008 spans, 462 MB on S3), DuckDB's linear prompt search slows to **5.3–6.3 seconds** and needs **1.5–1.7 GB RAM** per query. Kura lazily decodes matching FTS postings in parallel (**1.94 ms** warm RAM, **48 ms** NVMe restart, **278 ms** cold S3), prunes runs with per-run Bloom filters (**71–76 ms** cold trace/thread loads), and serves warm NVMe restarts with **0 S3 requests**.

![1 Million Spans Scale Benchmark: Kura vs DuckDB Parquet](docs/assets/scale_1m.svg)

### 3. Complex text search & zero-ETL DuckDB (Bench v2)

On 20,000 realistic 45k-vocabulary agent spans in local `--data-dir` mode (no Docker/S3; ingest 2.55 s, compact 1.70 s, 15.78 MB total on Apple M5 Pro, 18 cores / 24 GB RAM), `POST /v1/search` is checked against stock DuckDB reading the exact same footer-last `.krun` files with zero ETL. Parity is **8/8 exact on counts *and* on the newest-20 hit IDs and order**, using a token-boundary-aware DuckDB oracle and planted near-miss identifiers (`xrate_limit_exceeded`, `pre.rate_limit_exceeded`, `rate_limit_exceeded_v2`) that a naive substring check would wrongly count.

- **Counts:** token and metadata queries answer in **0.34–0.52 ms** over local HTTP (2.4–3.6× faster than 18-thread in-process DuckDB; 5–16× faster on a 2-vCPU box); phrase-verified queries take **4.4–5.1 ms**; `*infix*` takes **6.1 ms** (3.2× faster than DuckDB).
- **Count + newest 20 hits** (what a UI needs): **5.0–12.1 ms** across all 8 queries. Runs are written with 512 KiB data pages, each run's Parquet offset index skips untouched pages without decompressing them, and phrase verification fetches only the contiguous byte window covering the needed text column(s).

![Bench v2 Complex Text Search: Kura POST /v1/search vs DuckDB 2.0.1](docs/assets/complex_search_bench.svg)

### 4. Versus ClickHouse full-text search (Bench v2 + ClickHouse)

`uv run scripts/bench_clickhouse.py --spans 20000` loads the same 20,000 rows (read from Kura's own `.krun` files) into embedded ClickHouse 26.11 (`chdb`): a MergeTree ordered by `(start_time_ms, span_id)` with GA `text` (inverted) indexes on lowercased `prompt`, `completion`, and `tool_io_text`. ClickHouse queries let the index prune with `hasAllTokens(...)` and then verify with the same exact regex/substring as the DuckDB oracle. All three engines agree **exactly** on counts and newest-20 IDs/order.

| Query (5-run median, ms) | Kura count | ClickHouse count | Kura count + top 20 | ClickHouse count + top 20 |
| :--- | ---: | ---: | ---: | ---: |
| Exact identifier `rate_limit_exceeded` | **0.46** | 1.70 | **6.17** | 7.72 |
| Prefix `rate_limit*` | **0.40** | 1.60 | 5.47 | **3.09** |
| Metadata + range + JSON | **0.69** | 1.76 | 7.95 | **4.11** |
| NOT phrase + agent + tier | **0.54** | 4.32 | **5.17** | 7.37 |
| Scoped phrase | **4.73** | 6.66 | 11.02 | **7.11** |
| `*infix*` (no index help for ClickHouse) | 6.23 | **2.60** | 12.62 | **8.33** |
| Boolean OR + NOT | 6.34 | **3.72** | 11.87 | **6.07** |
| Boolean combo (phrase + tier + >24h) | 4.57 | **4.24** | 10.28 | **10.09** |

Storage is similar (Kura 15.78 MB vs ClickHouse 15.00 MB on disk, incl. 2.87 MB of text indexes; load+index 0.7 s on Apple M5 Pro). Read it honestly: Kura's sidecar indexes beat in-process ClickHouse on token, metadata, and scoped-phrase **counts** (up to 8× faster), and with page-skipping + column-window reads Kura is now competitive on **count + newest 20 hits** (5.2–12.6 ms over local HTTP vs ClickHouse's 3.1–10.1 ms in-process — ahead on exact ID and NOT-phrase, tied on boolean combo, ~1.5–1.9× behind on prefix/metadata/infix/OR). ClickHouse's SIMD scan still wins `*infix*` counts by ~2.4×. This comparison is warm, local-disk, single-node ClickHouse; Kura's design targets cold S3 reads with no database to operate, which this table does not measure.

### Scorecard

| What matters | Kura | DuckDB Parquet | DuckDB Vortex | Zenith |
| :--- | :---: | :---: | :---: | :---: |
| **Storage on S3** (50k / 1M spans) | **22.4 MB / 462 MB** | 20.8 MB / 434 MB | 173.8 MB / — | 633.7 MB / — |
| **Cold trace load** (50k / 1M) | **61 ms / 71 ms** | 166 ms / 288 ms | 159 ms / — | 2,199 ms / — |
| **Warm keyword search** (50k / 1M) | **0.9 ms / 1.94 ms** | 222 ms / 5,339 ms | 868 ms / — | 4.2 ms / — |
| **Post-restart NVMe (1M, 0 S3 calls)** | **6–48 ms** | 65–5,339 ms (27 HEADs) | — | — |
| **Concurrent mixed load (16 clients + live OTLP)** | **943 QPS (`p99 63 ms`, 0 err)** | — | — | — |
| **OTLP/protobuf (`gzip`) + `tool_io_text`** | **Yes (51 ms fresh)** | No native ingest | No native ingest | No (HTTP 415) |
| **Extra database needed** | **None (S3 only)** | None | None | Postgres |
| **Fault & `SIGKILL` recovery** | **Pass (3/3, 0 ms gap)** | N/A | N/A | 1s empty-read bug |

---

## How it works

```mermaid
flowchart LR
    Ingest["OTLP/protobuf · OTLP/JSON · Bulk JSON"] --> Wire["Validate & normalize"]
    Wire --> Builder["Pack Parquet + 4 Zstd sidecars"]
    Builder -->|"1. Conditional PUT"| RunObj["S3 or --data-dir: runs/{ulid}.krun<br/>[row_groups | routes | filter | fts_v3 | cols | parquet_footer]"]
    Builder -->|"2. Atomic CAS PUT"| Current["CURRENT manifest<br/>Live runs + base64 Bloom filters"]
    Current --> View["Lock-free snapshot<br/>(ArcSwap)"]
    RunObj --> Cache["RAM + optional NVMe cache<br/>(CRC32-verified, 0 S3 HEADs)"]
    View --> Query["Kura Queries + POST /v1/search<br/>Trace · Thread · Filter · Complex FTS"]
    Cache --> Query
    RunObj -->|"Zero-ETL Parquet"| DuckDB["DuckDB · PyArrow · Polars<br/>(GET /v1/duckdb/view.sql + Range)"]
```

- **One S3 manifest replaces Postgres (or run locally with `--data-dir`):** A single `CURRENT` file updated with `If-Match` compare-and-swap decides which runs are live. If S3 drops a response mid-commit, Kura reconciles `CURRENT` before touching any uploaded file. Old files stay alive across multi-generation reader pins and a replica deletion grace window.
- **Footer-last Parquet-polyglot format + 4 compact sidecars:** Every `.krun` object puts the standard Parquet footer at the very end (`[row_groups | routes | filter | fts_v3 | cols | parquet_footer]`), so DuckDB, PyArrow, and Polars read live runs directly with zero extra bytes. Kura's own fast paths read `routes` (trace/thread offsets), `filter` (top-K metadata), split-fetch `fts_v3` (downloading only matching Roaring bitmaps), and `cols` (row-aligned metadata + content hashes for `POST /v1/search`).
- **Bounded-RAM background compaction + Bloom pruning:** As traces arrive, a background worker merges WAL files in 55k-span batches without rewriting older compacted files. Compact per-run Bloom filters inside `CURRENT` let trace and thread queries skip non-matching files without making S3 requests.
- **Two-tier immutable cache (RAM + optional NVMe):** Because every `.krun` file has a unique ULID name and never changes, cached byte ranges never go stale — warm queries and NVMe restarts make **0 S3 GETs and 0 S3 HEADs**.

- **Formally verified manifest protocol & DST:** Kura's `CURRENT` CAS fencing, lost-response reconciliation, persisted `retired_runs` grace window, multi-generation reader pins, and orphan GC are modeled in TLA+ ([`formal/KuraManifestProtocol.tla`](formal/KuraManifestProtocol.tla) — **49.0M states / 7.71M distinct states, depth 31, 0 errors** in `everystate 0.4.2`) and cross-checked against real Rust execution via a seeded `FaultyCasStore` deterministic simulation suite and `everystate conform`. See [docs/FORMAL_VERIFICATION.md](docs/FORMAL_VERIFICATION.md).
- **Fuzzed & differentially tested search:** deterministic stable-toolchain fuzzing of the query parser, OTLP/protobuf, OTLP/JSON, bulk JSON and `Content-Encoding` decoders (no panics, decompression bombs capped); a differential test that checks `POST /v1/search` counts and hit order against an independent in-test reference evaluator of the documented token/phrase/metadata semantics (incl. Unicode lowercasing and near-miss identifiers); a metamorphic test that the same spans give identical answers as many WAL runs or one compacted run; and a stateful model check of random ingest / compact / GDPR-delete sequences (`kura-engine/src/fuzz_tests.rs`, scale with `KURA_FUZZ_ITERS`).

- **Known scaling limit:** every commit rewrites the whole `CURRENT` manifest, which carries per-run Bloom filters (~10–25 KB per compacted run), so commit cost grows linearly with retained data: ~66 ms locally at 1,200 runs / 12.6 MB. That is comfortable to tens of millions of retained spans per `--s3-prefix`; see [docs/MANIFEST_SCALING.md](docs/MANIFEST_SCALING.md) for measurements and mitigation options.

See [docs/README.md](docs/README.md) for the full user documentation, or jump straight to:

- [Quickstart tutorial](docs/quickstart.md) — build, run locally, ingest OTLP traces, search, and roll up metrics in 5 minutes.
- [Send traces to Kura](docs/instrumentation.md) — OpenTelemetry SDK setup, GenAI/OpenInference attribute mapping, multi-turn threads, and JSON ingest.
- [Query, analyze, and export](docs/querying.md) — `POST /v1/search`, `POST /v1/aggregate`, trajectory pattern queries, SSE `/v1/tail`, annotations, exports, and DuckDB views.
- [Connect coding agents over MCP](docs/mcp.md) — Claude Code, Cursor, Codex (`--mcp-stdio`), and HTTP `POST /mcp`.
- [Operate Kura in production](docs/operations.md) — S3 deployment, `--read-only` replicas, NVMe cache, `--admin-token`, retention, GDPR delete, and `/metrics`.
- [CLI, HTTP API, and schema reference](docs/reference.md) — exact flags, endpoints, search grammar, and 22-column Parquet schema.
- **Agent skills ([`skills/kura-setup`](skills/kura-setup/SKILL.md), [`skills/kura-debug`](skills/kura-debug/SKILL.md))** — installable skills (`npx skills add zenml-io/kura`) for onboarding agents to Kura and debugging traces via MCP/HTTP.
- [Architecture](docs/ARCHITECTURE.md), [Formal verification](docs/FORMAL_VERIFICATION.md), and [Manifest scaling](docs/MANIFEST_SCALING.md) — internal storage layout, TLA+ protocol proofs, and measured `CURRENT` scaling limits.

---

## Quick Start

### Run Kura locally (single process, zero Docker or S3)

```bash
cd kura-engine
cargo test --locked
cargo build --release

# Local single-process disk mode (no Docker, no S3, no Postgres):
./target/release/kura --listen 127.0.0.1:8080 --data-dir ./traces
```

Or run against S3 with a persistent local NVMe cache:

```bash
./target/release/kura \
  --listen 127.0.0.1:8080 \
  --s3-endpoint http://127.0.0.1:19000 \
  --s3-bucket kura-traces \
  --s3-prefix prod \
  --disk-cache-dir /tmp/kura-cache \
  --disk-cache-mb 2048
```

Send real gzipped OpenTelemetry traces from Python (`opentelemetry-sdk`):

```bash
uv run examples/otel_agent_demo.py --endpoint http://127.0.0.1:8080/v1/traces
```

Run complex text + metadata searches (`POST /v1/search`) or query live runs directly from **DuckDB** with zero ETL:

```bash
# Complex boolean + field-scoped phrase + metadata + JSON search:
curl -s http://127.0.0.1:8080/v1/search \
  -H 'content-type: application/json' \
  -d '{"q": "completion:\"I cannot help with that\" AND model:claude-opus-4-6 AND duration:>30s AND attr.customer.tier:enterprise"}'

# Sidecar-only grouped & time-bucketed analytics (counts, error rate, p95, cost, score averages — zero Parquet reads):
curl -s http://127.0.0.1:8080/v1/aggregate \
  -H 'content-type: application/json' \
  -d '{"grain": "traces", "bucket": "1h", "group_by": ["model", "attr.customer.tier"], "score_keys": ["correctness"]}'

# Ad-hoc SQL analytics across all 4 DuckDB views (kura_spans, kura_traces, kura_threads, kura_annotations):
duckdb -c "$(curl -s http://127.0.0.1:8080/v1/duckdb/view.sql)" \
       -c "SELECT t.agent, a.label, count(*) AS threads, round(sum(t.total_cost_usd), 2) AS cost_usd FROM kura_threads t LEFT JOIN kura_annotations a ON a.thread_id = t.thread_id AND a.key = 'swarm:user_frustrated' GROUP BY 1, 2"

# External swarm classifier -> thread annotations -> aggregate rollup (heuristic by default, or set OPENAI_API_KEY):
uv run examples/kura_swarm.py --kura-url http://127.0.0.1:8080 --key swarm:user_frustrated

# Agent-native tree/loop/open query (find traces where root succeeded + child tool errored, or in-flight agents idle > 10m):
curl -s http://127.0.0.1:8080/v1/traces/query \
  -H 'content-type: application/json' \
  -d '{"root": {"status": "ok"}, "any_child": {"span_type": "tool", "status": "error"}}'

curl -s http://127.0.0.1:8080/v1/traces/query \
  -H 'content-type: application/json' \
  -d '{"open": {"idle_for_ms": 600000}}'

# Live SSE tail filtered by any /v1/search expression (0 S3 GETs on the writer; emits `span` + `gap` events):
curl -N "http://127.0.0.1:8080/v1/tail?q=status:error%20AND%20tool_name:search"

# Connect Claude Code / Cursor / Codex directly via stdio MCP (use --read-only alongside a live server):
./target/release/kura --mcp-stdio --read-only --data-dir ./traces
```

> **What intentionally stays outside Kura:** Kura does not embed an LLM/ML runtime, vector index, custom SQL dialect, mutable in-place span updates, or alert-delivery rules inside the storage binary. For semantic failure clustering or Raindrop-style `swarm()` thread classifiers, run an external script (like [examples/kura_swarm.py](examples/kura_swarm.py)) or a DuckDB job over `GET /v1/duckdb/view.sql`, write labels back via `POST /v1/annotations` (`thread_id` or `trace_id`, e.g. `key: "swarm:user_frustrated"`, `label: "yes"`), and immediately slice them in milliseconds with `POST /v1/search` (`label.swarm:user_frustrated:yes`) or `POST /v1/aggregate` (`grain: "threads"`, `group_by: ["label.swarm:user_frustrated"]`). For alerts, poll `POST /v1/traces/query` or subscribe to `GET /v1/tail` from a small external worker, and scrape `/metrics` with Prometheus/Alertmanager.

Kura accepts standard binary OTLP/protobuf (`gzip`/`zstd`), OTLP/JSON, GenAI semantic conventions & span events, and both ULID and 32-char hex trace IDs. Query over HTTP (`/v1/search`, `/v1/aggregate`, `/v1/threads`, `/v1/traces/{id}`, `/v1/duckdb/view.sql`) or open `http://127.0.0.1:8080/` for the built-in zero-dependency debug explorer.

### Reproduce the benchmarks

```bash
# Bench v2: realistic 45k-vocabulary complex text search vs DuckDB 2.0.1 (local --data-dir, zero Docker!)
uv run scripts/bench_complex_search.py --spans 20000

# Start local S3 (VersityGW with conditional PUTs) and Postgres (for Zenith)
docker compose -f deploy/docker-compose.bench.yml up -d --wait

# Install Python harness and run unit tests
uv sync --extra dev --python 3.14
uv run pytest

# Copy release binary
mkdir -p .cache/.bin && cp kura-engine/target/release/kura .cache/.bin/kura

# 50k head-to-head + OTLP + 200 MB stress + fault tests
uv run kura-bench run-kura --dataset-dir .data/medium --results .data/results/kura_5x.json --iterations 5 --s3-latency-ms 20.0

# 1,000,000-span scale benchmark (Kura Cold S3 + NVMe Restart + Warm RAM vs DuckDB Parquet)
uv run kura-bench run-scale --dataset-dir .data/full_1m --results .data/results/scale_1m.json --preset full --iterations 3 --s3-latency-ms 20.0

# Concurrent multi-client QPS + live OTLP + read-only replica + /metrics + SIGTERM benchmark
uv run kura-bench run-load --dataset-dir .data/medium --results .data/results/concurrent_load.json --duration-s 10.0 --s3-latency-ms 20.0
```
