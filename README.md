# Kura

**Fast, cheap S3 storage for AI agent traces — one Rust binary, no database to run.**

## TL;DR: Why we built this (and what we tried first)

AI agent traces don't look like normal web logs. One trace can hold multi-megabyte prompts and tool dumps, span a multi-turn conversation thread, and receive eval scores 4–8 hours later. We wanted to store all of that directly on S3 (cheap, durable, no Postgres or ClickHouse cluster to babysit) while keeping trace inspection and keyword search fast.

Before writing engine code, we built a realistic agent-trace benchmark and tested the two obvious options on S3:

- **[Zenith](https://github.com/Polarityinc/zenith)** (a Rust trace store): fast once data is in RAM, *but* it inflated 1.27 GB of traces into **634 MB** (30× bigger than Parquet), downloaded the entire 634 MB file just to show 9 spans (**2.2 s** cold), required Postgres, rejected binary OTLP (`HTTP 415`), and returned empty reads for ~1 s right after compaction.
- **DuckDB over Parquet & Vortex on S3:** Parquet compressed those same traces to **21 MB**, *but* searching prompts for a keyword scanned every file linearly (**5.3–6.3 s** at 1M spans), warm queries still hit S3 to check headers (~50–80 ms floor), Vortex inflated text 8×, and neither ships with OpenTelemetry ingestion.

**What Kura does instead:** Kura combines the best half of each. It writes traces to standard compressed Parquet on S3 (**36 MB** at 50k spans and **746 MB** for 1M spans / 26.7 GB raw, of which Parquet is 19 MB / 386 MB and the rest is the search sidecars), packs 4 Zstd-compressed sidecar indexes inside each file, and tracks live files in one S3 manifest (zero Postgres).

- **18× smaller S3 storage than Zenith** and **30–55× faster cold reads** (36–72 ms vs. 2.0–2.3 s).
- **23× faster cold and 2,750× faster warm full-text search than DuckDB** at 1M spans (**1.94 ms** warm RAM / **48 ms** NVMe restart / **278 ms** cold vs. **5.3–6.3 s**).
- **Zero S3 calls after a container restart** with local NVMe caching (**6–48 ms** across all 4 queries at 1M spans).
- **943 QPS sustained concurrent reads** (16 readers across writer + stateless `--read-only` replica, `p50 = 10.9 ms`, `p99 = 63.2 ms`) while committing live gzipped OTLP/protobuf writes (`p95 = 66.9 ms`, **0 errors**).

## Key innovations

- **Parquet-polyglot `.krun` files (zero-ETL analytics):** Every run puts the standard Parquet footer last and tucks 4 compact Zstd sidecars before it. Kura serves boolean/phrase/metadata search, grouped rollups (`/v1/aggregate`), and trajectory queries in milliseconds without touching Parquet, while stock **DuckDB, PyArrow, and Polars** read the exact same live files directly (`GET /v1/duckdb/view.sql`) with zero ETL or duplicate storage ([Querying guide](docs/querying.md)).
- **One S3 manifest replaces Postgres (formally verified):** A single `CURRENT` file updated with `If-Match` compare-and-swap coordinates commits, per-run Bloom pruning, stateless `--read-only` replicas, retention, and orphan GC — modeled and checked in TLA+ ([`formal/KuraManifestProtocol.tla`](formal/KuraManifestProtocol.tla)), and runnable locally on disk via `--data-dir` with zero Docker or S3 ([Operations guide](docs/operations.md)).
- **Immutable two-tier cache:** Because every `.krun` file has a unique ULID and never changes, cached byte ranges in RAM and local NVMe never go stale — warm queries and container restarts make 0 S3 requests.
- **Built for AI agent debugging, not just web logs:** Native binary OTLP/protobuf + JSON ingest, multi-turn threads, late eval scores/labels on traces, spans, or whole threads (`POST /v1/annotations`), trajectory checks (hidden child tool failures under `ok` roots, tool loops, stuck open runs, trace diffs), live filtered SSE tail (`/v1/tail`), and built-in **MCP** (`POST /mcp` and `--mcp-stdio`) so coding agents can inspect traces directly ([MCP guide](docs/mcp.md)).

## Where Kura shines — and where it doesn't

| Great fit | Not meant for |
| :--- | :--- |
| **Local agent dev & debugging:** run one binary with `--data-dir ./traces` (zero Docker), open the built-in web explorer, or connect Claude Code / Cursor / Codex over `--mcp-stdio`. | **Multi-billion-span distributed clusters:** every commit rewrites `CURRENT`, so a single `--s3-prefix` fits comfortably up to tens of millions of retained spans (see [Manifest scaling](docs/MANIFEST_SCALING.md)). |
| **Low-ops production agent observability:** one writer + stateless `--read-only` replicas on S3 with NVMe caching, retention & GDPR delete, query guardrails, and Prometheus `/metrics` — no Postgres or ClickHouse cluster to run. | **In-engine LLMs, vector search, or alert routing:** Kura stays a lean storage and query binary. Run external classifiers/evaluators (like [examples/kura_swarm.py](examples/kura_swarm.py)) and write labels back via `POST /v1/annotations`; drive alerts from `/v1/tail`, `/v1/traces/query`, or `/metrics`. |
| **Eval & analytics loops without ETL:** attach scores or labels hours later, slice by them in milliseconds (`POST /v1/search`, `/v1/aggregate`), export JSONL/Parquet eval datasets, or run ad-hoc SQL in DuckDB. | **Mutable in-place span edits:** runs are immutable; late metadata attaches as compacted `.kannot` annotations rather than rewriting past spans. |

---

## Benchmarks

The S3 benchmarks use a frozen synthetic AI agent workload (multi-turn threads, 50 KB–5 MB prompts/tool outputs, 4–8h late-arriving eval spans) with **20 ms simulated network RTT**. Every query result is verified for exact row, order, and payload SHA-256 parity against DuckDB.

### 1. Head-to-head at 50,000 spans (1.27 GB raw)

![Cold S3 vs. Warm Cache Query Latency](docs/assets/benchmark_latency.svg)

![Storage Footprint and Cold S3 Read Amplification](docs/assets/storage_and_read_amp.svg)

### 2. Scaling to 1,000,000 spans (26.7 GB raw)

At 20× the data (1,000,008 spans, 746 MB on S3), DuckDB's linear prompt search slows to **5.3–6.3 seconds** and needs **1.5–1.7 GB RAM** per query. Kura lazily decodes matching FTS postings in parallel (**1.94 ms** warm RAM, **48 ms** NVMe restart, **278 ms** cold S3), prunes runs with per-run Bloom filters (**71–76 ms** cold trace/thread loads), and serves warm NVMe restarts with **0 S3 requests**.

![1 Million Spans Scale Benchmark: Kura vs DuckDB Parquet](docs/assets/scale_1m.svg)

### 3. Complex text search & zero-ETL DuckDB (Bench v2)

On 20,000 realistic 45k-vocabulary agent spans in local `--data-dir` mode (no Docker/S3; 15.62 MB total; measured on a 2-vCPU / 8 GB cloud container), `POST /v1/search` is checked against stock DuckDB reading the exact same footer-last `.krun` files with zero ETL. Parity is **8/8 exact on counts *and* on the newest-20 hit IDs and order**, using a token-boundary-aware DuckDB oracle and planted near-miss identifiers (`xrate_limit_exceeded`, `pre.rate_limit_exceeded`, `rate_limit_exceeded_v2`) that a naive substring check would wrongly count.

- **Counts:** token and metadata queries answer in **0.44–1.07 ms** over local HTTP (5–13× faster than in-process DuckDB); phrase-verified queries take **10.5–11.7 ms** (at par with DuckDB); `*infix*` and `OR + NOT` take **12.6–12.9 ms** (5–16× faster).
- **Count + newest 20 hits** (what a UI needs): **56–100 ms**, roughly at par with DuckDB (0.7–1.2×; 3.0× faster on `*infix*`). This path decodes the wide `prompt` column of every touched row group to build snippets, and is the main open optimization target. Runs keep 8 MiB data pages on purpose: smaller pages made these hits 3× faster on Bench v2 but grew Parquet 2.8× on the Phase 1 dataset, because Zstd only deduplicates the long shared context agent prompts repeat across spans within a single page.

![Bench v2 Complex Text Search: Kura POST /v1/search vs DuckDB 2.0.1](docs/assets/complex_search_bench.svg)

### 4. Versus ClickHouse full-text search (Bench v2 + ClickHouse)

`uv run scripts/bench_clickhouse.py --spans 20000` loads the same 20,000 rows (read from Kura's own `.krun` files) into embedded ClickHouse 26.11 (`chdb`): a MergeTree ordered by `(start_time_ms, span_id)` with GA `text` (inverted) indexes on lowercased `prompt`, `completion`, and `tool_io_text`. ClickHouse queries let the index prune with `hasAllTokens(...)` and then verify with the same exact regex/substring as the DuckDB oracle. All three engines agree **exactly** on counts and newest-20 IDs/order.

| Query (5-run median, ms) | Kura count | ClickHouse count | Kura count + top 20 | ClickHouse count + top 20 |
| :--- | ---: | ---: | ---: | ---: |
| Exact identifier `rate_limit_exceeded` | **0.47** | 6.20 | 49.8 | **24.4** |
| Prefix `rate_limit*` | **0.69** | 6.64 | 72.6 | **11.1** |
| Metadata + range + JSON | **1.26** | 6.96 | 69.8 | **15.6** |
| NOT phrase + agent + tier | **0.99** | 15.36 | 62.9 | **11.4** |
| Scoped phrase | 13.47 | **8.10** | 106.6 | **24.6** |
| `*infix*` (no index help for ClickHouse) | 12.30 | **7.22** | 85.8 | **22.6** |
| Boolean OR + NOT | 12.95 | **11.32** | 86.5 | **20.3** |
| Boolean combo (phrase + tier + >24h) | **8.53** | 11.87 | 80.8 | **34.0** |

Storage is similar (Kura 15.62 MB vs ClickHouse 15.00 MB on disk, incl. 2.87 MB of text indexes; same 2-vCPU / 8 GB container as Bench v2). Read it honestly: Kura's sidecar indexes beat in-process ClickHouse on token and metadata **counts** by 6–16×, ClickHouse is mostly ahead on phrase-verified and `*infix*` counts (up to ~1.7×), and ClickHouse is **2–7× faster at returning the newest 20 rows with text** (11–34 ms vs Kura's 50–107 ms). This comparison is warm, local-disk, single-node ClickHouse; Kura's design targets cold S3 reads with no database to operate, which this table does not measure.

### 5. Realistic shared-context agent traces (storage + parity)

Phase 1 stresses payload size and Bench v2 stresses vocabulary, but neither repeats context the way real agents do, which is how a page-size change once looked 3× faster on Bench v2 while growing Phase 1 storage 2.8×. `uv run scripts/bench_realistic.py --spans 20000 --profile mixed` adds a third, seeded dataset so layout and read-path changes are always checked on at least two:

- **Shared, growing prompts:** each agent has one 2–20 KB system prompt plus JSON tool schemas, and every LLM prompt is `system + schemas + all earlier turns`, so consecutive prompts of a thread are exact prefixes of each other until a context cap evicts old turns.
- **Tool-heavy spans:** JSON, log, stack-trace, code-diff, and SQL outputs from ~1 KB to 400 KB (heavy-tailed), knowledge-base chunks reused across traces, and a few high-entropy 0.2–2 MB base64 blobs.
- **Awkward timing:** tool spans that run 5 minutes to 3 hours, and judge spans that start 4–8 h after their trace and arrive late.
- **Three profiles:** `chat` (history-heavy), `tools` (tool-output-heavy), and `mixed` (default).

Ten `POST /v1/search` queries (token, prefix, scoped phrase, infix, boolean + metadata + JSON attribute + time range) and sampled trace/thread loads pass **exact DuckDB parity on all three profiles** (counts, newest-20 IDs and order, payload SHA-256). Storage at 20,000 spans, seed `20261203`, local `--data-dir`, one compacted run:

| Profile | Raw payload | Stored total | Parquet | FTS | Raw ÷ stored | Raw ÷ Parquet |
|---|---:|---:|---:|---:|---:|---:|
| `chat` | 424.97 MB | 144.13 MB | 45.82 MB | 97.47 MB | 2.95× | 9.28× |
| `tools` | 507.78 MB | 128.84 MB | 48.92 MB | 79.17 MB | 3.94× | 10.38× |
| `mixed` | 449.02 MB | 143.93 MB | 48.90 MB | 94.22 MB | 3.12× | 9.18× |

Read it honestly: Parquet compresses the repeated context about 9–10×, but on this dataset the full-text index is about twice the size of the Parquet data it indexes, so index size is the first thing this dataset says to work on. Latency numbers for this dataset are not published yet.

### Scorecard

| What matters | Kura | DuckDB Parquet | DuckDB Vortex | Zenith |
| :--- | :---: | :---: | :---: | :---: |
| **Storage on S3** (50k / 1M spans) | 35.6 MB / 746 MB | 20.8 MB / 434 MB | 173.8 MB / — | 633.7 MB / — |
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

Kura accepts standard binary OTLP/protobuf (`gzip`/`zstd`), OTLP/JSON, GenAI semantic conventions & span events, and both ULID and 32-char hex trace IDs. Query over HTTP (`/v1/search`, `/v1/aggregate`, `/v1/threads`, `/v1/traces/{id}`, `/v1/duckdb/view.sql`) or open `http://127.0.0.1:8080/` for the built-in zero-dependency debug explorer.

### Reproduce the benchmarks

```bash
# Bench v2: realistic 45k-vocabulary complex text search vs DuckDB 2.0.1 (local --data-dir, zero Docker!)
uv run scripts/bench_complex_search.py --spans 20000

# Realistic shared-context agent traces: storage breakdown + exact DuckDB parity (zero Docker)
uv run scripts/bench_realistic.py --spans 20000 --profile mixed   # also: --profile chat | tools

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
