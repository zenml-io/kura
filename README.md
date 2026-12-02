# Kura

**Object-storage-native trace engine for AI agents.** Single Rust binary, S3-only (zero Postgres), Parquet-grade Zstd compression, 1–2 S3 range GETs on cold reads, and sub-millisecond warm metadata and full-text queries.

---

## Benchmarks

Evaluated on 50,016 realistic AI agent spans (**1.27 GB** raw JSON payloads — multi-turn threads, 50 KB–5 MB repeated prompts/tool outputs, 4–8h late-arriving spans) over S3 with **20 ms simulated RTT**. Every query is checked for exact row, order, and payload SHA-256 parity against DuckDB.

![Cold S3 vs. Warm Cache Query Latency](docs/assets/benchmark_latency.svg)

![Storage Footprint and Cold S3 Read Amplification](docs/assets/storage_and_read_amp.svg)

### Capability & Reliability Matrix

| Capability | Kura | DuckDB Parquet | DuckDB Vortex | Zenith |
| :--- | :---: | :---: | :---: | :---: |
| **50k S3 storage** (1.27 GB raw) | **22.4 MB** | 20.8 MB | 173.8 MB | 633.7 MB |
| **Cold S3 queries** (20 ms RTT) | **36–72 ms** (1–2 GETs) | 166–440 ms | 126–912 ms | 1,992–2,300 ms |
| **Warm FTS count by agent** | **0.92 ms** (0 S3 calls) | 222 ms (6 HEADs) | 868 ms (20 GETs) | 4.23 ms |
| **OTLP/protobuf + `tool_io_text`** | **Yes (51.2 ms fresh)** | No native ingest | No native ingest | No (HTTP 415) |
| **External DB required** | **None (S3 CAS)** | None | None | Postgres |
| **Post-compaction visibility gap** | **0 ms (atomic swap)** | N/A | N/A | ~1,000 ms bug |
| **S3 PUT fault & `SIGKILL` recovery** | **Pass (3/3)** | N/A | N/A | Fail (post-compact gap) |

---

## Architecture

```mermaid
flowchart LR
    Ingest["OTLP/protobuf · OTLP/JSON · Bulk JSON"] --> Wire["wire.rs<br/>Strict ID & GenAI validation"]
    Wire --> Builder["run.rs<br/>Thread-major Parquet + 3 Zstd sidecars"]
    Builder -->|"1. PUT If-None-Match"| RunObj["S3: runs/{ulid}.krun<br/>[parquet | routes | filter | fts]"]
    Builder -->|"2. PUT If-Match CAS"| Current["S3: CURRENT manifest<br/>Live runs + fence nonce + receipts"]
    Current --> View["ArcSwap&lt;Manifest&gt;<br/>Lock-free pinned snapshots"]
    View --> Query["query.rs<br/>1–2 range GETs cold · 0 calls warm"]
    RunObj --> Cache["RunIo Byte-Weighted RAM Cache<br/>Raw ranges + decoded sidecars"]
    Cache --> Query
```

### Core Innovations

- **Zero-Postgres atomic S3 catalog (`CURRENT` CAS):** One S3 manifest updated with `If-Match` ETag compare-and-swap owns all visibility. On an ambiguous S3 failure (such as a dropped response), Kura reads `CURRENT` back before ever deleting a WAL object. Compaction swaps in-process snapshots via `ArcSwap` and defers deleting retired S3 runs until every pinned reader finishes.
- **Unified packed runs with split Zstd sidecars:** Every WAL and compacted run is one immutable S3 object containing four exact byte ranges stored in `CURRENT`:
  - `parquet` — Zstd Parquet sorted **thread-major** `(thread_id, turn_index, trace_id, start_time_ms, span_id)` with wide-string stats disabled so both single traces and full multi-turn threads sit in 1 contiguous row group.
  - `routes` — tiny trace/thread routing table + Parquet footer (~85 KB) for 2-GET cold reads with `RowSelection` pushdown.
  - `filter` — covering `(agent, status)` metadata index for 1-GET cold / 0.67 ms warm top-K filtering without touching wide prompts.
  - `fts` — `fst` + `roaring` exact-substring index across `prompt`, `completion`, and `tool_io_text` (with projected 4-column Parquet fallback for punctuation phrases and DuckDB-exact Unicode casefolding).
- **Zero-HEAD warm cache:** Because every `.krun` object is immutable and content-addressed by ULID, Kura caches raw byte ranges and decoded sidecars in RAM without ever issuing warm S3 `HEAD` revalidations.
- **Native OTLP/protobuf & OTLP/JSON:** Both encodings share one attribute mapper (preserving `tool_io_text`, `gen_ai.*`, and nested attributes) and return spec-compliant `ExportTraceServiceResponse` protobuf payloads.

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the full design rationale and module map.

---

## Quick Start

### 1. Build & test the Rust engine (`kura-engine/`)

```bash
cd kura-engine
cargo test
cargo build --release
```

Run `kura` against any S3-compatible endpoint (AWS S3, VersityGW, MinIO, R2):

```bash
./target/release/kura \
  --listen 127.0.0.1:8080 \
  --s3-endpoint http://127.0.0.1:19000 \
  --s3-bucket kura-traces \
  --s3-prefix prod
```

### 2. Reproduce the frozen benchmark suite (`src/kura_bench/`)

```bash
# Start local S3 (VersityGW with conditional PUTs) and Postgres (for Zenith baseline)
docker compose -f deploy/docker-compose.bench.yml up -d --wait

# Install Python harness dependencies and run unit tests
uv sync --extra dev --python 3.14
uv run pytest

# Copy release binary and run the 50k benchmark + OTLP + 200 MB stress + fault suite
mkdir -p .cache/.bin && cp kura-engine/target/release/kura .cache/.bin/kura
uv run kura-bench run-kura --dataset-dir .data/medium --results .data/results/kura_5x.json --iterations 5 --s3-latency-ms 20.0
```

### Repository Layout

- [`kura-engine/`](kura-engine/) — Rust trace storage engine and HTTP/OTLP server (`kura` binary)
- [`src/kura_bench/`](src/kura_bench/) — Frozen benchmark generator, DuckDB ground-truth oracle, wire-counting `S3Proxy`, and fault-injection suites
- [`scripts/generate_charts.py`](scripts/generate_charts.py) — Deterministic generator for the SVG charts in [`docs/assets/`](docs/assets/)
- [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) — Synthesized architecture, tradeoffs, and HTTP/Rust API contract
