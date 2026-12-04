# Kura

**Fast, cheap S3 storage for AI agent traces — one Rust binary, no database to run.**

## TL;DR: Why we built this (and what we tried first)

AI agent traces don't look like normal web logs. One trace can hold multi-megabyte prompts and tool dumps, span a multi-turn conversation thread, and receive eval scores 4–8 hours later. We wanted to store all of that directly on S3 (cheap, durable, no Postgres or ClickHouse cluster to babysit) while keeping trace inspection and keyword search fast.

Before writing engine code, we built a realistic agent-trace benchmark and tested the two obvious options on S3:

- **[Zenith](https://github.com/Polarityinc/zenith)** (a Rust trace store): fast once data is in RAM, *but* it inflated 1.27 GB of traces into **622 MB** (29× bigger than Parquet), downloaded the entire file just to show 9 spans (**3.0 s** cold), required Postgres, rejected binary OTLP (`HTTP 415`), and returned empty reads for ~1 s right after compaction.
- **DuckDB over Parquet & Vortex on S3:** Parquet compressed those same traces to **21 MB**, *but* searching prompts for a keyword scanned every file linearly (**20–22 s** at 1M spans), warm queries still hit S3 to check headers (~70–110 ms floor), Vortex inflated text 8×, and neither ships with OpenTelemetry ingestion.

**What Kura does instead:** Kura combines the best half of each. It writes traces to standard compressed Parquet on S3 (**36 MB** at 50k spans and **746 MB** for 1M spans / 26.7 GB raw, of which Parquet is 19 MB / 386 MB and the rest is the search sidecars), packs 4 Zstd-compressed sidecar indexes inside each file, and tracks live files in one S3 manifest (zero Postgres).

- **17× smaller S3 storage than Zenith** and **35–87× faster cold reads** (35–102 ms vs. 3.0–3.5 s).
- **86× faster cold and about 9,600× faster warm full-text search than DuckDB** at 1M spans (**2.1 ms** warm RAM / **94 ms** NVMe restart / **257 ms** cold vs. **20–22 s**).
- **Zero S3 calls after a container restart** with local NVMe caching (**48–100 ms** across all 4 queries at 1M spans).
- **232 QPS sustained concurrent reads** (16 readers across writer + stateless `--read-only` replica, `p50 = 49 ms`, `p99 = 257 ms`) while committing live gzipped OTLP/protobuf writes (`p95 = 156 ms`, **0 errors**).
- **Where Kura loses today:** once everything is in RAM, Zenith loads a trace faster (**5 ms** vs. Kura's **15 ms**, because Kura decompresses a whole Parquet row group per trace). Kura is ahead on the other three warm queries (thread reconstruction 27 ms vs. 36 ms).

All numbers above were measured on one machine: a 4-vCPU Intel Xeon 2.1 GHz / 16 GB cloud VM with VersityGW S3, Postgres 16 (for Zenith), DuckDB 2.0.1, and 20 ms injected S3 round-trip time. Absolute latencies scale with hardware; compare engines within this table, not against other machines.

## Key innovations

- **Parquet-polyglot `.krun` files (zero-ETL analytics):** Every run puts the standard Parquet footer last and tucks 4 compact Zstd sidecars before it. Kura serves boolean/phrase/metadata search, grouped rollups (`/v1/aggregate`), and trajectory queries in milliseconds without touching Parquet, while stock **DuckDB, PyArrow, and Polars** read the exact same live files directly (`GET /v1/duckdb/view.sql`) with zero ETL or duplicate storage ([Querying guide](docs/querying.md)).
- **One S3 manifest replaces Postgres (formally verified):** A single `CURRENT` file updated with `If-Match` compare-and-swap coordinates commits, per-run Bloom pruning, stateless `--read-only` replicas, retention, and orphan GC — modeled and checked in TLA+ ([`formal/KuraManifestProtocol.tla`](formal/KuraManifestProtocol.tla)), and runnable locally on disk via `--data-dir` with zero Docker or S3 ([Operations guide](docs/operations.md)).
- **Immutable two-tier cache:** Because every `.krun` file has a unique ULID and never changes, cached byte ranges in RAM and local NVMe never go stale — warm queries and container restarts make 0 S3 requests.
- **Built for AI agent debugging, not just web logs:** Native binary OTLP/protobuf + JSON ingest, multi-turn threads, late eval scores/labels on traces, spans, or whole threads (`POST /v1/annotations`), trajectory checks (hidden child tool failures under `ok` roots, tool loops, stuck open runs, trace diffs), saved rules that check every new trace and record verdicts as annotations, live filtered SSE tail (`/v1/tail`), a resumable change feed (`/v1/changes`), paging cursors and seeded samples on search, pattern queries and export, and built-in **MCP** (`POST /mcp` and `--mcp-stdio`) so coding agents can inspect traces directly, with every answer kept under a byte budget and every span given a stable step number ([MCP guide](docs/mcp.md)).

## Where Kura shines — and where it doesn't

| Great fit | Not meant for |
| :--- | :--- |
| **Local agent dev & debugging:** run one binary with `--data-dir ./traces` (zero Docker), open the built-in web explorer, or connect Claude Code / Cursor / Codex over `--mcp-stdio`. | **Multi-billion-span distributed clusters:** every commit rewrites `CURRENT` (~0.8 KB per live run), so a single `--s3-prefix` fits comfortably up to a few hundred million retained spans (estimated; see [Manifest scaling](docs/MANIFEST_SCALING.md)). |
| **Low-ops production agent observability:** one writer + stateless `--read-only` replicas on S3 with NVMe caching, retention & GDPR delete, query guardrails, and Prometheus `/metrics` — no Postgres or ClickHouse cluster to run. | **In-engine LLMs, vector search, or alert routing:** Kura stays a lean storage and query binary. Run external classifiers/evaluators (like [examples/kura_swarm.py](examples/kura_swarm.py)) and write labels back via `POST /v1/annotations`; drive alerts from `/v1/tail`, `/v1/traces/query`, or `/metrics`. |
| **Eval & analytics loops without ETL:** attach scores or labels hours later, slice by them in milliseconds (`POST /v1/search`, `/v1/aggregate`), export JSONL/Parquet eval datasets, or run ad-hoc SQL in DuckDB. | **Mutable in-place span edits:** runs are immutable; re-sending a span with a later `arrival_time_ms` supersedes the old copy, and late metadata attaches as compacted `.kannot` annotations rather than rewriting past spans. |

---

## Benchmarks

The S3 benchmarks use a frozen synthetic AI agent workload (multi-turn threads, 50 KB–5 MB prompts/tool outputs, 4–8h late-arriving eval spans) with **20 ms simulated network RTT**, run on a 4-vCPU Intel Xeon 2.1 GHz / 16 GB cloud VM (VersityGW S3, Postgres 16, DuckDB 2.0.1; Zenith built from `dd0c71a` plus a one-line fix for a temp-directory race in its FTS build, without which compaction fails on this machine). Every query result is verified for exact row, order, and payload SHA-256 parity against DuckDB.

### 1. Head-to-head at 50,000 spans (1.27 GB raw)

![Cold S3 vs. Warm Cache Query Latency](docs/assets/benchmark_latency.svg)

![Storage Footprint and Cold S3 Read Amplification](docs/assets/storage_and_read_amp.svg)

### 2. Scaling to 1,000,000 spans (26.7 GB raw)

At 20× the data (1,000,008 spans, 746 MB on S3), DuckDB's linear prompt search slows to **20–22 seconds** and needs **1.0–2.2 GB RAM** per query. Kura fetches only matching FTS postings (**2.1 ms** warm RAM, **94 ms** NVMe restart, **257 ms** cold S3), prunes runs with per-run Bloom filters (**105–134 ms** cold trace/thread loads), and serves warm NVMe restarts with **0 S3 requests**.

![1 Million Spans Scale Benchmark: Kura vs DuckDB Parquet](docs/assets/scale_1m.svg)

### 3. Complex text search & zero-ETL DuckDB (Bench v2)

On 20,000 realistic 45k-vocabulary agent spans in local `--data-dir` mode (no Docker/S3; 15.79 MB total; measured on an 8-vCPU cloud container, mean of two 5-run medians), `POST /v1/search` is checked against stock DuckDB reading the exact same footer-last `.krun` files with zero ETL. Parity is **8/8 exact on counts *and* on the newest-20 hit IDs and order**, using a token-boundary-aware DuckDB oracle and planted near-miss identifiers (`xrate_limit_exceeded`, `pre.rate_limit_exceeded`, `rate_limit_exceeded_v2`) that a naive substring check would wrongly count.

- **Counts:** token and metadata queries answer in **1.0–2.0 ms** over local HTTP (3–5× faster than in-process DuckDB). `*infix*` and `OR + NOT` take **18–19 ms** (1.5–3.5× faster). Phrase-verified queries take **12–14 ms** and are **slower than DuckDB** here (about 8 ms).
- **Count + newest 20 hits** (what a UI needs): **5.6–6.1 ms** for token and metadata queries and **16–23 ms** for phrase and `*infix*` queries (where the count itself is most of the time) — 2–6× faster than DuckDB (34–89 ms). This path used to take 61–110 ms on the same machine because every hit decompressed whole 8 MiB column pages.

**How hits got fast without hurting storage:** each compacted run now picks its own Parquet page size from a trial encode of its first row group. Small (256 KiB) pages are used only when they cost at most 4% more Parquet bytes (about 2% of the run); search hits then use the Parquet offset index to decompress only the pages that hold hit rows, and decode touched row groups in parallel. Bench v2's high-entropy text takes small pages (+1.1% storage). The Phase 1 dataset, whose prompts repeat long shared context that Zstd can only deduplicate inside one page, fails the trial and keeps 8 MiB pages: its storage is byte-for-byte unchanged (35.59 MB) and its hits still get 5–7× faster (118–152 ms → 17–31 ms) from parallel decoding alone.

![Bench v2 Complex Text Search: Kura POST /v1/search vs DuckDB 2.0.1](docs/assets/complex_search_bench.svg)

### 4. Versus ClickHouse full-text search (Bench v2 + ClickHouse)

`uv run scripts/bench_clickhouse.py --spans 20000` loads the same 20,000 rows (read from Kura's own `.krun` files) into embedded ClickHouse 26.11 (`chdb`): a MergeTree ordered by `(start_time_ms, span_id)` with GA `text` (inverted) indexes on lowercased `prompt`, `completion`, and `tool_io_text`. ClickHouse queries let the index prune with `hasAllTokens(...)` and then verify with the same exact regex/substring as the DuckDB oracle. All three engines agree **exactly** on counts and newest-20 IDs/order.

| Query (5-run median, ms) | Kura count | ClickHouse count | Kura count + top 20 | ClickHouse count + top 20 |
| :--- | ---: | ---: | ---: | ---: |
| Exact identifier `rate_limit_exceeded` | **0.99** | 7.84 | **5.1** | 28.0 |
| Prefix `rate_limit*` | **0.98** | 8.44 | **4.6** | 13.7 |
| Metadata + range + JSON | **1.53** | 9.26 | **4.8** | 19.8 |
| NOT phrase + agent + tier | **1.42** | 18.18 | **5.8** | 16.8 |
| Scoped phrase | 13.08 | **10.76** | **16.1** | 25.7 |
| `*infix*` (no index help for ClickHouse) | 18.22 | **13.67** | **21.8** | 32.7 |
| Boolean OR + NOT | **18.43** | 18.61 | **21.8** | 29.6 |
| Boolean combo (phrase + tier + >24h) | **10.96** | 12.85 | **15.3** | 37.4 |

Storage is similar (Kura 15.79 MB vs ClickHouse 15.00 MB on disk, incl. 2.87 MB of text indexes; same 8-vCPU container as Bench v2). Read it honestly: Kura's sidecar indexes beat in-process ClickHouse on token and metadata **counts** by 6–13×, ClickHouse is still ahead on phrase-verified and `*infix*` counts (up to ~1.3×), and with adaptive pages Kura now also returns the newest 20 rows with text **1.4–5.5× faster** than ClickHouse (it was 2–5× slower before: 63–103 ms vs 15–38 ms on this machine). This comparison is warm, local-disk, single-node ClickHouse; Kura's design targets cold S3 reads with no database to operate, which this table does not measure.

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
| **Storage on S3** (50k / 1M spans) | 35.6 MB / 746 MB | 21.3 MB / 434 MB | 175.2 MB / — | 621.7 MB / — |
| **Cold trace load** (50k / 1M) | **71 ms / 105 ms** | 235 ms / 343 ms | 143 ms / — | 2,974 ms / — |
| **Warm trace load** (50k / 1M) | 15 ms / 36 ms | 69 ms / 121 ms | 129 ms / — | **5.0 ms** / — |
| **Warm keyword search** (50k / 1M) | **1.2 ms / 2.1 ms** | 1,110 ms / 20,482 ms | 1,586 ms / — | 4.6 ms / — |
| **Post-restart NVMe (1M, 0 S3 calls)** | **48–100 ms** | 121–20,482 ms (27 HEADs) | — | — |
| **Concurrent mixed load (16 clients + live OTLP)** | **232 QPS (`p99 257 ms`, 0 err)** | — | — | — |
| **OTLP/protobuf (`gzip`) + `tool_io_text`** | **Yes (57 ms fresh)** | No native ingest | No native ingest | No (HTTP 415) |
| **Extra database needed** | **None (S3 only)** | None | None | Postgres |
| **Fault & `SIGKILL` recovery** | **Pass (3/3, 0 ms gap)** | N/A | N/A | 1s empty-read bug |

---

## How it works

```mermaid
flowchart LR
    Ingest["OTLP/protobuf · OTLP/JSON · Bulk JSON"] --> Wire["Validate & normalize"]
    Wire --> Builder["Pack Parquet + 4 Zstd sidecars"]
    Builder -->|"1. Conditional PUT"| RunObj["S3 or --data-dir: runs/{ulid}.krun<br/>[row_groups | routes | filter | fts_v3 | cols | parquet_footer]"]
    Builder -->|"2. Atomic CAS PUT"| Current["CURRENT manifest<br/>Live runs (a few hundred bytes each)"]
    Current --> View["Lock-free snapshot<br/>(ArcSwap)"]
    RunObj --> Cache["RAM + optional NVMe cache<br/>(CRC32-verified, 0 S3 HEADs)"]
    View --> Query["Kura Queries + POST /v1/search<br/>Trace · Thread · Filter · Complex FTS"]
    Cache --> Query
    RunObj -->|"Zero-ETL Parquet"| DuckDB["DuckDB · PyArrow · Polars<br/>(GET /v1/duckdb/view.sql + Range)"]
```

- **One S3 manifest replaces Postgres (or run locally with `--data-dir`):** A single `CURRENT` file updated with `If-Match` compare-and-swap decides which runs are live. If S3 drops a response mid-commit, Kura reconciles `CURRENT` before touching any uploaded file. Old files stay alive across multi-generation reader pins and a replica deletion grace window.
- **Footer-last Parquet-polyglot format + 4 compact sidecars:** Every `.krun` object puts the standard Parquet footer at the very end (`[row_groups | routes | filter | fts_v3 | cols | parquet_footer]`), so DuckDB, PyArrow, and Polars read live runs directly with zero extra bytes. Kura's own fast paths read `routes` (trace/thread offsets), `filter` (top-K metadata), split-fetch `fts_v3` (downloading only matching Roaring bitmaps), and `cols` (row-aligned metadata + content hashes for `POST /v1/search`, plus the change-feed stamp of every span).
- **Your own numbers are first-class:** compare any numeric custom attribute in search (`attr.retrieval.latency_ms:>500`) and get its average and p50/p95/p99 per group from `POST /v1/aggregate` (`attr_metrics`), with no setup. Name the attributes you query most with `--promote-attr retrieval.latency_ms:f64,customer.id:string` and new runs also store them as typed Parquet columns (read directly by DuckDB as `"attr.retrieval.latency_ms"`) and sidecar numbers (zero Parquet reads for Kura). Older files without the column answer identically from `attributes_json` ([Custom attributes](docs/instrumentation.md#custom-attributes)).
- **Bounded-RAM background compaction + Bloom pruning:** As traces arrive, a background worker merges WAL files in 55k-span batches without rewriting older compacted files. Compact per-run Bloom filters, stored at the end of each run's own `routes` sidecar and cached in RAM once read, let trace and thread queries skip non-matching files without making S3 requests.
- **Each span counted once, however often it is sent:** a span is identified by `(trace_id, span_id)`. A collector re-sending spans in different batches, a late retry, or a span sent once when it starts and again when it ends never doubles a trace view, a cost total or a tool-loop count: the later arrival wins, repeats inside a batch are dropped before writing, compaction drops superseded copies, and copies left in other runs are masked at read time (found from the `routes` and `cols` sidecars alone, so traffic without repeats never reads extra Parquet). The DuckDB views apply the same winner rule.
- **Optional SQL inside Kura, for agents with only an MCP connection:** build with `cargo build --release --features sql` and Kura adds `POST /v1/sql` and the MCP tool `kura_sql`: one read-only `SELECT` (joins, window functions, `HAVING`, computed columns) over `kura_spans`, `kura_traces`, `kura_threads` and `kura_annotations`, run by embedded Apache DataFusion 49.0.2. Every table reads one pinned snapshot through Kura's own storage layer, so rows erased by a GDPR delete never appear, and CI checks the answers against stock DuckDB on the same files. The default build stays small and answers `501` ([why DataFusion, not DuckDB](docs/ARCHITECTURE.md#decision-embedded-sql-is-opt-in-datafusion-issue-14); [dialect and limits](docs/querying.md#run-sql-inside-kura-with-post-v1sql)).
- **Two-tier immutable cache (RAM + optional NVMe):** Because every `.krun` file has a unique ULID name and never changes, cached byte ranges never go stale — warm queries and NVMe restarts make **0 S3 GETs and 0 S3 HEADs**.

- **Formally verified manifest protocol & DST:** Kura's `CURRENT` CAS fencing, lost-response reconciliation, persisted `retired_runs` grace window, multi-generation reader pins, late annotations, GDPR deletes (including the zero-match fencing CAS), and orphan GC are modeled in TLA+ ([`formal/KuraManifestProtocol.tla`](formal/KuraManifestProtocol.tla) — four CI configs, up to **5.39M distinct states each, 0 errors** in `everystate 0.4.2`, each under 4.5 GB so it fits a standard CI runner, plus two larger local configs up to 19.2M distinct states) and cross-checked against real Rust execution via a seeded `FaultyCasStore` deterministic simulation suite and two `everystate conform` traces. CI runs all of it on every PR, and a drift guard (a SHA-256 digest of the manifest code recorded next to the model) fails PRs that change manifest code without re-verifying the model. The re-sync caught two real bugs, fixed in PR #29 (zero-match GDPR delete undone by a delayed PUT) and PR #30 (delayed retiring PUT losing its grace window). See [docs/FORMAL_VERIFICATION.md](docs/FORMAL_VERIFICATION.md).
- **Crash-tested at every storage write:** for seven workloads (ingest, annotate, compact, annotation compaction, content-aware retention, GDPR delete, GC), in S3 mode and `--data-dir` mode, a test kills the writer right after and right before each single write (plus the half-written temp-file states of `--data-dir`), reopens it on what is left, including the stale NVMe cache, and checks that acknowledged writes are all there, acknowledged deletes never come back, nothing is half-applied, and GC then removes every leftover and nothing live (`kura-engine/src/crash_tests.rs`; [details](docs/FORMAL_VERIFICATION.md#crash-after-every-storage-write)).
- **Ordered step patterns over trajectories:** `step_pattern` on `POST /v1/traces/query` finds ordered behaviour inside a trace ("tool failed → same tool retried → submit ok", "same call 3+ times in a row", "submit with no verify before it") with repeats, gaps, back-references and absence rules. It reads only sidecars and runs a non-backtracking matcher that costs at most `steps × states` per trace, checked against a brute-force reference on 36,000 random cases.
- **Common paths and outliers (variants):** `POST /v1/traces/variants` groups traces by the order of their tool calls (or span types or names) and returns each path's share, error rate, median duration, average cost and example trace ids, so a rare path that fails often stands out without anyone guessing it in advance. Rename rules and `A+` repeat collapsing keep the number of paths manageable, and a reference path lists the traces ordered by where they first leave it. It reads only sidecars; tests check it against a reference computed from the full span list and across run layouts.
- **Saved rules checked on every new trace:** any `POST /v1/traces/query` body (ordering with an optional `within_ms` time limit, absence via `no_node`, step patterns, loops, ...) can be saved as a rule (`POST /v1/rules`). The writer judges every trace once it has been idle for 30 s and records `pass` / `violation` as an annotation (`key: rule:<name>`, with the violating step and span id in the comment), so verdicts are searchable (`label.rule:<name>:violation`) and countable in `POST /v1/aggregate`. Late spans trigger a re-check whose verdict replaces the old one, a repeat check writes nothing, rules live in their own `rules/CURRENT` object (the manifest protocol is untouched), and a differential test checks verdicts against an independent reference evaluator ([guide](docs/querying.md#check-every-new-trace-with-saved-rules)).
- **Context-sized MCP answers with stable step numbers:** every MCP tool takes `max_bytes` and never answers with more. A trace of twenty 2 MB prompts comes back as a few spans with each long field cut to 4 KB, a notice giving the exact `kura_get_span_field` call for the rest, and a cursor for the next page; following cursors returns every span exactly once. A compact text format roughly halves the tokens of JSON. Each span gets a 1-based step number (`[S1]`, `[S2]`, ...) that is the same in trace reads, diffs and pattern hits, before and after compaction and on replicas, so an evaluator's finding can name the exact step. Each answer marks its own structure with a random marker that never appears in the trace text, so a prompt containing `[S3]` or a fake notice cannot pass as Kura output.
- **Aligned run diff:** `POST /v1/traces/diff` with `"align": true` lines up a passing and a failing run step by step (longest common subsequence over step signatures) and reports the first real divergence — a missing or extra step, a different tool, a changed status or tool input — plus a compact edit script, with a fixed cost cap for very long traces.
- **Mutation-tested where data can be lost:** `cargo mutants` plants 806 small deliberate bugs (one at a time) in `catalog.rs`, `store.rs`, `local_store.rs` and the ingest, compaction, retention, GDPR delete and GC code of `engine.rs`, and the tests must catch every one that compiles, including bugs that turn a loop into an infinite loop (a time-limited test fails on those within seconds); the 33 that make no observable difference or sit in unreachable code are listed with a reason each in `kura-engine/.cargo/mutants.toml`. A weekly workflow fails on any new uncaught one ([details](docs/FORMAL_VERIFICATION.md#systematic-mutation-testing-cargo-mutants-issue-21)).
- **Fuzzed & differentially tested search:** deterministic stable-toolchain fuzzing of the query parser, OTLP/protobuf, OTLP/JSON, bulk JSON and `Content-Encoding` decoders (no panics, decompression bombs capped); a differential test that checks `POST /v1/search` counts and hit order against an independent in-test reference evaluator of the documented token/phrase/metadata semantics (incl. Unicode lowercasing and near-miss identifiers); a metamorphic test that the same spans give identical answers as many WAL runs or one compacted run; and a stateful model check of random ingest / compact / GDPR-delete sequences (`kura-engine/src/fuzz_tests.rs`, scale with `KURA_FUZZ_ITERS`). Every reader of bytes read back from storage (`.krun` sidecars, the Parquet footer and offset indexes, `.kannot` annotation batches, `CURRENT`, Bloom filters) gets seeded mutation and round-trip tests under a per-thread allocation cap, and a corrupt section in one run fails only the queries that read that run with `CorruptData` (`storage_fuzz_tests.rs`, `storage_isolation_tests.rs`). The hard limits: 1 GiB decompressed per sidecar or `.kannot` object (summed over every zstd frame, enforced while streaming), Parquet schemas at most 64 groups deep, at most 256 MiB of list capacity per footer and per run's offset indexes, and annotation rewrites split into objects of at most 512 MiB so every object Kura publishes stays readable. On top of that, ten coverage-guided libFuzzer targets ([`kura-engine/fuzz/`](kura-engine/fuzz/README.md), `cargo +nightly fuzz run <target>` under AddressSanitizer) cover the same decoders plus MCP JSON-RPC, the aggregate / pattern-query request bodies, admin-token and `Range` header parsing, corrupted `.krun` sidecars served through a real read-only engine, and corrupted `.kannot` / `CURRENT` / Bloom filter metadata; their seeds and minimised crash inputs are replayed by plain `cargo test`.

- **Known scaling limit:** every commit rewrites the whole `CURRENT` manifest, so commit cost grows linearly with the number of live runs. Per-run Bloom filters used to live in `CURRENT` (~9–10 KB per run); since issue #17 they sit at the end of each run's own `.krun` object and a run costs ~0.8 KB of `CURRENT`. On one laptop with 1,403 live runs (1,200 of them holding 3,000 traces each), `CURRENT` dropped from 13.2 MB to 1.1 MB, a 1-span commit from 43–47 ms to 16–19 ms (local `--data-dir`, where ~14–17 ms is the disk-sync floor), and single-writer throughput rose from 23 to 49–60 commits/s. The price: the first trace lookup after a restart waits for the filters of every run whose trace-id range can hold the trace (up to 11–16 ms instead of 2 ms at that size locally when ranges overlap; held in the `--cache-mb` RAM cache after that). That is comfortable to a few hundred million retained spans per `--s3-prefix` (estimated); see [docs/MANIFEST_SCALING.md](docs/MANIFEST_SCALING.md) for measurements and mitigation options.

See [docs/README.md](docs/README.md) for the full user documentation, or jump straight to:

- [Quickstart tutorial](docs/quickstart.md) — build, run locally, ingest OTLP traces, search, and roll up metrics in 5 minutes.
- [Send traces to Kura](docs/instrumentation.md) — OpenTelemetry SDK setup, GenAI/OpenInference attribute mapping, multi-turn threads, and JSON ingest.
- [Query, analyze, and export](docs/querying.md) — `POST /v1/search`, `POST /v1/aggregate`, trajectory pattern queries, SSE `/v1/tail`, annotations, exports, and DuckDB views.
- [Connect coding agents over MCP](docs/mcp.md) — Claude Code, Cursor, Codex (`--mcp-stdio`), and HTTP `POST /mcp`.
- [Operate Kura in production](docs/operations.md) — S3 deployment, `--read-only` replicas, NVMe cache, role-based `ingest` / `read` / `annotate` / `rules` / `admin` tokens with an access log, retention, GDPR delete, and `/metrics`.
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

Before deploying on a bucket, check that it gives Kura what it needs (create-only writes, one winner per conditional-write race, read-after-write, list-after-write); see the [compatibility table](docs/operations.md#object-store-compatibility):

```bash
./target/release/kura check-store --s3-endpoint https://s3.us-east-1.amazonaws.com --s3-bucket kura-traces --s3-prefix prod
```

Send real gzipped OpenTelemetry traces from Python (`opentelemetry-sdk`):

```bash
uv run examples/otel_agent_demo.py --endpoint http://127.0.0.1:8080/v1/traces
```

Move traces into Kitaru as sessions with the importer script [examples/kura_kitaru_importer.py](examples/kura_kitaru_importer.py), from a JSONL export or a filtered live query: see [docs/kitaru-importer.md](docs/kitaru-importer.md). Send Kitaru's scores back as Kura annotations ([examples/kura_kitaru_writeback.py](examples/kura_kitaru_writeback.py)) and turn Kitaru's tool-order checks into Kura saved rules ([examples/kura_kitaru_rules.py](examples/kura_kitaru_rules.py)): see [docs/kitaru-writeback.md](docs/kitaru-writeback.md). Each script needs only a least-privilege token (`KURA_ANNOTATE_TOKEN` for the write-back, `KURA_RULES_TOKEN` for rules), and neither token can delete traces.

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

# The same kind of question inside Kura, no DuckDB needed (`--features sql` builds; MCP: kura_sql):
curl -s http://127.0.0.1:8080/v1/sql \
  -H 'content-type: application/json' \
  -d '{"sql": "SELECT agent, count(*) AS errors FROM kura_spans WHERE status = '"'"'error'"'"' GROUP BY agent HAVING count(*) > 5 ORDER BY errors DESC"}'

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
