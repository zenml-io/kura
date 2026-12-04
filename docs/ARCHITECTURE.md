# Kura Phase 2 Architecture — Synthesized Design (`Parquet + Split Sidecars + S3 CAS Manifest`)

## Problem

Kura stores AI agent traces on S3-compatible object storage and serves four primary read patterns plus live OTLP ingest:

1. Load a full trace tree by `trace_id` including 4–8h late-arriving annotations and exact wide payloads (`prompt`, `completion`, `tool_io_text`).
2. Filter recent spans by `(agent, status, start_time_ms range)` and return the top-K newest without touching wide payloads.
3. Exact substring full-text search (`contains(lower(field), needle)`) across `prompt`, `completion`, and `tool_io_text` grouped by `agent`.
4. Reconstruct a full multi-turn conversation thread across multiple traces sharing `thread_id`.
5. Ingest live OTLP traces (both binary protobuf and JSON, mapping `tool_io_text` and GenAI attributes) with sub-80 ms freshness and survive dropped S3 `PUT`s and writer `SIGKILL` crashes.

Phase 1 baselines (50,016 spans, 1.27 GB raw payloads, 20 ms simulated S3 RTT) showed why neither existing engine clears the bar unmodified:

- **Zenith (`Polarityinc/zenith`)** delivers 1.7–10.1 ms warm queries and 3.8–4.2 ms FTS, but downloads the entire **633.7 MB** segment on every cold query (`2.0–2.3 s` for 9 spans), inflates storage **30.5x** over Zstd Parquet, drops OTLP/protobuf and `tool_io_text`, requires external Postgres, and exhibits a **1-second silent-empty-read bug** after every compaction because `SegmentListCache` (1s TTL) is not invalidated when Postgres marks WAL objects consumed.
- **DuckDB over S3 Parquet/Vortex** achieves **20.8 MB** Zstd storage and **1.06 MB** cold trace loads, but lacks an inverted FTS index (222–912 ms linear scans scaling to seconds at 1M spans), pays per-file `HEAD` RTTs even when warm (48–61 ms floor), and has no native OTLP ingest or compactor.

## Usage (caller's view)

One Rust binary (`kura`) pointed at an S3 bucket and prefix (no Postgres required). Every route except `/`, `/v1/healthz`, and `/v1/readyz` needs a bearer token with the right role (`ingest`, `read`, `annotate`, `rules`, or `admin`) whenever Kura listens off loopback or has tokens configured; `kura-engine/src/auth.rs` holds the route-to-role table and `access_log.rs` the per-request access log:

```text
POST /v1/traces                 OTLP/protobuf (gzip/zstd, returns ExportTraceServiceResponse) or OTLP/JSON → 200 after durable S3 commit
POST /v1/ingest                 Canonical JSON span batch (supports gzip/zstd) → 200 only after durable S3 commit
POST /v1/compact                Compacts live WAL runs + annotation batches; returns after swap is visible (optional --admin-token)
POST /v1/admin/gc               Runs retention expiry + fenced orphan GC over runs/ and annotations/ (optional --admin-token)
POST /v1/admin/retention        Content-aware retention (optional keep_errors / keep_annotated; requires admin auth off loopback)
POST /v1/admin/delete           Targeted GDPR/PII erasure by trace_id, thread_id, or attr_path+attr_value (AND semantics; immediate revocation + cache purge)
POST /v1/search                 Complex text + metadata + score search (AND/OR/NOT, "phrases", prefix*, *infix*, field:, duration:>30s, attr.x:y, score.x:<0.5, label.k:v)
POST /v1/aggregate              Sidecar-only grouped & time-bucketed analytics (grain=spans|traces|threads, bucket, group_by incl. attr.* and label.*, p50/p95/p99, error_rate, cost/tokens, avg_scores; auth off loopback)
GET  /v1/tail?q=...             Live Server-Sent Events (SSE) tail of newly committed spans filtered by any /v1/search expression (`span` + `gap` + keepalive; auth-protected off loopback)
GET  /v1/changes?after=...      Resumable change feed of committed spans in (feed_ms, trace_id, span_id) order up to the CURRENT.feed_safe_ms horizon (`settled_for_ms` for whole traces)
POST /v1/traces/query           Zero-Parquet tree/trajectory queries (root/child predicates, open/idle_for_ms, tool_count, min_depth, min_handoff_depth, sequence, step_pattern, ordering incl. within_ms, min_repeat_tool_loop, stuck_agent, min_total_cost_usd, score_filter)
POST /v1/threads/query          Zero-Parquet session frustration & thread-annotation queries (min_repeated_prompts across turns, ended_after_error, min_traces, score_filter)
POST /v1/traces/diff            Step-by-step trajectory diff (first divergence step, tool additions/removals, latency/token/cost deltas; `align: true` adds an LCS step alignment with divergence kind and edit script)
POST /v1/traces/variants        Zero-payload variant analysis: groups traces by step order (tool names, span types or names; rename rules, `A+` repeat collapsing) with share, error rate, median duration, average cost, example trace ids, and deviations from a reference path
GET|POST /v1/annotations        List (?trace_id=&thread_id=&key=) or append late evaluator scores/labels/comments on traces, spans, or threads (stored in immutable compacted .kannot objects; auth off loopback)
GET|HEAD /v1/annotations.parquet Cached Zstd Parquet snapshot of effective live annotations with strong ETag + If-Match/Range support for DuckDB's `kura_annotations` view (auth off loopback)
POST /v1/export                 Export matching traces as ULID-string JSONL or Parquet eval datasets (bounded spans & bytes; auth off loopback)
GET|POST /v1/rules (+ /{name}, /dry-run, /{name}/backfill)  Saved rules: stored trace/thread pattern queries kept in `rules/CURRENT` (own ETag CAS, never in the manifest); the writer judges every settled trace from the change feed and writes `rule:<name>` pass/violation annotations (progress in `rules/STATE`)
POST /mcp                       Built-in MCP JSON-RPC 2.0 server (18 byte-budgeted tools, 19 with `kura_sql` in `--features sql` builds, including `kura_aggregate`, `kura_changes`, `kura_trace_variants`, `kura_get_span_field` and the saved-rule tools; also available via `--mcp-stdio`)
GET  /v1/threads                Recent threads list (sidecar-only, zero Parquet reads; supports ?limit=&agent=&status=)
GET  /v1/traces/{trace_id}      NDJSON stream of spans (accepts ULID or 32-char OTel hex; ?detail=true for all 22 columns)
GET  /v1/threads/{thread_id}    NDJSON stream of thread spans ordered (turn_index, start_time_ms, span_id; ?detail=true)
POST /v1/spans/filter           {"agent","status","window_start_ms","window_end_ms","top_k"} → narrow MetadataRow[]
GET  /v1/search/count-by-agent?q=errwatchdogx → [{"agent","match_count"}]
GET  /v1/search/spans?q=...&limit=50          → {"total_matches","by_agent","hits":[...]} with centered text snippets
GET  /v1/runs                   JSON list of live runs in CURRENT (with http_path, s3_uri, local_path)
GET  /v1/runs/{id}.parquet      Cached HTTP Range endpoint (206 Partial Content / HEAD) for DuckDB & Polars
GET  /v1/duckdb/view.sql        Ready-to-run DuckDB CREATE OR REPLACE VIEW SQL for `kura_spans`, `kura_traces`, `kura_threads` (plus `kura_annotations` when `?source=http`) over live CURRENT runs (?source=http|s3|local)
POST /v1/sql                    One read-only SQL SELECT over `kura_spans`, `kura_traces`, `kura_threads`, `kura_annotations` (embedded DataFusion; only in builds with `--features sql`, otherwise 501; also MCP `kura_sql`)
GET  /                          Zero-dependency embedded debug explorer UI
GET  /metrics                   Prometheus text exposition metrics
GET  /v1/readyz | /v1/stats     Readiness probe (503 if fenced out) and live storage/cache/manifest stats
```

Rust library API (`kura_engine`):

```rust
let kura = Kura::open(cfg).await?;                              // recovers & fences CURRENT on S3
let batch = kura_engine::decode_otlp_protobuf(&bytes)?;         // boundary validation
let receipt = kura.ingest(batch).await?;                        // durable on S3 + visible immediately

let trace = kura.query_trace(trace_id).await?;                  // pinned snapshot, exact oracle order
let top = kura.query_filter(&filter).await?;                    // zero wide-column bytes read
let counts = kura.query_fts_count_by_agent("errwatchdogx").await?;
let thread = kura.query_thread(&thread_id).await?;
let report = kura.compact_all().await?;                         // atomic CURRENT CAS + ArcSwap swap
```

## Shape

1. **One authoritative S3 manifest (`CURRENT`) with `If-Match` CAS (zero Postgres, zero visibility gap):**
   - `CURRENT` holds the generation counter, a random fencing nonce, the complete list of live immutable runs (`RunRef`), and a bounded ring of recent idempotency receipts (capped at 1,000).
   - Every WAL commit and every compaction updates `CURRENT` atomically via S3 `If-Match: <etag>` (tested on VersityGW, `S3Proxy` and `LocalCasStore`; see the [compatibility table](operations.md#object-store-compatibility) and [storage answers](#decision-storage-answers-and-409-conflict-issue-22)), then installs the new `Arc<Manifest>` via `ArcSwap` before returning HTTP 200.
   - Queries clone one `Arc<Manifest>` at entry and read only the immutable runs in that snapshot. Compaction atomically swaps out exactly the compacted input run IDs while carrying forward any WAL runs appended concurrently. There is no second catalog store and no TTL cache that can hide committed rows.
2. **Unified packed immutable Parquet-polyglot run format (same reader for WAL and compacted runs):**
   - Each run is a single immutable object (`runs/{run_id}.krun`) laid out **footer-last**: `[parquet_row_groups | routes | filter | fts_v3 | cols | parquet_footer]`. Placing the Parquet footer at the very end makes every `.krun` a 100% valid standard Parquet file readable directly by DuckDB, PyArrow, Polars, and Athena with zero extra bytes, while every row group stays at its exact original byte offset from byte 0:
     - **`parquet`**: Apache Parquet (Zstd compression, sorted by **thread-major `row_order_key = (thread_id, turn_index, trace_id, start_time_ms, span_id)`**, 2,048-row / 32 MiB raw row-group cap, Parquet offset indexes, and a per-run adaptive data-page size: 8 MiB by default, 256 KiB when a trial encode of the run's first row group shows small pages cost at most 4% more Parquet bytes — see `pagesize.rs`). Sorting by thread keeps both an entire trace AND an entire multi-turn thread inside a single contiguous row group (~0.5–1.0 MB cold read) while preserving Parquet's Zstd footprint (18.7 MB at 50k spans). Pages stay large on purpose: Zstd compresses each page independently, and agent prompts repeat long shared context across spans, so 512 KiB pages grew Parquet 2.8× on the Phase 1 dataset; that dataset fails the trial and keeps 8 MiB pages, while high-entropy text (Bench v2) takes small pages for +1.1% storage so search hits decompress only the pages holding hit rows (`hits.rs`).
     - **`routes`** (`KRRT` v2, Zstd-compressed): sorted `trace_id -> row_range`, sorted `thread_id -> row_range`, per-thread summaries, exact byte range of every Parquet row group in the object, and the raw Parquet footer. Since issue #17 the extent ends with the run's **Bloom frame** (trace and thread Bloom filters in a zstd skippable frame, so `routes` decoding skips it); see the decision below. A cold trace or thread lookup in one matching run and row group reads only `routes` (~50 KB) + that 1 matching Parquet row group (~0.5–1.0 MB) = **2 S3 GETs**, with zero hidden startup preloading. Phrase verification additionally loads the run's Parquet offset index (a few KB, fetched concurrently with the first column window and cached per run) so it can skip data pages that hold no candidate rows.
     - **`filter`** (Zstd-compressed): covering metadata index grouped by `(agent, status)` sorted by `(start_time_ms DESC, span_id ASC)` with per-group `(min_start_ms, max_start_ms)` summaries. Cold Query (b) reads only the tiny `filter` extent (**1 S3 GET, ~25–45 ms, 0 wide bytes**).
     - **`fts`** (`KRFT` v3 split-fetch): `[dict_zstd | postings_blob]`. One sorted `fst::Map` keyed by `[field_byte][term]` (`p` prompt, `c` completion, `t` tool, `a` JSON `path=value`) storing lowercase alphanumeric tokens + compound identifiers (`rate_limit_exceeded`, `claude-opus-4-6`), pointing to exact `(offset, len)` ranges inside `postings_blob`. Cold queries download only the compact dictionary plus the matching Roaring bitmaps!
     - **`cols`** (`KRCL` v3, Zstd-compressed; v3 is the v2 body followed by a delta-encoded change-feed stamp column, and v1/v2 stay readable; runs written with `--promote-attr` use v4 = `[magic | u32 v2_len | v2 body | u32 feed_len | feed | promoted block]`, where the promoted block lists the run's promoted attributes and holds per-row JSON numbers for the `f64`/`i64` ones, see `promoted_attrs.rs`): row-aligned narrow metadata (`agent`, `status`, `model`, `provider`, `tool_name`, `span_type`, `name`, `start_time_ms`, `duration_ms`, tokens, `cost_usd`, `tool_io_hash`, `prompt_hash`, plus `span_hash`, `parent_hash`, and `turn_index`) for zero-Parquet combined search (`POST /v1/search`) and tree/loop/session queries (`POST /v1/traces/query`, `/v1/threads/query`, `/v1/traces/variants`).
    - **Immutable `.kannot` annotation logs (`annotations/{ulid}.kannot`):** Late evaluator scores, labels, and comments (targeting a trace, span, or whole `thread_id`) live outside `.krun` Parquet files, referenced in `CURRENT` (v2 manifest) and automatically compacted with latest-wins deduplication so 100k+ score writes keep `CURRENT` O(1). Raw trace-only batches stay v1 (`KRAN\x00\x01\x00\x00`) and thread-targeted raw batches use v2 (`KRAN\x00\x02\x00\x00`). "Latest" is commit order, not the writer clock: `publish_annotations` records the committing `CURRENT` generation in the batch's `AnnotationRunRef.commit_gen`, each item's position is `(commit_gen, batch_index)`, and compaction/GDPR rewrites write `KRAN\x00\x03\x00\x00` objects that store every record's position explicitly (`annotation_order.rs`), so winners never change across merges or failovers (upgrade readers/replicas before upgraded writers emit v3 compacted objects).
   - **Read-query concurrency & timeout guardrails:** All heavy read/search/aggregate/export/pattern queries run behind a bounded `query_sem` (`--max-concurrent-queries`, default `8`, returning `429 Too Many Requests` + `Retry-After: 1` when saturated) and a cooperative deadline (`--query-timeout-secs`, default `30`, returning `504 Gateway Timeout` and cancelling aggregate scan loops), isolated from `/v1/tail` and cached `/v1/annotations.parquet` Range reads.
3. **Immutable byte-bounded RAM (+ optional NVMe) range cache:**
   - `RunIo` caches `(object_key, offset, len)` byte slices in a byte-weighted `moka` cache. Because object keys are immutable ULIDs, **warm queries issue 0 S3 GETs and 0 S3 HEADs** (eliminating DuckDB's 48–61 ms `HEAD` floor).
   - Freshly committed WAL objects are admitted write-through into the local cache on commit, so OTLP freshness read-back hits RAM with 0 S3 GETs.
4. **Thin boundary decoding (`wire.rs`):**
   - Native OTLP/protobuf (`opentelemetry-proto` + `prost`) and OTLP/JSON share one canonical `ATTRIBUTE_MAP` (explicitly extracting `tool_io_text`, `gen_ai.*`, `user.id`, `session.id`, and free-form `status` strings including `"timeout"`). Wire types never cross into storage or query modules (`per boundary-discipline`).

## Synthesis decision

Three multi-model candidates were produced independently in `.data/arena-phase2/` and scored blindly by an independent read-only cross-judge (`Claude Sonnet 5.5`) against our 6-criterion rubric and `design-red-flags.md`:

- **Candidate 2 (`GPT-6.2 Sol` — Parquet Zstd + split sidecars + single S3 `CURRENT` CAS manifest): 24/30 — CHOSEN BASE.** Won on durability/commit semantics (5/5 — eliminates Postgres, the 1s post-compaction visibility gap, and C1/C3 crash-ghost/restart-loss bugs), honest cold reads (no hidden startup directory preloading), and proven Parquet Zstd storage footprint.
- **Candidate 1 (`Claude Opus 5.5` — Hardened Zenith `KSEG` format): 21/30 — SOURCE OF 3 GRAFTS.** Provided three high-leverage improvements: (1) thread-major sort key `(thread_id, turn_index, trace_id, start_time_ms, span_id)` (measured by the cross-judge to cut thread reads from 2–3 row groups down to 1), (2) `object_store` explicit conditional-PUT config + `PutOutcome` + `opentelemetry-proto` single `ATTRIBUTE_MAP` + write-through WAL caching, (3) splitting `routes` from `filter`/`fts` so trace lookups never fetch unrelated metadata. Rejected its custom `KSEG` binary format, L0-floor protocol (had a folded-L0 replay bug), startup preloading, and restricted `SpanStatus` enum.
- **Candidate 3 (`Grok 4.7` — Spine & Capsule with FastCDC): 13/30 — REJECTED.** Rejected due to multi-restart epoch data loss, ghost rows on dropped marker responses, `span_id`-only dedup collisions, monolithic full-corpus rewrites on compaction, and token-only FTS without substring fallback.
- **Cleaned up within Candidate 2 before coding:** dropped the shallow `Projection`/`GroupRows<P>` phantom layer, eliminated duplicate `GroupLayout`/`RowGroup` structs, fixed the `model -> query` dependency cycle, kept `RunIo` internals private, and capped `CURRENT` batch receipts at 1,000.

## Tradeoffs accepted

- We accept a single active writer process per S3 prefix (fenced on startup via `CURRENT` CAS) in exchange for zero Postgres dependency, instant snapshot visibility, and zero warm S3 `HEAD`s.
- We accept two serial S3 PUTs on live ingest (`PUT runs/{id}.krun` + `If-Match` CAS on `CURRENT`, ~45–60 ms at 20 ms RTT) in exchange for strict crash atomicity and zero ghost rows on ambiguous failures.
- We accept a small amount of narrow-column duplication in the `filter` sidecar (~0.5 MB on 50k spans) in exchange for 1-GET cold metadata filtering with zero wide-column reads.
- We accept typed query endpoints as the fast path rather than a full SQL parser in exchange for fixed, predictable S3 fetch plans (1–2 GETs cold, 0 warm) and a small, auditable codebase. Arbitrary SQL exists only as an opt-in build (`--features sql`, see the decision below) and never replaces the typed endpoints.

## Decision: embedded SQL is opt-in DataFusion (issue #14)

**Problem.** An agent that only has an MCP connection could not run joins, window functions, `HAVING`, computed expressions or cohort comparisons. The typed endpoints (`/v1/aggregate`, `/v1/search`, pattern queries) cover the common questions but not these. DuckDB over `GET /v1/duckdb/view.sql` covers them too, but only for a client that can run DuckDB itself.

**Decision.** Kura embeds Apache DataFusion 49.0.2 behind a Cargo feature that is off by default: `cargo build --release --features sql`. That build adds `POST /v1/sql` and the MCP tool `kura_sql`. A default build still has the route (so the auth route table, role policy and test matrix are identical) but answers `501 Not Implemented` and does not list `kura_sql`. The typed endpoints stay the fast path.

Three options were measured in the spike (100,000 spans, macOS arm64; full numbers in the issue):

| | Embedded DataFusion 49.0.2 (chosen) | Embedded DuckDB 2.0.1 | No embedded SQL |
|---|---|---|---|
| Binary size | 17.6 MB -> 61.6 MB, only in `sql` builds | 17.6 MB -> 66.0 MB | 17.6 MB |
| Arrow fit | Needs arrow/parquet 55.2 and object_store 0.12, exactly what Kura already uses: `cargo tree -d --features sql` shows no second copy | Brings a second Arrow stack (60.2 next to Kura's 55.2) | n/a |
| S3 mode | Reads through Kura's own `RunIo`, so S3 and `--data-dir` work the same | Its S3 reader cannot be built statically from the published crate; it would download `httpfs` at run time or need a vendored C++ build | n/a |
| Deleted rows | Can only read files Kura hands it | Read 200,000 rows on a 100,000-span store: `read_parquet('<data-dir>/runs/*.krun')` also saw retired runs still in their deletion grace, which can hold rows `POST /v1/admin/delete` removed | n/a |
| Build CPU | about 2.7x, only in `sql` builds | about 3.7x | none |

**Why not DuckDB.** Each of these is a blocker on its own: no static S3 reader, two Arrow copies, and a sandbox that must be configured exactly right on every connection to keep erased rows unreachable, while S3 reads would bypass `RunIo` and its revocation checks.

**Why not "no embedded SQL".** It costs nothing and stays a sound answer for deployments that do not need it, which is why the feature is opt-in. But MCP-only agents would have no SQL at all.

**How the SQL build keeps Kura's guarantees** (`sql.rs`, `sql_guard.rs`, `sql_views.rs`, `sql_store.rs`, `sql_cancel.rs`):

- **One snapshot per query.** A query pins one `Manifest` when it starts and every table reads only that snapshot, so `kura_spans` and `kura_annotations` always come from the same generation (the external DuckDB view cannot promise this for `kura_annotations`). Holding the snapshot keeps its runs safe from GC until the query ends.
- **Kura does every storage read.** DataFusion's only object store is a read-only store over `RunIo` that knows exactly the snapshot's live runs (`runs/<id>.krun`). Every other key is "not found", writes and deletes are refused, and a run revoked by a GDPR erasure after the query started is refused on its next read. DataFusion's default registry (which maps `file://` to the local disk) is replaced, URL tables stay off, and there is no spill directory.
- **Same rows as the native reads.** `kura_spans` skips losing copies of repeated spans at the Parquet scan, using the exact `dedup::superseded` masks every native read path subtracts. Promoted `attr.<path>` columns fall back to `attributes_json` with the same lookup function promotion uses. `kura_annotations` is the snapshot's `effective_annotations`, with the schema of `/v1/annotations.parquet`. CI checks every query in `tests/test_sql_duckdb_parity.py` against stock DuckDB over the same files.
- **Read-only, one statement.** The text is parsed before planning; anything but one `SELECT` (`INSERT`, `DROP`, `COPY`, `SET`, `EXPLAIN`, `SELECT ... INTO`, bare `VALUES`, file paths, `read_parquet(...)`, a second statement) is a `400`. Planning then runs with DDL, DML and statements disabled as a second lock.
- **No stack overflow.** `1 + 1 + ... + 1` with 32,000 terms used to crash the process: the parser builds it in a loop, but the tree is as deep as the chain, and everything after (checking, planning, evaluating, freeing) recurses one frame per level. The guard tokenizes first (at most 4,096 tokens), then measures operator chains (256) and `UNION` chains (128) with explicit stacks before anything recurses into them; the `kura-sql` threads have 16 MiB stacks, and DataFusion's `recursive_protection` grows the planner's stack on demand.
- **Value builders are capped** (`sql_limits.rs`). The memory pool only counts what sorts, joins and aggregates reserve, never a scalar function's output, so `repeat('x', 100000000)` built a 100 MB string under a 16 MiB limit. Each session wraps `repeat`, `lpad`, `rpad`, `range`, `generate_series`, `array_repeat` and `array_resize` so the result size is worked out from the arguments before the call: 1 MiB / 10,000 elements per value, `--sql-memory-limit-mb / 16` per batch, at most 16 calls per query.
- **Erasure checked before answering.** Right before a page is returned, Kura reads the current manifest again: if a run the snapshot read is now revoked, or (only when the query scanned `kura_annotations`, which loads lazily) an annotation object it read was replaced, the answer is a `503` "retry". Both facts live in the manifest, so this also works on replicas; an annotation compaction during an annotation query costs one retry.
- **Bounded.** `--max-concurrent-queries` (`429`) and `--query-timeout-secs` (`504`) apply as for every read; a per-query memory pool (`--sql-memory-limit-mb`, default 256) turns a runaway join into an error instead of an out-of-memory kill; pages hold at most 1,000 rows and the whole JSON answer at most 8 MiB (MCP: `max_bytes`, never more than 8 MiB); a query's concurrency slot is freed only when its worker task ends, not when the caller's timeout fires. Queries run on their own thread pool (at most 8 threads), so a heavy query cannot take the threads HTTP and ingest need, and every plan node checks the deadline before each batch, so a timed-out query stops within one batch of work.

**Dialect.** DataFusion parses with its DuckDB dialect, so `count(*) FILTER (WHERE ...)`, `ILIKE`, `NULLS FIRST` and most common SQL run unchanged. Not available: `arg_min` / `any_value` (use `first_value(x ORDER BY y)`; Kura's own DuckDB views use `arg_min(x, (start_time_ms, span_id))` so both engines pick the same row on ties), `QUALIFY` (filter a window function in a subquery), `epoch_ms`, `regexp_matches`, DuckDB's JSON functions (Kura adds `kura_attr_f64 / _i64 / _bool / _str(attributes_json, 'path')`), and file or URL table functions.

**What we accept.** A SQL dialect close to DuckDB's, not identical. Staying on DataFusion 49.x until Kura moves arrow and parquet past 55 (49.x is the last line on arrow 55). A bigger, slower build for the people who opt in. Cold SQL queries send more storage requests than the typed endpoints (DataFusion reads each footer itself; it has no metadata cache in 49), which is one more reason the typed endpoints stay the fast path. Possible follow-ups: a `RunIo`-backed `ParquetFileReaderFactory` that serves footers from the `routes` sidecar, and the `datafusion-functions-json` crate.

## Decision: storage answers and `409 Conflict` (issue #22)

**Problem.** Kura's safety rests on conditional writes to `CURRENT`. The code and the TLA+ model assumed a conditional PUT gets one of two answers: stored, or `412 Precondition Failed`. Real stores have a third: `409 Conflict`, meaning "I refused this request without writing it, retry". AWS S3 is reported to send it when two conditional writes on one key race; Cloudflare R2 is reported to send it for a locked bucket. object_store 0.12.5 (the S3 client Kura uses) makes this worse in two ways, both pinned by tests against a real HTTP server in `cas_conflict_tests.rs`:

- On `If-Match`, it retries a `409` itself (`S3Config::max_retries` times) and then reports it as `Error::AlreadyExists`. Before #22 Kura turned that into a generic storage error, so a single racing write could fail an ingest with `503`.
- On `If-None-Match: *` it reports **both** `409` and `412` as `Error::AlreadyExists`. Before #22 Kura read every `AlreadyExists` as "the object is already there", so an immutable run upload that a locked bucket refused counted as uploaded, and the next `CURRENT` commit could publish a run that does not exist.

**Decision.** `store.rs` splits the answer into two types. `PutOutcome` is the answer to ONE request: `Stored`, `PreconditionFailed` or `ConflictRetry` (`try_put_if_match` maps `AlreadyExists` to `ConflictRetry`; `try_put_if_absent` does so only through `is_http_conflict`: no inner `Precondition` / `NotModified` in the error chain, and one error in the chain whose text starts with `Server returned non-2xx status code: 409 Conflict:`, so a `412` whose body quotes that phrase stays a `412`). `RunIo::put_if_match` and `put_if_absent`, which every caller uses, re-send the same request while it answers `409`: up to `CONFLICT_ATTEMPTS` = 4 requests, sleeping 20, 40 and 80 ms plus up to the same again of random jitter. They return `CasOutcome` (`Stored` or `PreconditionFailed` only), so no caller can forget the third answer; a `409` on every attempt becomes `KuraError::StorageUnavailable`. Re-sending is safe because the request is identical: at most one request can match an ETag, so if `CURRENT` moved in the meantime (another writer, or our own earlier request) the re-sent one gets `412` and the caller reconciles as before. `kura_s3_put_conflicts_total` counts each `409` Kura's loop sees. On `If-Match` that is after object_store's own retries: each of Kura's 4 attempts is up to `1 + S3Config::max_retries` requests, so a persistent `409` costs `CONFLICT_ATTEMPTS * (1 + max_retries)` requests (12 at the server default of 2) and one metric count per attempt, not per request.

**Every answer, every caller.** "Reconcile" means `Catalog::reconcile_current`: GET `CURRENT`, compare the fence nonce FIRST (another owner means fenced, never adopt its ETag), then check whether our change is present.

| Answer | What `RunIo` returns | `CURRENT` callers (`publish_wal`, `publish_compaction`, `publish_annotations`, `replace_runs_and_annotations`, `expire_runs_older_than`, `fencing_cas` for GC and the zero-match GDPR delete) |
| :--- | :--- | :--- |
| Stored | `CasOutcome::Stored { etag }` | Adopt the new manifest and ETag; success. |
| `412` (or `404` on `If-Match`) | `CasOutcome::PreconditionFailed` | Reconcile. Our change present: success. Same owner, newer ETag: adopt and retry (2 attempts). Another owner: the writer marks itself fenced and deletes nothing; a change that landed before the takeover is still reported as committed (except by `fencing_cas`, which returns an error), otherwise the call fails (`publish_wal` with `Uncertain`). Unchanged at our ETag: `ManifestConflict` error. |
| `409`, then a later attempt is stored or gets `412` | as that later answer | As the row above. The refused requests changed nothing. |
| `409` on all 4 attempts | `StorageUnavailable` error | The ambiguous arm below. Usually nothing reached the store and reconcile finds `CURRENT` unchanged (error, the writer stays owner) unless someone else moved it (fenced, or adopt and retry). It is not treated as "certainly not written": one of object_store's internal retries inside an attempt may have got an ambiguous `5xx` or timeout before the final `409`, and that earlier request may have landed. Reconcile then finds our change and reports success. |
| Timeout, lost response, `5xx`, `401`/`403` | `StorageUnavailable` error | Ambiguous arm: reconcile. Our change present: success. Same owner moved on: adopt and retry. Another owner: fenced. Unchanged or GET failed: return the error, and `publish_wal` reports `Uncertain` so the WAL object is kept (a delayed PUT may still land) and a retry with the same `batch_id` is answered from the receipt; `fencing_cas` never reports the fence as done. |

Other callers:

| Caller | Stored | `412` | Error (incl. `409` on every attempt) |
| :--- | :--- | :--- | :--- |
| `Catalog::open_with_clock` (create or take over `CURRENT`) | Open succeeds. | Re-read `CURRENT` and try again (4 attempts). | GET `CURRENT`: our new nonce there means the takeover landed; otherwise the open fails and nobody is fenced. |
| `Catalog::finish_feed` (data-only `feed_safe_ms` CAS) | Horizon raised. | Reconcile; adopt same-owner state and retry once; otherwise give up. | Give up; the next WAL publish raises the horizon. |
| `Kura::edit_rules` (`rules/CURRENT`) | Rule change saved. | Reload and retry (8 attempts), never while fenced. | Error to the caller; nothing saved. |
| `RuleWatcher` (`rules/STATE`) | Position saved. | Fenced: stop. Otherwise read the stored position and keep the newer one. | The tick fails and the next tick retries. |
| Immutable uploads (`runs/*.krun`, `annotations/*.kannot`, `put_if_absent`) | Uploaded. | Already there (ULID keys are unique; a retry of our own upload). | The ingest, compaction, annotation batch, delete or rewrite fails before anything is published. |

The TLA+ model has the new answer too: `WalPutConflict`, `RwPutConflict`, `ZmPutConflict`, `GcPutConflict` and `CompactPutFailed` are "every attempt got 409" steps (see [FORMAL_VERIFICATION.md](FORMAL_VERIFICATION.md#conflict-retry-answers-issue-22)); a `409` that a later attempt gets past needs no step of its own, because re-sending the same conditional PUT later is exactly a CAS step taken later.

**What we accept.** A locked bucket fails each write instead of waiting for it to unlock; the client retries. On `If-None-Match: *` that takes 4 requests and under 0.3 s of sleep; on `If-Match` it takes `4 * (1 + max_retries)` requests, 0.94 to 1.48 s of sleep at the default `max_retries` 2 (roughly 1.5 to 2.7 s in total). Telling `409` from `412` on `If-None-Match` depends on object_store's error types and text, which is pinned by a test against a real HTTP server, so an object_store upgrade that changes it fails CI instead of silently reverting to the old behaviour.

**Checking a store before deploying.** `kura check-store` (`check_store.rs`) runs the same `RunIo` methods against a real bucket: create-only, a many-writer `If-Match` race followed by a stale-ETag PUT that must get `412`, a many-writer `If-None-Match: *` create race followed by a quiet re-create that must get `412`, read-after-write, list-after-write, and a cleanup that deletes exactly its own probe keys and fails without `DeleteObject`. See [operations.md](operations.md#verify-your-object-store-kura-check-store).

## Decision: Bloom filters live in each run's `routes` extent, not in `CURRENT` (issue #17)

**Problem.** Every commit rewrites the whole `CURRENT` manifest, and every replica downloads it again when it changes. Each `RunRef` used to carry the run's two Bloom filters as base64 (~10 KB per run at 3,000 traces per run, up to ~65 KB for a full run), so `CURRENT` and the cost of every commit grew with the amount of retained data.

**Decision.** `build_run` appends a *Bloom frame* to the end of the run's `routes` extent: `magic | length | "KRBL" v1 | (num_hashes, len, bits) for the trace filter, then the thread filter | checksum`, where the checksum is `blake3(len(run_id) | run_id | payload)[..8]`, wrapped in a zstd skippable frame (`bloom.rs`). `RunRef` keeps only `routes_bloom_len` (the frame's length); `trace_bloom` / `thread_bloom` are omitted for new runs and kept for runs written before #17.

- **No new object.** The frame is part of the immutable `.krun` that `CURRENT` already references, so retirement, orphan GC, GDPR revocation and the TLA+ model are unchanged (`formal/KuraManifestProtocol.tla` notes the frame read happens under the same reader pin as every other sidecar read).
- **Old readers are unaffected.** zstd decoders skip skippable frames, so any binary decoding `routes` gets the same payload. Older binaries also ignore the unknown `routes_bloom_len` and, finding no inline filters, treat the run as "may contain" (correct, unpruned).
- **Loading.** `RunRef::may_contain_trace` / `may_contain_thread` answer from `CURRENT` alone (the `[min..max]` id bounds and any inline filter). A caller first narrows the runs of the snapshot it holds with those checks, then calls `bloom_load::load_blooms` on only those runs and prunes with the `QueryBlooms` it returns, which lives for that query only. Each run that needs its frame gets one range read (64 at a time) through `RunIo::get_decoded_shared`: concurrent callers for one run share one read (single flight), and the decoded frame goes into `RunIo`'s decoded cache, bounded by `--cache-mb` and keyed by `(object key, byte range, type)`, with its exact size as weight. Nothing is stored on `RunRef`, so a `Manifest` never pins decoded filters, and a replica that installs a new `CURRENT` keeps the cached frames of runs it still lists. A frame is copied (never sliced) out of a locally cached `routes` extent when possible, and uploads of new runs put their frame bytes in RAM. `Kura::spawn_bloom_prefetch` (started by `main`, stopped by `shutdown()`) loads every frame in rounds of 64 runs, re-pinning the newest snapshot each round. Callers: trace / thread loads (`trace_load.rs`), pattern queries with `only` or a window (`trajectory.rs`), variants (`variants.rs`), filtered aggregates (`aggregate.rs`), saved-rule scoping (`rules_eval.rs`) and GDPR delete (`Kura::delete_data`).
- **GDPR revocation.** `Catalog::install_view` copies `revoked_run_ids` into `RunIo` before it swaps in the new view. `get_decoded_shared` then refuses to read or serve a revoked run's frame, even for a query still holding an older snapshot that lists the run, and a read that races the revocation is evicted (`invalidate_key`) instead of cached.
- **Never a false negative.** A frame that cannot be read (transient error: retried next query) or fails its checksum (replaced by match-all filters, cached so it is not re-read) leaves the run unpruned. Because the checksum covers the run id, a valid frame copied from another run fails it too, instead of pruning with the wrong run's filters. A run with neither inline filters nor `routes_bloom_len` (an older writer rewrote `CURRENT` and dropped the field) gets the last 64 KiB of `routes` read once and searched for a frame whose length field and checksum both match.

**What we accept.** A cold start needs one small read per run before the first pruned lookup (measured in [MANIFEST_SCALING.md](MANIFEST_SCALING.md)). Runs written before #17 keep their inline filters until a rewrite or retention removes them, so an existing prefix's `CURRENT` shrinks gradually. `CURRENT` is still O(runs), now at a few hundred bytes per run instead of ~10 KB; the segmented manifest in [MANIFEST_V3.md](MANIFEST_V3.md) remains the next step if that is not enough. Upgrade order and rollback: [operations.md](operations.md#upgrading-to-bloom-filters-outside-current-issue-17).

## Alternatives considered

- **Hardening Zenith's custom PAX format (Candidate 1):** viable warm and cold latency, but requires re-implementing custom binary codecs, dictionary training, and L0-floor crash recovery from scratch while losing Parquet/Arrow interoperability.
- **FastCDC content-addressed prompt deduplication (Candidate 3):** exploits repeated prompts, but monolithic single-pack snapshots don't scale past small corpora and standard Zstd Parquet already achieves 61x compression (20.8 MB on 1.27 GB raw).
- **Keeping Postgres + invalidating Zenith's `SegmentListCache`:** leaves two separate stores that must coordinate without a shared transaction and keeps an external database in the deployment.

## Open questions and risks

1. **Arrow-rs Parquet Zstd compression vs PyArrow/DuckDB:** verify on `.data/medium` that `arrow-rs` Parquet Zstd level 3/6 achieves <= 25 MB and total live S3 size (Parquet + routes + filter + FTS) stays <= 40–50 MB.
2. **200 MB single-trace RSS under JSON HTTP serialization:** streaming/chunked JSON encoding in `server.rs` must avoid holding multiple uncompressed copies of the 209.7 MB trace in memory simultaneously.
3. **Non-ASCII `lower()` parity with DuckDB:** verify Rust `str::to_lowercase()` matches DuckDB `lower()` on our corpus and add a parity test before relying on the FST fast path for non-ASCII needles.
4. **`CURRENT` size still grows linearly with live runs:** every commit rewrites the whole manifest, so commit cost and replica polling bandwidth grow with the number of live runs. Since issue #17 a `RunRef` no longer carries Bloom filters, so it costs ~0.8 KB instead of ~9–10 KB (same laptop, 1,403 live runs: 1.1 MB and a 16–19 ms local commit, against 13.2 MB and 43–47 ms before). See [MANIFEST_SCALING.md](MANIFEST_SCALING.md) for measurements and the remaining mitigation options.

## Next implementation step

Scaffold `kura-engine/` against this synthesized module map (`cargo check` green), then implement `model`, `store`, `index`, `run`, `catalog`, `query`, `wire`, `engine`, and `server` step-by-step and verify against unit tests + the frozen Phase 1 `kura-bench` harness.
