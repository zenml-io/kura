# AGENTS.md

Instructions for coding agents working in `zenml-io/kura`.

## Hard Rules

- **Keep `README.md` showcase-ready and easy to understand:** Whenever you land significant architectural changes, new features, or updated benchmark results, update `README.md` and regenerate the SVG charts in `docs/assets/` (`uv run scripts/generate_charts.py`). Lead `README.md` with a plain-English TL;DR ("what problem we're solving, what we tried first, and why Kura is better") so any teammate gets it in 30 seconds — crisp graphs, a compact scorecard, and short summaries rather than dense jargon or walls of statistics.
- **Never push to remote unless explicitly authorized:** Local commits are fine at verified pause points, but do not run `git push` without explicit user permission.
- **Keep `experiments.tsv` local:** The append-only decision log is gitignored on purpose. Do not commit it.
- **Verify manifest/fencing changes formally:** Whenever modifying `kura-engine/src/{catalog.rs, engine.rs, store.rs, local_store.rs}` on `CURRENT` CAS, fencing, retirement, or orphan GC paths, follow `.agents/skills/verify-kura-manifest-protocol/SKILL.md` and run `everystate -workers 4 -deadlock -config formal/KuraManifestProtocol.cfg formal/KuraManifestProtocol.tla` (pinned to `everystate 0.4.2`) plus the `.annotations`, `.spans` and `.core` configs (CI runs these four with `-workers 2`; keep each at or under 4.5 GB peak RSS) and the local-only `.deep` / `.annotations_deep` configs. Then record the new covered-files digest (`uv run scripts/check_manifest_sync.py --print-digest`) and the verified commit in both `SKILL.md` and the `.tla` header; CI's drift guard (`uv run scripts/check_manifest_sync.py`) fails any PR or merge that changes those four files without doing so.
- **Keep hand-written source files at or under 1000 lines:** CI runs `uv run scripts/check_file_length.py` over every non-ignored `.rs` and `.py` file (tracked or untracked). A new file over 1000 lines fails. Files that were already over when the rule landed are listed in `BASELINE` inside that script with their line count at the time: they may shrink but not grow, so add new code in a new module rather than appending to them. Never add a `BASELINE` entry or raise a number (renaming a baselined file does not carry over its allowance); when a split brings a file to 1000 lines or fewer, delete its entry.
- **Verify every change before claiming done:** After modifying Rust code, run `cargo test --locked` and rebuild the release binary (keep `Cargo.lock` synced whenever `Cargo.toml` changes). After modifying Python harness code, run `uv run pytest`. Never report unverified benchmark numbers.

## Repository Structure

- `kura-engine/` — Rust storage engine and HTTP/OTLP/MCP server (`model`, `annotation_order`, `par_decode`, `store`, `local_store`, `disk_cache`, `bloom`, `index`, `infix`, `run`, `catalog`, `search`, `aggregate`, `query`, `hits`, `pagesize`, `trajectory`, `traj_span`, `step_pattern`, `trace_align`, `mcp`, `wire`, `metrics`, `engine`, `server`, `auth`, `access_log`, `dst`, `crash_harness`, `crash_checks`, `crash_tests`, `ref_model`, `fuzz_tests`, `storage_fuzz_tests`, `storage_isolation_tests`, `annotation_order_tests`, `step_pattern_tests`, `step_pattern_engine_tests`, `trace_align_tests`, `dedup`, `dedup_tests`, `dedup_regress_tests`, `trace_load`, `aggregate_util`, `step_order`, `mcp_schema`, `mcp_budget`, `mcp_spans`, `mcp_lists`, `mcp_diff`, `mcp_hints`, `span_render`, `span_field`, `span_wire`, `mcp_budget_tests`, `variants`, `variants_tests`, plus `http_util`, `sidecar_guard`, `parquet_guard`, and the `fuzzing`-feature-gated `fuzz_api` harnesses behind the `cargo-fuzz` targets in `kura-engine/fuzz/`).
  - `POST /v1/traces/query` trajectory queries live in `trajectory.rs` (tree/loop/stuck/open predicates) and `step_pattern.rs` (ordered step patterns: a bitset NFA bounded by `steps x states`, differentially tested against a brute-force matcher in `step_pattern_tests.rs`); both share the sidecar span accessors and predicate evaluator in `traj_span.rs`. `POST /v1/traces/diff` with `align: true` adds an LCS step alignment from `trace_align.rs` (exact up to a 4M-cell table, banded beyond).
  - `POST /v1/traces/variants` (MCP `kura_trace_variants`) lives in `variants.rs`: it groups traces by their sequence of tool names, span types, or span names (rename rules, `A+` repeat collapsing, `max_steps`, deviations from a reference sequence or trace) from `routes` + `cols` only. Step order everywhere (step patterns, diff, variants) is `traj_span::step_sort_key`: `start_time_ms`, then tree depth, then `span_hash`; change it in one place only. `variants_tests.rs` checks counts add up, layout invariance, a reference built from the full span list, the diff's step order, and zero payload-column reads.
  - Every HTTP route is registered through `auth::RouteTable` and needs a role in `auth::ROUTE_POLICY` (`public`, `ingest`, `read`, `admin`) plus a row in the `auth_tests` route-by-role `MATRIX`; `cargo test` fails otherwise and the middleware denies unclassified routes. Tokens come from `--ingest-token`, `--read-token`, `--admin-token`, and a reloadable `--tokens-file`; off loopback, trace routes fail closed without a token. Never log span payload text in `access_log.rs`.
  - A span's identity is `(trace_id, span_id)`. `dedup.rs` keeps one visible copy per identity (later `arrival_time_ms`, then later `end_time_ms`, then later commit: `RunRef.commit_gen`, which `publish_wal` stamps and every rewrite or compaction output copies from its sources, then WAL over compacted, then row ordinal): `dedup_batch` drops repeats inside an ingest, compaction, retention or delete batch (call it before every `build_run`), and `superseded(io, manifest)` returns per-run row masks for losing copies in other live runs and inside legacy `deduped: false` runs (cached per live-run set; reads `routes`/`cols` and touches Parquet only for colliding `span_hash` rows). Every read path that scans rows, and retention, must subtract these masks (`Superseded::strip` / `mask`) before using a row; trace and thread loads live in `trace_load.rs`. A compaction that drops every row publishes no output, so `publish_compaction` proves such a CAS landed by its `compact:{ulid}` op id in `recent_ops`. Tests: `dedup_tests.rs`, `dedup_regress_tests.rs`.
  - Every `.krun` object uses a footer-last Parquet-polyglot layout (`[row_groups | routes | filter | fts_v3 | cols_v3 | parquet_footer]`), so DuckDB, PyArrow, and Polars read live runs directly via `GET /v1/duckdb/view.sql` (`kura_spans`, `kura_traces`, `kura_threads`, plus `kura_annotations` over cached `/v1/annotations.parquet`) with zero extra bytes.
  - Late evaluator scores/labels (targeting traces, spans, or whole `thread_id`s) live in immutable compacted `annotations/{ulid}.kannot` objects referenced in `CURRENT` (v2 manifest with persisted `retired_runs`, `recent_ops`, and `revoked_run_ids`).
  - Annotation "latest wins" is commit order, never `created_at_ms`: identity is `(target, lowercase key, lowercase source)` and the winner has the highest `(commit_gen, batch_index)`. The `.kannot` codec (v1/v2 raw batches, v3 rewrites with explicit positions) and `effective_annotations` live in `annotation_order.rs`; merge-order/idempotence property tests and legacy-bytes tests live in `annotation_order_tests.rs`.
  - Paging, sampling and the change feed: `cursor.rs` (opaque `kc1` cursors = last sort key + BLAKE3 query hash; `SortedPager` for pattern queries; `SampleSpec` seeded `(seed, trace_id)` hash), `paged_search.rs` (search cursor pages and samples; page 1 still runs the unchanged executor in `query.rs`), `export.rs` (`POST /v1/export` with `cursor`/`sample`, `X-Kura-Next-Cursor`), `feed.rs` (change-feed stamps: `FeedStamper` gives each ingest batch one monotonic `Span::feed_ms`, never touching `arrival_time_ms`; stamps persist in the `cols` v3 sidecar and `RunRef.max_feed_ms`, and rewrites copy them via `attach_feed`; `publish_wal` records `CURRENT.feed_safe_ms` from `FeedTicket::safe_point`, `Catalog::finish_feed` raises it after a batch that did not publish, and the takeover fence sets it to the stamp floor), and `changes.rs` (`GET /v1/changes`: positions are `(feed_ms, trace_id, span_id)`; subtracts `superseded` masks and retries pages that raced a GDPR revoke). Cursors carry page 1's `now_ms`, and a cursor whose position belongs to another ordering is a `400`. Properties live in `paging_tests.rs`, regressions in `paging_feed_tests.rs`.
  - Step numbers: `step_order.rs` is the one step order of a trace (`start_time_ms`, tree depth, `span_hash`, span id; 1-based `step`). `POST /v1/traces/diff` (`steps_a[].step`), `step_pattern` hits (`step_match.steps[].step`), MCP `kura_get_trace` / `kura_get_thread`, and `kura_annotate` / `kura_get_span_field` with `step` must all use it; never sort steps another way. `trajectory.rs` shares its `tree_depths`.
  - MCP answers are byte-budgeted: every tool takes `max_bytes` and its `text` never exceeds it (`mcp_budget.rs`: budget args, markers, `fit_prefix`, `fit_value`, `guard`). Span answers (`mcp_spans.rs`, rendering in `span_render.rs`) cut long fields with notices pointing at `kura_get_span_field` / `GET /v1/traces/{trace_id}/spans/{span_id}/field` (`span_field.rs`); lists (`mcp_lists.rs`, `mcp_diff.rs`) stop at the last item that fits and return a cursor that resumes after it. Every structural marker in an answer carries a per-answer random marker that occurs in none of its trace text, because trace content is untrusted. Tool schemas live in `mcp_schema.rs`, argument/search-error hints in `mcp_hints.rs`. Properties (budget never exceeded, cursors exactly once, field rebuild, step stability across compaction and replicas, marker spoofing) live in `mcp_budget_tests.rs`.
  - Read/search/aggregate/pattern/export queries are guarded by `--max-concurrent-queries` (`429 Too Many Requests` + `Retry-After: 1`) and `--query-timeout-secs` (`504 Gateway Timeout`).
  - Supports S3-only mode (default), single-process local disk mode (`--data-dir ./traces` via `LocalCasStore` + `.kura.lock`, zero Docker required), and stdio MCP mode (`--mcp-stdio`, 18 tools including `kura_aggregate`, `kura_changes`, `kura_trace_variants`, `kura_get_span_field` and the saved-rule tools).
  - Saved rules (`/v1/rules`, MCP `kura_list_rules` / `kura_dry_run_rule` / `kura_save_rule` / `kura_delete_rule` / `kura_backfill_rule`): `rules.rs` (types, validation, versions, `rules/CURRENT` read-modify-write under its own ETag CAS, never in the manifest), `rules_eval.rs` (judges one rule over a trace or thread set through `trajectory::scan_trace_patterns` / `scan_thread_patterns` restricted with `only`, `q` scoping via `paged_search::ExactQuery`, witness step/span, verdict annotations `key: rule:<name>`, `source: kura-rule`, written only when label or comment changed; the idempotency key hashes each item's content plus the `id` of the verdict it replaces, so `pass -> violation -> pass` is never mistaken for a retry; `write_verdicts` holds `Kura::rule_verdict_lock` from compare to commit and drops verdicts whose rule `(version, created_at_ms)` is no longer the saved one; dry-run and cursor-paged backfill with an exact `max_targets` budget), `rules_watch.rs` (writer-only background `RuleWatcher`: reads change-feed keys, judges traces idle for `settled_for_ms` on the same pinned snapshot it read the feed from, reads at most `max_rows_per_tick` rows via a k-way merge of per-run sorted keys, persists its resume position in `rules/STATE` and never moves it backwards, and with no `rules/STATE` starts from the oldest enabled rule's `created_feed_ms`), `rules_http.rs`, `rules_mcp.rs`. Never put a span id in a verdict's `span_id` (it would split the annotation identity). Thread rules judge every valid `thread_id` among a trace's live spans (`rules_eval::valid_thread_target` skips blank, padded or over-long ids). Tests: `rules_tests.rs`, `rules_diff_tests.rs` (independent reference evaluator incl. thread rules and the `any_child` witness, compaction invariance, late-span convergence), `rules_regress_tests.rs` (verdict flip-backs, concurrent and stale-version writes, crash before the first checkpoint, backfill budget, bounded feed reads, multi-thread traces, `any_child` witness over HTTP).
- `examples/` — Standalone PEP 723 Python scripts (`otel_agent_demo.py` for OTLP ingest; `kura_swarm.py` for external thread classification -> `POST /v1/annotations` -> `POST /v1/aggregate`).
  - `examples/kura_kitaru_importer.py` — Self-contained Kitaru importer script (`parse` for Kura JSONL exports, `fetch` over `POST /v1/export` / `GET /v1/changes` with `KURA_READ_TOKEN`); decisions and register commands in [`docs/kitaru-importer.md`](docs/kitaru-importer.md). Tests: `tests/test_kura_kitaru_importer.py`, `tests/test_kura_kitaru_importer_live.py` (real-binary tests run when `.cache/.bin/kura` exists); fixture regeneration: `uv run --extra dev python tests/kura_kitaru_support.py`. Never mention Kura in the public Kitaru repo, and never run `kitaru importer register` without authorization.
- `src/kura_bench/` — Frozen Phase 1 deterministic AI agent trace generator, DuckDB truth oracle, transparent `S3Proxy` (wire byte/request accounting, RTT injection, PUT fault injection), and engine adapters (`kura_adapter.py`, `zenith_baseline.py`, `duckdb_baseline.py`).
- `tests/` — Unit tests for the generator, DuckDB oracle, `S3Proxy`, the file length check, and the realistic dataset generator (`test_bench_realistic.py`).
- `scripts/bench_complex_search.py` — Bench v2: realistic 45k-vocabulary complex text search (`POST /v1/search`) & DuckDB 2.0.1 parity benchmark in local `--data-dir` mode (no Docker needed).
- `scripts/bench_phase1_local.py` — Phase 1 dataset in local `--data-dir` mode: storage breakdown plus `POST /v1/search` count and count + newest-20-hits latency. Run it next to Bench v2 for every Parquet layout or read-path change (shared-context prompts make Phase 1 storage the sensitive one).
- `scripts/bench_realistic.py` + `scripts/realistic_dataset.py` — Realistic agent-trace benchmark: seeded generator of multi-turn conversations whose prompts resend shared context (2–20 KB system prompts, tool schemas, growing history), heavy-tailed tool outputs, reused KB chunks, 0.2–2 MB base64 blobs, long-running and late eval spans (`--profile chat|tools|mixed`); prints raw bytes, `/v1/stats` storage breakdown and compression ratio, then checks 10 `POST /v1/search` queries plus trace/thread loads for exact DuckDB parity (local `--data-dir`). Validate every layout/read-path change on this dataset as well as Bench v2 or Phase 1, never on one dataset alone.
- `scripts/bench_manifest_scale.py` — Measures `CURRENT` size, 1-span commit latency, search fan-out and trace lookup latency as live runs accumulate (local `--data-dir`); results in `docs/MANIFEST_SCALING.md`.
- `scripts/bench_clickhouse.py` — Bench v2 + ClickHouse: same dataset loaded into embedded ClickHouse 26.x (`chdb`, PEP 723 deps) with `text` indexes; asserts Kura = ClickHouse = DuckDB on counts and newest-20 IDs/order.
- `scripts/bench_ingest_replicas.py` — Paced ingest at target spans/s into one writer with N `--read-only` replicas on the local S3 gateway; reports achieved rate, ingest/read latency, replica lag and live runs. Results in `docs/INGEST_SCALING.md`.
- `scripts/bench_trace_load_local.py` — A/B of warm trace/thread load latency and 8-client throughput for two or more Kura binaries on one local `--data-dir` (also checks the responses are byte-identical).
- `scripts/bench_real_s3.py` / `scripts/bench_clickhouse_s3.py` — Phase 1 dataset against a real bucket (no proxy, no injected latency): Kura in S3-only mode vs a ClickHouse server with MergeTree on an S3 disk; cold/warm latency plus each engine's own GET and byte counters. Results in `docs/REAL_OBJECT_STORE.md`.
- `scripts/bench_regression.py` — Same-machine A/B gate (`.github/workflows/bench-regression.yml`, nightly + `workflow_dispatch`): runs Bench v2 and `bench_phase1_local.py` with a baseline and a current binary and fails on >5% storage growth, >15% (and >2 ms) latency regression, or a parity mismatch. The nightly baseline commit is pinned in `.github/bench-baseline-ref`; move it forward only after a deliberate, reviewed performance change.
- `scripts/check_file_length.py` — CI check that no non-ignored `.rs`/`.py` file exceeds 1000 lines, with a shrink-only `BASELINE` list of the files that predate the rule.
- `scripts/check_manifest_sync.py` — CI drift guard: `SKILL.md` and the `.tla` header must record the same SHA-256 digest of `kura-engine/src/{catalog,engine,local_store,store}.rs`, equal to the current digest, plus the same 40-char provenance commit (format-checked only, so squash merges and fresh clones work). `--print-digest` prints the current digest.
- `scripts/generate_charts.py` — Regenerates `docs/assets/benchmark_latency.svg`, `docs/assets/storage_and_read_amp.svg`, and `docs/assets/scale_1m.svg` from verified benchmark numbers.
- `formal/` — TLA+ specification (`KuraManifestProtocol.tla`), CI model configs (main, `.annotations`, `.spans`, `.core`), local-only deep configs (`.deep`, `.annotations_deep`) and conform configs (`.conform`, `.conform_pin_gc`) checked with `everystate 0.4.2`; governed by `.agents/skills/verify-kura-manifest-protocol/SKILL.md`.
- `docs/` — User-facing documentation ([`docs/README.md`](docs/README.md), `quickstart.md`, `instrumentation.md`, `querying.md`, `mcp.md`, `operations.md`, `reference.md`) plus internal architecture (`ARCHITECTURE.md`), TLA+ verification notes (`FORMAL_VERIFICATION.md`), and manifest scaling measurements (`MANIFEST_SCALING.md`).
- `skills/` — Self-contained user-facing agent skills (`kura-setup`, `kura-debug`) for external users (`npx skills add zenml-io/kura`), kept separate from internal contributor skills in `.agents/skills/`.
- `deploy/docker-compose.bench.yml` — Local VersityGW (S3 with conditional PUTs) and Postgres 16 (for Zenith baseline comparisons).

## Build, Test, and Benchmark Commands

```bash
# Rust tests & release build (cap parallelism to avoid saturating the laptop)
cd kura-engine && CARGO_BUILD_JOBS=6 cargo test --locked
cd kura-engine && CARGO_BUILD_JOBS=6 cargo build --release && cp target/release/kura ../.cache/.bin/kura

# Longer deterministic fuzz / differential campaigns (stable toolchain; default budget runs in `cargo test`)
cd kura-engine && KURA_FUZZ_ITERS=10 KURA_FUZZ_SEED=$RANDOM cargo test --locked fuzz_tests
# Same for the storage readers (.krun sidecars, Parquet footer, .kannot, CURRENT, Bloom filters)
cd kura-engine && KURA_FUZZ_ITERS=10 KURA_FUZZ_SEED=$RANDOM cargo test --locked storage_

# Crash after every storage write (7 workloads x S3 and --data-dir); scale with KURA_CRASH_ITERS.
# A failure prints the exact KURA_CRASH_OP / KURA_CRASH_MODE command that reruns that one crash point.
cd kura-engine && CARGO_BUILD_JOBS=6 cargo test --locked crash_

# Coverage-guided libFuzzer targets (nightly + `cargo install cargo-fuzz --locked`; ASan by default).
# Targets, input layouts, and asserted invariants: kura-engine/fuzz/README.md. Max 2 fuzz jobs at once.
# Put minimised crash inputs in kura-engine/fuzz/regressions/<target>/ so `cargo test` replays them.
cd kura-engine && mkdir -p fuzz/corpus/query_requests && CARGO_BUILD_JOBS=2 cargo +nightly fuzz run query_requests \
  fuzz/corpus/query_requests fuzz/seeds/query_requests -- -dict=fuzz/dict/json.dict -max_total_time=300 -rss_limit_mb=2048 -timeout=30

# Python harness tests (run serially; never pass -n auto or -n > 4)
uv run pytest tests/ -v

# Bench v2: realistic-vocabulary complex search + DuckDB parity (local --data-dir, zero Docker)
uv run scripts/bench_complex_search.py --spans 20000

# Phase 1 storage + search-hit latency in local --data-dir mode (zero Docker; needs .data/medium)
uv run scripts/bench_phase1_local.py --dataset-dir .data/medium

# Realistic agent traces (shared-context prompts, tool output, blobs): storage breakdown + DuckDB parity
uv run scripts/bench_realistic.py --spans 20000 --profile mixed   # also: --profile chat | tools

# Bench v2 + ClickHouse text-index baseline (embedded chdb, zero Docker)
uv run scripts/bench_clickhouse.py --spans 20000

# Run full 50k benchmark + OTLP + 200 MB stress + fault suite (requires docker compose services up)
docker compose -f deploy/docker-compose.bench.yml up -d --wait
uv run kura-bench run-kura --dataset-dir .data/medium --results .data/results/kura_5x.json --iterations 5 --s3-latency-ms 20.0

# Run 1M-span scale benchmark (Kura Cold S3 + NVMe Restart + Warm RAM vs DuckDB Parquet)
uv run kura-bench run-scale --dataset-dir .data/full_1m --results .data/results/scale_1m.json --preset full --iterations 3 --s3-latency-ms 20.0

# A/B regression gate: baseline binary vs current binary on this machine
uv run scripts/bench_regression.py --base-bin /path/to/base/kura --new-bin .cache/.bin/kura --dataset-dir .data/medium

# Check the 1000-line file length limit (also runs in CI)
uv run scripts/check_file_length.py

# Check the TLA+ model's recorded digest still matches the covered manifest code (also runs in CI)
uv run scripts/check_manifest_sync.py

# Regenerate README charts after verified benchmark changes
uv run scripts/generate_charts.py
```

## Operational Notes

- **Disk space:** `kura-engine/target/` grows to ~2.3 GB. Once the final release binary is copied to `.cache/.bin/kura` and verified, remove `kura-engine/target/` if free disk space is low.
- **Docker cleanup:** Stop benchmark containers with `docker compose -f deploy/docker-compose.bench.yml stop` when finished running benchmarks.
- **Benchmark hygiene:** Do not change the frozen Phase 1 generator, oracle, or query specs when evaluating engine changes unless explicitly starting a new benchmark version, so numbers stay directly comparable across commits.
