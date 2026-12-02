# AGENTS.md

Instructions for coding agents working in `zenml-io/kura`.

## Hard Rules

- **Keep `README.md` showcase-ready and easy to understand:** Whenever you land significant architectural changes, new features, or updated benchmark results, update `README.md` and regenerate the SVG charts in `docs/assets/` (`uv run scripts/generate_charts.py`). Lead `README.md` with a plain-English TL;DR ("what problem we're solving, what we tried first, and why Kura is better") so any teammate gets it in 30 seconds — crisp graphs, a compact scorecard, and short summaries rather than dense jargon or walls of statistics.
- **Never push to remote unless explicitly authorized:** Local commits are fine at verified pause points, but do not run `git push` without explicit user permission.
- **Keep `experiments.tsv` local:** The append-only decision log is gitignored on purpose. Do not commit it.
- **Verify every change before claiming done:** After modifying Rust code, run `cargo test` and rebuild the release binary. After modifying Python harness code, run `uv run pytest`. Never report unverified benchmark numbers.

## Repository Structure

- `kura-engine/` — Rust storage engine and HTTP/OTLP server (`model`, `store`, `index`, `run`, `catalog`, `query`, `wire`, `engine`, `server`).
- `src/kura_bench/` — Deterministic AI agent trace generator, DuckDB truth oracle, transparent `S3Proxy` (wire byte/request accounting, RTT injection, PUT fault injection), and engine adapters (`kura_adapter.py`, `zenith_baseline.py`, `duckdb_baseline.py`).
- `tests/` — Unit tests for the generator, DuckDB oracle, and `S3Proxy`.
- `scripts/generate_charts.py` — Regenerates `docs/assets/benchmark_latency.svg`, `docs/assets/storage_and_read_amp.svg`, and `docs/assets/scale_1m.svg` from verified benchmark numbers.
- `docs/ARCHITECTURE.md` — Module map, wire contracts, and design decisions.
- `deploy/docker-compose.bench.yml` — Local VersityGW (S3 with conditional PUTs) and Postgres 16 (for Zenith baseline comparisons).

## Build, Test, and Benchmark Commands

```bash
# Rust tests & release build (cap parallelism to avoid saturating the laptop)
cd kura-engine && CARGO_BUILD_JOBS=6 cargo test
cd kura-engine && CARGO_BUILD_JOBS=6 cargo build --release && cp target/release/kura ../.cache/.bin/kura

# Python harness tests (run serially; never pass -n auto or -n > 4)
uv run pytest tests/ -v

# Run full 50k benchmark + OTLP + 200 MB stress + fault suite (requires docker compose services up)
docker compose -f deploy/docker-compose.bench.yml up -d --wait
uv run kura-bench run-kura --dataset-dir .data/medium --results .data/results/kura_5x.json --iterations 5 --s3-latency-ms 20.0

# Run 1M-span scale benchmark (Kura Cold S3 + NVMe Restart + Warm RAM vs DuckDB Parquet)
uv run kura-bench run-scale --dataset-dir .data/full_1m --results .data/results/scale_1m.json --preset full --iterations 3 --s3-latency-ms 20.0

# Regenerate README charts after verified benchmark changes
uv run scripts/generate_charts.py
```

## Operational Notes

- **Disk space:** `kura-engine/target/` grows to ~2.3 GB. Once the final release binary is copied to `.cache/.bin/kura` and verified, remove `kura-engine/target/` if free disk space is low.
- **Docker cleanup:** Stop benchmark containers with `docker compose -f deploy/docker-compose.bench.yml stop` when finished running benchmarks.
- **Benchmark hygiene:** Do not change the frozen Phase 1 generator, oracle, or query specs when evaluating engine changes unless explicitly starting a new benchmark version, so numbers stay directly comparable across commits.
