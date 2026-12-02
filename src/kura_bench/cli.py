"""CLI entrypoint for the Kura Phase 1 benchmark and correctness harness."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

import click

from kura_bench.generator import PRESETS, generate_dataset, generate_stress_200mb_trace
from kura_bench.runner import run_core_baselines, run_stress_and_faults
from kura_bench.s3_proxy import run_proxy_forever


@click.group()
def main() -> None:
    """Kura Phase 1 AI agent trace storage benchmark & correctness harness."""


@main.command("s3-proxy")
@click.option("--upstream", default="http://127.0.0.1:19000", help="Upstream S3 URL (VersityGW/MinIO).")
@click.option("--host", default="127.0.0.1")
@click.option("--port", default=19100, type=int)
def cmd_s3_proxy(upstream: str, host: str, port: int) -> None:
    """Run the transparent S3 latency/counting/fault-injection proxy."""
    click.echo(f"Starting S3Proxy on http://{host}:{port} -> {upstream}")
    asyncio.run(run_proxy_forever(upstream_url=upstream, host=host, port=port))


@main.command("generate")
@click.option("--output", type=click.Path(path_type=Path), default=Path(".data/dev"))
@click.option("--preset", type=click.Choice(list(PRESETS.keys())), default="dev")
@click.option("--spans", type=int, default=None, help="Override target span count.")
@click.option("--seed", type=int, default=20261202)
def cmd_generate(output: Path, preset: str, spans: int | None, seed: int) -> None:
    """Generate a deterministic agent trace dataset."""
    m = generate_dataset(output, preset=preset, target_spans=spans, seed=seed)
    click.echo(json.dumps(m.__dict__, indent=2))


@main.command("generate-stress")
@click.option("--output", type=click.Path(path_type=Path), default=Path(".data/stress_200mb"))
@click.option("--mb", type=int, default=200)
@click.option("--seed", type=int, default=20261299)
def cmd_generate_stress(output: Path, mb: int, seed: int) -> None:
    """Generate the single-trace memory ceiling stress fixture."""
    meta = generate_stress_200mb_trace(output, target_bytes=mb * 1024 * 1024, seed=seed)
    click.echo(json.dumps(meta, indent=2))


@main.command("run-baselines")
@click.option("--dataset-dir", type=click.Path(path_type=Path), default=Path(".data/dev"))
@click.option("--results", type=click.Path(path_type=Path), default=Path(".data/results/dev.json"))
@click.option("--zen-bin", type=click.Path(path_type=Path), default=Path(".cache/.bin/zen"))
@click.option("--preset", type=click.Choice(list(PRESETS.keys())), default="dev")
@click.option("--spans", type=int, default=None)
@click.option("--seed", type=int, default=20261202)
@click.option("--iterations", type=int, default=5)
@click.option("--s3-latency-ms", type=float, default=20.0)
@click.option("--shard-rows", type=int, default=5_000)
@click.option("--log", type=click.Path(path_type=Path), default=Path("experiments.tsv"))
def cmd_run_baselines(
    dataset_dir: Path,
    results: Path,
    zen_bin: Path,
    preset: str,
    spans: int | None,
    seed: int,
    iterations: int,
    s3_latency_ms: float,
    shard_rows: int,
    log: Path,
) -> None:
    """Run Queries (a)-(e) with 5+ alternating iterations across Zenith & DuckDB baselines."""
    run_core_baselines(
        dataset_dir=dataset_dir,
        results_path=results,
        zen_bin=zen_bin.resolve(),
        preset=preset,
        target_spans=spans,
        seed=seed,
        iterations=iterations,
        s3_latency_ms=s3_latency_ms,
        shard_rows=shard_rows,
        log_path=log,
    )


@main.command("run-stress-faults")
@click.option("--work-dir", type=click.Path(path_type=Path), default=Path(".data/stress_work"))
@click.option("--results", type=click.Path(path_type=Path), default=Path(".data/results/stress_faults.json"))
@click.option("--zen-bin", type=click.Path(path_type=Path), default=Path(".cache/.bin/zen"))
@click.option("--stress-mb", type=int, default=200)
@click.option("--s3-latency-ms", type=float, default=20.0)
@click.option("--log", type=click.Path(path_type=Path), default=Path("experiments.tsv"))
def cmd_run_stress_faults(
    work_dir: Path,
    results: Path,
    zen_bin: Path,
    stress_mb: int,
    s3_latency_ms: float,
    log: Path,
) -> None:
    """Run Query (f) 200 MB memory ceiling test and S3 PUT / SIGKILL fault-injection checks."""
    out = run_stress_and_faults(
        work_dir=work_dir,
        results_path=results,
        zen_bin=zen_bin.resolve(),
        stress_mb=stress_mb,
        s3_latency_ms=s3_latency_ms,
        log_path=log,
    )
    click.echo(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
