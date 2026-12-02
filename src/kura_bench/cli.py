"""CLI entrypoint for the Kura Phase 1 benchmark and correctness harness."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

import click

from kura_bench.generator import PRESETS, generate_dataset, generate_stress_200mb_trace
from kura_bench.kura_adapter import (
    KuraBaseline,
    run_kura_stress_and_faults,
    run_otlp_freshness_kura,
)
from kura_bench.runner import (
    BackgroundS3Proxy,
    collect_machine_info,
    format_summary_table,
    run_core_baselines,
    run_stress_and_faults,
    summarize_measurements,
)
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


@main.command("run-kura")
@click.option("--dataset-dir", type=click.Path(path_type=Path), default=Path(".data/medium"))
@click.option("--results", type=click.Path(path_type=Path), default=Path(".data/results/kura_medium_5x.json"))
@click.option("--kura-bin", type=click.Path(path_type=Path), default=Path(".cache/.bin/kura"))
@click.option("--iterations", type=int, default=5)
@click.option("--s3-latency-ms", type=float, default=20.0)
@click.option("--stress-dir", type=click.Path(path_type=Path), default=Path(".data/stress_work/stress_200mb"))
@click.option("--log", type=click.Path(path_type=Path), default=Path("experiments.tsv"))
def cmd_run_kura(
    dataset_dir: Path,
    results: Path,
    kura_bin: Path,
    iterations: int,
    s3_latency_ms: float,
    stress_dir: Path,
    log: Path,
) -> None:
    """Run Queries (a)-(f) + OTLP protobuf/JSON + S3/SIGKILL fault checks on Kura."""
    import duckdb
    from kura_bench.experiment_log import append_log
    from kura_bench.oracle import DuckDBTruthOracle, normalize_trace_rows

    manifest = json.loads((dataset_dir / "manifest.json").read_text(encoding="utf-8"))
    oracle = DuckDBTruthOracle(dataset_dir)
    truth = oracle.compute_all_truth()
    oracle.close()

    measurements = []
    parity_sweep_ok = True
    s3_direct = "http://127.0.0.1:19000"

    with BackgroundS3Proxy(upstream_url=s3_direct, port=19122) as proxy:
        kura = KuraBaseline(
            kura_bin=kura_bin.resolve(),
            work_dir=dataset_dir / "kura_work",
            proxy_endpoint=proxy.endpoint,
            s3_direct_endpoint=s3_direct,
            bucket=f"kura-phase2-{manifest['preset']}",
            prefix=f"run-{manifest['total_spans']}",
            http_port=18095,
        )
        try:
            kura.reset_storage_and_start()
            parquet_parts = sorted((dataset_dir / "ingest_parquet").glob("part-*.parquet"))
            ing = kura.ingest_parquet_dataset(parquet_parts, batch_rows=2000, compact=True)
            st = ing["stats"]
            click.echo(
                f"[kura] Ingested {ing['spans_ingested']} spans in {ing['ingest_seconds']}s, "
                f"compacted in {ing['compact'].get('wall_seconds')}s -> {st['live_runs']} run(s), "
                f"total={st['total_object_bytes']/(1024**2):.2f} MB "
                f"(parquet={st['parquet_bytes']/(1024**2):.2f} MB, "
                f"routes={st['routes_bytes']/(1024**2):.2f} MB, "
                f"filter={st['filter_bytes']/(1024**2):.2f} MB, "
                f"fts={st['fts_bytes']/(1024**2):.2f} MB, peak RSS={ing['peak_rss_mb']} MB)"
            )

            # Correctness sweep across all 10 sample traces (5 normal + 5 late-arriving)
            for tid in manifest["sample_trace_ids"]:
                m_chk = kura.run_trace_load(
                    tid, truth["traces"][tid], cold=False, latency_ms=0.0, iteration=-1, variant="sweep"
                )
                if not m_chk.parity_ok or m_chk.error_count != 0:
                    parity_sweep_ok = False
                    click.echo(f"[SWEEP FAIL] kura trace {tid}: {m_chk.parity_diff}")

            late_trace_id = manifest["late_trace_ids"][0]
            thread_id = manifest["sample_thread_ids"][0]
            filter_spec = manifest["filter_spec"]
            kw_rare = manifest["fts_keywords"]["rare"]
            kw_med = manifest["fts_keywords"]["medium"]

            # Query (a): Cold + Warm
            for it in range(iterations):
                measurements.append(
                    kura.run_trace_load(
                        late_trace_id,
                        truth["traces"][late_trace_id],
                        cold=True,
                        latency_ms=s3_latency_ms,
                        iteration=it,
                        variant="cold_late_trace",
                    )
                )
                measurements.append(
                    kura.run_trace_load(
                        late_trace_id,
                        truth["traces"][late_trace_id],
                        cold=False,
                        latency_ms=s3_latency_ms,
                        iteration=it,
                        variant="warm_late_trace",
                    )
                )

            # Query (b): Cold + Warm
            for it in range(iterations):
                measurements.append(
                    kura.run_metadata_filter(
                        filter_spec,
                        truth["metadata_filter_topk"],
                        cold=True,
                        latency_ms=s3_latency_ms,
                        iteration=it,
                        variant="cold",
                    )
                )
                measurements.append(
                    kura.run_metadata_filter(
                        filter_spec,
                        truth["metadata_filter_topk"],
                        cold=False,
                        latency_ms=s3_latency_ms,
                        iteration=it,
                        variant="warm",
                    )
                )

            # Query (c): Cold rare + Warm rare & medium
            for it in range(iterations):
                measurements.append(
                    kura.run_fts_group_by(
                        kw_rare,
                        truth["fts_group_by"]["rare"],
                        cold=True,
                        latency_ms=s3_latency_ms,
                        iteration=it,
                        variant="cold_rare",
                    )
                )
                measurements.append(
                    kura.run_fts_group_by(
                        kw_rare,
                        truth["fts_group_by"]["rare"],
                        cold=False,
                        latency_ms=s3_latency_ms,
                        iteration=it,
                        variant="warm_rare",
                    )
                )
                measurements.append(
                    kura.run_fts_group_by(
                        kw_med,
                        truth["fts_group_by"]["medium"],
                        cold=False,
                        latency_ms=s3_latency_ms,
                        iteration=it,
                        variant="warm_medium",
                    )
                )

            # Query (d): Cold + Warm
            for it in range(iterations):
                measurements.append(
                    kura.run_thread_reconstruct(
                        thread_id,
                        truth["threads"][thread_id],
                        cold=True,
                        latency_ms=s3_latency_ms,
                        iteration=it,
                        variant="cold",
                    )
                )
                measurements.append(
                    kura.run_thread_reconstruct(
                        thread_id,
                        truth["threads"][thread_id],
                        cold=False,
                        latency_ms=s3_latency_ms,
                        iteration=it,
                        variant="warm",
                    )
                )

            # Query (e): OTLP protobuf + JSON freshness
            otlp = run_otlp_freshness_kura(kura, iterations=iterations, s3_latency_ms=s3_latency_ms)
        finally:
            kura.close()

        # Query (f) 200 MB stress + Fault injection
        stress_meta = json.loads((stress_dir / "stress_manifest.json").read_text(encoding="utf-8"))
        stress_pq = Path(stress_meta["parquet_path"])
        con_o = duckdb.connect()
        srows = con_o.execute(
            f"""
            SELECT span_id, parent_span_id, name, span_type, status,
                   start_time_ms, end_time_ms, prompt, completion, tool_io_text
            FROM read_parquet('{stress_pq}')
            WHERE trace_id = ?
            ORDER BY start_time_ms ASC, span_id ASC
            """,
            [stress_meta["trace_id"]],
        ).fetchall()
        con_o.close()
        expected_stress = normalize_trace_rows(
            [
                {
                    "span_id": r[0],
                    "parent_span_id": r[1],
                    "name": r[2],
                    "span_type": r[3],
                    "status": r[4],
                    "start_time_ms": r[5],
                    "end_time_ms": r[6],
                    "prompt": r[7],
                    "completion": r[8],
                    "tool_io_text": r[9],
                }
                for r in srows
            ]
        )
        stress_faults = run_kura_stress_and_faults(
            kura_bin=kura_bin.resolve(),
            stress_parquet=stress_pq,
            stress_trace_id=stress_meta["trace_id"],
            expected_stress_rows=expected_stress,
            proxy_endpoint=proxy.endpoint,
            s3_direct_endpoint=s3_direct,
            s3_latency_ms=s3_latency_ms,
        )

    summary = summarize_measurements(measurements)
    click.echo("\n" + format_summary_table(summary))
    click.echo("\n[otlp-freshness] " + json.dumps(otlp, indent=2))
    click.echo("\n[stress-200mb + fault-injection] " + json.dumps(stress_faults, indent=2))

    payload = {
        "machine": collect_machine_info(kura_bin.resolve()),
        "manifest": manifest,
        "kura_ingest": ing,
        "parity_sweep_ok": parity_sweep_ok,
        "s3_latency_ms": s3_latency_ms,
        "iterations": iterations,
        "summary": summary,
        "otlp_freshness": otlp,
        "stress_200mb": stress_faults["stress_200mb"],
        "fault_injection": stress_faults["fault_injection"],
        "raw_measurements": [m.to_dict() for m in measurements],
    }
    results.parent.mkdir(parents=True, exist_ok=True)
    results.write_text(json.dumps(payload, indent=2), encoding="utf-8")

    any_err = sum(r["error_count"] for r in summary)
    all_par = all(r["parity_ok"] for r in summary) and parity_sweep_ok
    f_ok = all(v["passed"] for v in stress_faults["fault_injection"].values())
    append_log(
        log,
        f"phase2-kura-{manifest['preset']}",
        f"Benchmarked Kura MVP (release) on {manifest['total_spans']} spans (5 runs, S3 RTT {s3_latency_ms}ms) + OTLP pb/json + 200MB stress + faults",
        "Measure synthesized Parquet+SplitSidecar+S3-CAS design against frozen Phase 1 oracle & baselines",
        str(results),
        f"errors={any_err} parity={'ALL_OK' if all_par else 'FAILED'} total_mb={st['total_object_bytes']/(1024**2):.1f} otlp_pb_ms={otlp['protobuf']['median_ms']} stress_rss={stress_faults['stress_200mb']['cold_query_peak_rss_mb']}MB faults={'ALL_PASS' if f_ok else 'FAIL'}",
    )


@main.command("run-scale")
@click.option("--dataset-dir", type=click.Path(path_type=Path), default=Path(".data/full_1m"))
@click.option("--results", type=click.Path(path_type=Path), default=Path(".data/results/scale_1m.json"))
@click.option("--kura-bin", type=click.Path(path_type=Path), default=Path(".cache/.bin/kura"))
@click.option("--preset", type=click.Choice(list(PRESETS.keys())), default="full")
@click.option("--spans", type=int, default=None)
@click.option("--iterations", type=int, default=3)
@click.option("--s3-latency-ms", type=float, default=20.0)
@click.option("--log", type=click.Path(path_type=Path), default=Path("experiments.tsv"))
def cmd_run_scale(
    dataset_dir: Path,
    results: Path,
    kura_bin: Path,
    preset: str,
    spans: int | None,
    iterations: int,
    s3_latency_ms: float,
    log: Path,
) -> None:
    """Scale benchmark (1M spans): Kura Cold S3 vs Warm NVMe (post-restart) vs Warm RAM vs DuckDB Parquet."""
    import shutil
    import threading
    import time

    from kura_bench.duckdb_baseline import (
        DuckDBS3Baseline,
        prepare_sorted_parquet_windowed,
        upload_sorted_parquet_to_s3,
    )
    from kura_bench.experiment_log import append_log
    from kura_bench.oracle import DuckDBTruthOracle
    from kura_bench.suites import _sample_pid_rss

    manifest_file = dataset_dir / "manifest.json"
    if manifest_file.exists():
        manifest = json.loads(manifest_file.read_text(encoding="utf-8"))
        click.echo(
            f"[dataset] Reusing {dataset_dir}: {manifest['total_spans']:,} spans, "
            f"{manifest['raw_payload_bytes'] / (1024**3):.2f} GB raw"
        )
    else:
        m = generate_dataset(dataset_dir, preset=preset, target_spans=spans, seed=20261202)
        manifest = json.loads(manifest_file.read_text(encoding="utf-8"))
        click.echo(
            f"[dataset] Generated {m.total_spans:,} spans "
            f"({m.raw_payload_bytes / (1024**3):.2f} GB raw, {m.parquet_bytes / (1024**2):.1f} MB Parquet) "
            f"in {m.generation_seconds}s"
        )

    t_oracle = time.perf_counter()
    oracle = DuckDBTruthOracle(dataset_dir)
    truth = oracle.compute_all_truth()
    oracle.close()
    click.echo(f"[oracle] 1M ground truth computed in {time.perf_counter() - t_oracle:.2f}s")

    # Prepare bounded-RAM sorted Parquet baseline (~50k spans per shard, matching Kura's run size)
    fmt_info = prepare_sorted_parquet_windowed(dataset_dir, parts_per_shard=5)
    s3_direct = "http://127.0.0.1:19000"
    pq_s3_urls = upload_sorted_parquet_to_s3(
        dataset_dir,
        s3_endpoint=s3_direct,
        bucket="kura-scale-bench",
        prefix=f"scale-{manifest['total_spans']}",
    )
    click.echo(
        f"[duckdb-prep] {fmt_info['n_shards']} sorted Parquet shards, "
        f"{fmt_info['parquet_sorted_bytes'] / (1024**2):.2f} MB in {fmt_info['parquet_sorted_write_seconds']}s"
    )

    late_trace_id = manifest["late_trace_ids"][0]
    thread_id = manifest["sample_thread_ids"][0]
    filter_spec = manifest["filter_spec"]
    kw_rare = manifest["fts_keywords"]["rare"]
    kw_med = manifest["fts_keywords"]["medium"]

    measurements = []
    nvme_dir = dataset_dir / "kura_nvme_cache"
    if nvme_dir.exists():
        shutil.rmtree(nvme_dir)

    with BackgroundS3Proxy(upstream_url=s3_direct, port=19125) as proxy:
        # 1. Kura with automatic background leveled compaction (55k batch cap) + continuous RSS monitor
        kura = KuraBaseline(
            kura_bin=kura_bin.resolve(),
            work_dir=dataset_dir / "kura_work",
            proxy_endpoint=proxy.endpoint,
            s3_direct_endpoint=s3_direct,
            bucket="kura-scale-engine",
            prefix=f"scale-{manifest['total_spans']}",
            http_port=18098,
            cache_mb=512,
            disk_cache_dir=None,  # Cold S3 phase first with disk cache OFF!
            compact_batch_max_rows=55_000,
            auto_compact_wal_runs=8,
            auto_compact_wal_rows=25_000,
        )
        try:
            kura.reset_storage_and_start()
            assert kura.server.proc is not None
            rss_mon: dict[str, float] = {"peak_rss_mb": 0.0}
            stop_mon = threading.Event()
            t_mon = threading.Thread(
                target=_sample_pid_rss,
                args=(kura.server.proc.pid, stop_mon, rss_mon),
                daemon=True,
            )
            t_mon.start()
            parquet_parts = sorted((dataset_dir / "ingest_parquet").glob("part-*.parquet"))
            ing = kura.ingest_parquet_dataset(parquet_parts, batch_rows=5000, compact=True)
            stop_mon.set()
            t_mon.join(timeout=2)
            ing["sampled_peak_rss_mb"] = rss_mon["peak_rss_mb"]
            st = ing["stats"]
            click.echo(
                f"[kura-1m] Ingested {ing['spans_ingested']:,} spans in {ing['ingest_seconds']}s, "
                f"drain compact {ing['compact'].get('wall_seconds')}s -> {st['compacted_runs']} compacted run(s), "
                f"total={st['total_object_bytes']/(1024**2):.2f} MB "
                f"(parquet={st['parquet_bytes']/(1024**2):.2f} MB, routes={st['routes_bytes']/(1024**2):.2f} MB, "
                f"filter={st['filter_bytes']/(1024**2):.2f} MB, fts={st['fts_bytes']/(1024**2):.2f} MB, "
                f"sampled peak RSS={rss_mon['peak_rss_mb']} MB)"
            )

            # Cold S3 + Warm RAM iterations (disk cache disabled)
            for it in range(iterations):
                measurements.append(
                    kura.run_trace_load(
                        late_trace_id, truth["traces"][late_trace_id],
                        cold=True, latency_ms=s3_latency_ms, iteration=it, variant="cold_s3",
                    )
                )
                measurements.append(
                    kura.run_trace_load(
                        late_trace_id, truth["traces"][late_trace_id],
                        cold=False, latency_ms=s3_latency_ms, iteration=it, variant="warm_ram",
                    )
                )
                measurements.append(
                    kura.run_metadata_filter(
                        filter_spec, truth["metadata_filter_topk"],
                        cold=True, latency_ms=s3_latency_ms, iteration=it, variant="cold_s3",
                    )
                )
                measurements.append(
                    kura.run_metadata_filter(
                        filter_spec, truth["metadata_filter_topk"],
                        cold=False, latency_ms=s3_latency_ms, iteration=it, variant="warm_ram",
                    )
                )
                measurements.append(
                    kura.run_fts_group_by(
                        kw_rare, truth["fts_group_by"]["rare"],
                        cold=True, latency_ms=s3_latency_ms, iteration=it, variant="cold_s3",
                    )
                )
                measurements.append(
                    kura.run_fts_group_by(
                        kw_rare, truth["fts_group_by"]["rare"],
                        cold=False, latency_ms=s3_latency_ms, iteration=it, variant="warm_ram",
                    )
                )
                measurements.append(
                    kura.run_fts_group_by(
                        kw_med, truth["fts_group_by"]["medium"],
                        cold=False, latency_ms=s3_latency_ms, iteration=it, variant="warm_ram_med",
                    )
                )
                measurements.append(
                    kura.run_thread_reconstruct(
                        thread_id, truth["threads"][thread_id],
                        cold=True, latency_ms=s3_latency_ms, iteration=it, variant="cold_s3",
                    )
                )
                measurements.append(
                    kura.run_thread_reconstruct(
                        thread_id, truth["threads"][thread_id],
                        cold=False, latency_ms=s3_latency_ms, iteration=it, variant="warm_ram",
                    )
                )
        finally:
            kura.close()

        # 2. Kura Warm NVMe (post-restart): populate NVMe cache once, then restart fresh process
        #    (empty RAM!) before EVERY timed query to prove 0 S3 GETs after process restart!
        kura_nvme = KuraBaseline(
            kura_bin=kura_bin.resolve(),
            work_dir=dataset_dir / "kura_nvme_work",
            proxy_endpoint=proxy.endpoint,
            s3_direct_endpoint=s3_direct,
            bucket="kura-scale-engine",
            prefix=f"scale-{manifest['total_spans']}",
            http_port=18099,
            cache_mb=512,
            disk_cache_dir=nvme_dir,
            disk_cache_mb=2048,
        )
        try:
            kura_nvme.server.start()
            # Warmup pass to populate NVMe disk cache from S3
            kura_nvme.run_trace_load(
                late_trace_id, truth["traces"][late_trace_id],
                cold=False, latency_ms=0.0, iteration=-1, variant="nvme_warmup",
            )
            kura_nvme.run_metadata_filter(
                filter_spec, truth["metadata_filter_topk"],
                cold=False, latency_ms=0.0, iteration=-1, variant="nvme_warmup",
            )
            kura_nvme.run_fts_group_by(
                kw_rare, truth["fts_group_by"]["rare"],
                cold=False, latency_ms=0.0, iteration=-1, variant="nvme_warmup",
            )
            kura_nvme.run_thread_reconstruct(
                thread_id, truth["threads"][thread_id],
                cold=False, latency_ms=0.0, iteration=-1, variant="nvme_warmup",
            )
            nvme_stats = kura_nvme._client.get("/v1/stats").json()
            click.echo(
                f"[kura-nvme] Populated NVMe cache: {nvme_stats['disk_cache_entries']} entries, "
                f"{nvme_stats['disk_cache_bytes']/(1024**2):.2f} MB"
            )
            for it in range(iterations):
                measurements.append(
                    kura_nvme.run_trace_load(
                        late_trace_id, truth["traces"][late_trace_id],
                        cold=True, latency_ms=s3_latency_ms, iteration=it, variant="warm_nvme_restart",
                    )
                )
                measurements.append(
                    kura_nvme.run_metadata_filter(
                        filter_spec, truth["metadata_filter_topk"],
                        cold=True, latency_ms=s3_latency_ms, iteration=it, variant="warm_nvme_restart",
                    )
                )
                measurements.append(
                    kura_nvme.run_fts_group_by(
                        kw_rare, truth["fts_group_by"]["rare"],
                        cold=True, latency_ms=s3_latency_ms, iteration=it, variant="warm_nvme_restart",
                    )
                )
                measurements.append(
                    kura_nvme.run_thread_reconstruct(
                        thread_id, truth["threads"][thread_id],
                        cold=True, latency_ms=s3_latency_ms, iteration=it, variant="warm_nvme_restart",
                    )
                )
        finally:
            kura_nvme.close()

        # 3. DuckDB Parquet (sorted, 20 shards) Cold S3 & Warm at 1M spans
        db = DuckDBS3Baseline(
            proxy_endpoint=proxy.endpoint,
            bucket="kura-scale-bench",
            prefix=f"scale-{manifest['total_spans']}",
            format_kind="parquet_sorted",
            s3_urls=pq_s3_urls,
        )
        try:
            for it in range(iterations):
                measurements.append(
                    db.run_trace_load(
                        late_trace_id, truth["traces"][late_trace_id],
                        warm=False, latency_ms=s3_latency_ms, iteration=it, variant="cold_s3",
                    )
                )
                if it == 0:
                    db.run_trace_load(
                        late_trace_id, truth["traces"][late_trace_id],
                        warm=True, latency_ms=s3_latency_ms, iteration=-1, variant="warmup",
                    )
                measurements.append(
                    db.run_trace_load(
                        late_trace_id, truth["traces"][late_trace_id],
                        warm=True, latency_ms=s3_latency_ms, iteration=it, variant="warm_ram",
                    )
                )

                measurements.append(
                    db.run_metadata_filter(
                        filter_spec, truth["metadata_filter_topk"],
                        warm=False, latency_ms=s3_latency_ms, iteration=it, variant="cold_s3",
                    )
                )
                if it == 0:
                    db.run_metadata_filter(
                        filter_spec, truth["metadata_filter_topk"],
                        warm=True, latency_ms=s3_latency_ms, iteration=-1, variant="warmup",
                    )
                measurements.append(
                    db.run_metadata_filter(
                        filter_spec, truth["metadata_filter_topk"],
                        warm=True, latency_ms=s3_latency_ms, iteration=it, variant="warm_ram",
                    )
                )

                measurements.append(
                    db.run_fts_group_by(
                        kw_rare, truth["fts_group_by"]["rare"],
                        warm=False, latency_ms=s3_latency_ms, iteration=it, variant="cold_s3",
                    )
                )
                if it == 0:
                    db.run_fts_group_by(
                        kw_rare, truth["fts_group_by"]["rare"],
                        warm=True, latency_ms=s3_latency_ms, iteration=-1, variant="warmup",
                    )
                measurements.append(
                    db.run_fts_group_by(
                        kw_rare, truth["fts_group_by"]["rare"],
                        warm=True, latency_ms=s3_latency_ms, iteration=it, variant="warm_ram",
                    )
                )

                measurements.append(
                    db.run_thread_reconstruct(
                        thread_id, truth["threads"][thread_id],
                        warm=False, latency_ms=s3_latency_ms, iteration=it, variant="cold_s3",
                    )
                )
                if it == 0:
                    db.run_thread_reconstruct(
                        thread_id, truth["threads"][thread_id],
                        warm=True, latency_ms=s3_latency_ms, iteration=-1, variant="warmup",
                    )
                measurements.append(
                    db.run_thread_reconstruct(
                        thread_id, truth["threads"][thread_id],
                        warm=True, latency_ms=s3_latency_ms, iteration=it, variant="warm_ram",
                    )
                )
        finally:
            db.close()

    summary = summarize_measurements(measurements)
    click.echo("\n" + format_summary_table(summary))
    payload = {
        "machine": collect_machine_info(kura_bin.resolve()),
        "manifest": manifest,
        "format_prep": fmt_info,
        "kura_ingest": ing,
        "nvme_cache_stats": nvme_stats,
        "s3_latency_ms": s3_latency_ms,
        "iterations": iterations,
        "summary": summary,
        "raw_measurements": [m.to_dict() for m in measurements],
    }
    results.parent.mkdir(parents=True, exist_ok=True)
    results.write_text(json.dumps(payload, indent=2), encoding="utf-8")

    any_err = sum(r["error_count"] for r in summary)
    all_par = all(r["parity_ok"] for r in summary)
    append_log(
        log,
        f"scale-{manifest['total_spans']}",
        f"Ran {manifest['total_spans']:,}-span scale benchmark ({iterations}x, 20ms RTT): Kura (auto-leveled compaction + Bloom + NVMe) vs DuckDB Parquet sorted",
        "Prove bounded-RAM compaction, NVMe post-restart cache, and O(log N) + FTS scaling at 20x corpus size",
        str(results),
        f"errors={any_err} parity={'ALL_OK' if all_par else 'FAILED'} kura_mb={st['total_object_bytes']/(1024**2):.1f} runs={st['compacted_runs']} peak_rss={ing['sampled_peak_rss_mb']}MB pq_mb={fmt_info['parquet_sorted_bytes']/(1024**2):.1f}",
    )


if __name__ == "__main__":
    main()
