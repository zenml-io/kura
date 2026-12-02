"""Phase 1 benchmark runner implementing benchmark-checklist rigor:
- Deterministic dataset + DuckDB truth oracle parity on every timed call.
- 5+ alternating iterations interleaved across engines (Zenith, DuckDB Parquet raw/sorted, DuckDB Vortex sorted).
- Explicit separation of Cold S3 (20 ms simulated RTT, fresh cache/process) vs Warm Cache.
- Exact S3 wire bytes_read, request counts, error_count, rows_matched, rss_mb, median + min/max range.
"""

from __future__ import annotations

import asyncio
import json
import os
import platform
import statistics
import subprocess
import threading
import time
from collections import defaultdict
from pathlib import Path
from typing import Any

import psutil

from kura_bench.duckdb_baseline import (
    DuckDBS3Baseline,
    prepare_local_sorted_formats,
    upload_formats_to_s3,
)
from kura_bench.experiment_log import append_log
from kura_bench.generator import generate_dataset
from kura_bench.oracle import DuckDBTruthOracle, QueryMeasurement
from kura_bench.s3_proxy import S3Proxy
from kura_bench.suites import (
    run_fault_injection_suite,
    run_otlp_freshness_duckdb_s3,
    run_otlp_freshness_zenith,
    run_stress_200mb_suite,
)
from kura_bench.zenith_baseline import ZenithBaseline


class BackgroundS3Proxy:
    """Context manager running S3Proxy on a dedicated event-loop thread."""

    def __init__(self, upstream_url: str = "http://127.0.0.1:19000", port: int = 19110) -> None:
        self.upstream_url = upstream_url
        self.port = port
        self.endpoint = f"http://127.0.0.1:{port}"
        self._loop = asyncio.new_event_loop()
        self._proxy = S3Proxy(upstream_url=upstream_url, host="127.0.0.1", port=port)
        self._thread: threading.Thread | None = None

    def __enter__(self) -> BackgroundS3Proxy:
        ready = threading.Event()

        def _run() -> None:
            asyncio.set_event_loop(self._loop)
            self._loop.run_until_complete(self._proxy.start())
            ready.set()
            self._loop.run_forever()

        self._thread = threading.Thread(target=_run, daemon=True)
        self._thread.start()
        if not ready.wait(timeout=10.0):
            raise TimeoutError("S3Proxy failed to start")
        return self

    def __exit__(self, *_: Any) -> None:
        fut = asyncio.run_coroutine_threadsafe(self._proxy.stop(), self._loop)
        try:
            fut.result(timeout=5.0)
        except Exception:
            pass
        self._loop.call_soon_threadsafe(self._loop.stop)
        if self._thread is not None:
            self._thread.join(timeout=5.0)


def collect_machine_info(zen_bin: Path) -> dict[str, Any]:
    """Capture host load, hardware, and binary versions per benchmark-checklist."""
    uptime_out = subprocess.check_output(["uptime"], text=True).strip()
    zen_sha = "unknown"
    zen_repo = zen_bin.parent.parent / "zenith"
    if (zen_repo / ".git").exists():
        zen_sha = subprocess.check_output(
            ["git", "-C", str(zen_repo), "rev-parse", "--short", "HEAD"], text=True
        ).strip()
    import duckdb
    import pyarrow

    return {
        "platform": platform.platform(),
        "cpu_count": os.cpu_count(),
        "ram_gb": round(psutil.virtual_memory().total / (1024**3), 2),
        "disk_free_gb": round(psutil.disk_usage(".").free / (1024**3), 2),
        "uptime": uptime_out,
        "duckdb_version": duckdb.__version__,
        "pyarrow_version": pyarrow.__version__,
        "zenith_git_sha": zen_sha,
    }


def summarize_measurements(measurements: list[QueryMeasurement]) -> list[dict[str, Any]]:
    """Aggregate repeated measurements into median, min, max, bytes_read, errors, parity."""
    groups: dict[tuple[str, str, str], list[QueryMeasurement]] = defaultdict(list)
    for m in measurements:
        groups[(m.query_name, m.variant, m.engine)].append(m)

    summary: list[dict[str, Any]] = []
    for (qname, variant, engine), items in sorted(groups.items()):
        lats = [m.latency_ms for m in items]
        bytes_list = [m.bytes_read for m in items]
        rows_list = [m.rows_matched for m in items]
        rss_list = [m.rss_mb for m in items if m.rss_mb is not None]
        err_total = sum(m.error_count for m in items)
        parity_all = all(m.parity_ok for m in items)
        s3_gets = [m.s3_requests.get("GET", 0) for m in items]
        s3_heads = [m.s3_requests.get("HEAD", 0) for m in items]
        summary.append(
            {
                "query": qname,
                "variant": variant,
                "engine": engine,
                "runs": len(items),
                "median_ms": round(statistics.median(lats), 2),
                "min_ms": round(min(lats), 2),
                "max_ms": round(max(lats), 2),
                "median_bytes_read": int(statistics.median(bytes_list)),
                "median_s3_get": int(statistics.median(s3_gets)),
                "median_s3_head": int(statistics.median(s3_heads)),
                "rows_matched": int(statistics.median(rows_list)),
                "error_count": err_total,
                "parity_ok": parity_all,
                "median_rss_mb": round(statistics.median(rss_list), 1) if rss_list else None,
            }
        )
    return summary


def format_summary_table(rows: list[dict[str, Any]]) -> str:
    header = (
        f"{'Query':<24} {'Variant':<16} {'Engine':<22} {'Runs':>4} "
        f"{'Med ms':>9} {'Range ms':>17} {'Rows':>6} {'Bytes Read':>12} {'GET/HD':>7} {'Err':>3} {'Par':>3}"
    )
    sep = "-" * len(header)
    lines = [header, sep]
    for r in rows:
        rng = f"{r['min_ms']:.1f}-{r['max_ms']:.1f}"
        gh = f"{r['median_s3_get']}/{r['median_s3_head']}"
        lines.append(
            f"{r['query']:<24} {r['variant']:<16} {r['engine']:<22} {r['runs']:>4} "
            f"{r['median_ms']:>9.2f} {rng:>17} {r['rows_matched']:>6} "
            f"{r['median_bytes_read']:>12,} {gh:>7} {r['error_count']:>3} "
            f"{'OK' if r['parity_ok'] else 'BAD':>3}"
        )
    return "\n".join(lines)


def run_core_baselines(
    *,
    dataset_dir: Path,
    results_path: Path,
    zen_bin: Path,
    preset: str = "dev",
    target_spans: int | None = None,
    seed: int = 20261202,
    iterations: int = 5,
    s3_latency_ms: float = 20.0,
    s3_direct_endpoint: str = "http://127.0.0.1:19000",
    proxy_port: int = 19110,
    shard_rows: int = 5_000,
    log_path: Path | None = None,
) -> dict[str, Any]:
    """Generate (or reuse) dataset, prepare all baselines, run 5+ alternating iterations."""
    manifest_file = dataset_dir / "manifest.json"
    if manifest_file.exists():
        manifest = json.loads(manifest_file.read_text(encoding="utf-8"))
        print(
            f"[dataset] Reusing {dataset_dir}: {manifest['total_spans']} spans, "
            f"{manifest['total_traces']} traces, {manifest['raw_payload_bytes'] / (1024**2):.1f} MB raw"
        )
    else:
        m = generate_dataset(dataset_dir, preset=preset, target_spans=target_spans, seed=seed)
        manifest = json.loads((dataset_dir / "manifest.json").read_text(encoding="utf-8"))
        print(
            f"[dataset] Generated {m.total_spans} spans ({m.total_traces} traces, "
            f"{m.raw_payload_bytes / (1024**2):.1f} MB raw, {m.parquet_bytes / (1024**2):.1f} MB Parquet) "
            f"in {m.generation_seconds}s"
        )

    machine = collect_machine_info(zen_bin)
    print(f"[machine] {machine['platform']} | {machine['cpu_count']} cores | {machine['disk_free_gb']} GB free | {machine['uptime']}")

    # 1. Ground-truth oracle
    t_oracle = time.perf_counter()
    oracle = DuckDBTruthOracle(dataset_dir)
    truth = oracle.compute_all_truth()
    oracle.close()
    print(f"[oracle] Ground truth computed in {time.perf_counter() - t_oracle:.2f}s")

    # 2. Prepare sorted Parquet + Vortex and upload to S3
    fmt_info = prepare_local_sorted_formats(dataset_dir, shard_rows=shard_rows)
    s3_prefix = f"kura-{preset}-{manifest['total_spans']}"
    s3_urls = upload_formats_to_s3(
        dataset_dir,
        s3_endpoint=s3_direct_endpoint,
        bucket="kura-bench",
        prefix=s3_prefix,
    )
    print(
        f"[s3-prep] Uploaded {len(s3_urls['parquet_raw'])} raw parquet, "
        f"{len(s3_urls['parquet_sorted'])} sorted parquet ({fmt_info['parquet_sorted_bytes'] / (1024**2):.2f} MB), "
        f"{len(s3_urls['vortex_sorted'])} sorted vortex ({fmt_info['vortex_sorted_bytes'] / (1024**2):.2f} MB)"
    )

    measurements: list[QueryMeasurement] = []
    zen_ingest_info: dict[str, Any] = {}
    parity_sweep_ok = True

    with BackgroundS3Proxy(upstream_url=s3_direct_endpoint, port=proxy_port) as proxy:
        duck_engines: dict[str, DuckDBS3Baseline] = {
            kind: DuckDBS3Baseline(
                proxy_endpoint=proxy.endpoint,
                bucket="kura-bench",
                prefix=s3_prefix,
                format_kind=kind,
                s3_urls=s3_urls[kind],
            )
            for kind in ("parquet_raw", "parquet_sorted", "vortex_sorted")
        }
        zen = ZenithBaseline(
            zen_bin=zen_bin,
            work_dir=dataset_dir / "zenith_work",
            proxy_endpoint=proxy.endpoint,
            s3_direct_endpoint=s3_direct_endpoint,
            bucket=f"zenith-{preset}",
            http_port=18082,
            grpc_port=15052,
        )
        try:
            zen.reset_storage_and_start()
            parquet_parts = sorted((dataset_dir / "ingest_parquet").glob("part-*.parquet"))
            zen_ingest_info = zen.ingest_parquet_dataset(parquet_parts, batch_rows=500, compact=True)
            print(
                f"[zenith] Ingested {zen_ingest_info['spans_ingested']} spans in {zen_ingest_info['ingest_seconds']}s, "
                f"compacted in {zen_ingest_info['compact'].get('wall_seconds')}s -> "
                f"{zen_ingest_info['segments_count']} seg(s), {zen_ingest_info['segments_bytes'] / (1024**2):.2f} MB "
                f"(peak RSS {zen_ingest_info['peak_rss_mb']} MB)"
            )

            # Canonical fixed targets for alternating timing runs
            late_trace_id = manifest["late_trace_ids"][0]
            normal_trace_id = manifest["sample_trace_ids"][0]
            thread_id = manifest["sample_thread_ids"][0]
            filter_spec = manifest["filter_spec"]
            kw_rare = manifest["fts_keywords"]["rare"]
            kw_med = manifest["fts_keywords"]["medium"]

            # Correctness sweep across ALL 10 sample traces (5 normal + 5 late-arriving) once on Zenith
            for tid in manifest["sample_trace_ids"]:
                m_chk = zen.run_trace_load(
                    tid, truth["traces"][tid], cold=False, latency_ms=0.0, iteration=-1, variant="sweep"
                )
                if not m_chk.parity_ok or m_chk.error_count != 0:
                    parity_sweep_ok = False
                    print(f"[SWEEP FAIL] zenith trace {tid}: {m_chk.parity_diff}")

            # Alternating benchmark runs (iterations rounds, interleaving all 4 engines!)
            engine_order = ["zenith_s3", "parquet_raw", "parquet_sorted", "vortex_sorted"]

            # Warmup connections for warm runs (1 untimed query per engine on each query class)
            print(f"[bench] Running {iterations} alternating rounds (S3 RTT={s3_latency_ms}ms)...")

            # --- Query (a): Full trace load (late-arriving trace) COLD S3 & WARM CACHE ---
            for it in range(iterations):
                for eng in engine_order:
                    if eng == "zenith_s3":
                        m_cold = zen.run_trace_load(
                            late_trace_id,
                            truth["traces"][late_trace_id],
                            cold=True,
                            latency_ms=s3_latency_ms,
                            iteration=it,
                            variant="cold_late_trace",
                        )
                        measurements.append(m_cold)
                        # Immediately run warm query (cache is now hot from cold read!)
                        m_warm = zen.run_trace_load(
                            late_trace_id,
                            truth["traces"][late_trace_id],
                            cold=False,
                            latency_ms=s3_latency_ms,
                            iteration=it,
                            variant="warm_late_trace",
                        )
                        measurements.append(m_warm)
                    else:
                        db = duck_engines[eng]
                        m_cold = db.run_trace_load(
                            late_trace_id,
                            truth["traces"][late_trace_id],
                            warm=False,
                            latency_ms=s3_latency_ms,
                            iteration=it,
                            variant="cold_late_trace",
                        )
                        measurements.append(m_cold)
                        # Ensure warm connection is primed before first timed warm run
                        if it == 0:
                            db.run_trace_load(
                                late_trace_id,
                                truth["traces"][late_trace_id],
                                warm=True,
                                latency_ms=s3_latency_ms,
                                iteration=-1,
                                variant="warmup",
                            )
                        m_warm = db.run_trace_load(
                            late_trace_id,
                            truth["traces"][late_trace_id],
                            warm=True,
                            latency_ms=s3_latency_ms,
                            iteration=it,
                            variant="warm_late_trace",
                        )
                        measurements.append(m_warm)

            # --- Query (b): Metadata filter + top-K newest (COLD S3 & WARM CACHE) ---
            for it in range(iterations):
                for eng in engine_order:
                    if eng == "zenith_s3":
                        measurements.append(
                            zen.run_metadata_filter(
                                filter_spec,
                                truth["metadata_filter_topk"],
                                cold=True,
                                latency_ms=s3_latency_ms,
                                iteration=it,
                                variant="cold",
                            )
                        )
                        measurements.append(
                            zen.run_metadata_filter(
                                filter_spec,
                                truth["metadata_filter_topk"],
                                cold=False,
                                latency_ms=s3_latency_ms,
                                iteration=it,
                                variant="warm",
                            )
                        )
                    else:
                        db = duck_engines[eng]
                        measurements.append(
                            db.run_metadata_filter(
                                filter_spec,
                                truth["metadata_filter_topk"],
                                warm=False,
                                latency_ms=s3_latency_ms,
                                iteration=it,
                                variant="cold",
                            )
                        )
                        if it == 0:
                            db.run_metadata_filter(
                                filter_spec,
                                truth["metadata_filter_topk"],
                                warm=True,
                                latency_ms=s3_latency_ms,
                                iteration=-1,
                                variant="warmup",
                            )
                        measurements.append(
                            db.run_metadata_filter(
                                filter_spec,
                                truth["metadata_filter_topk"],
                                warm=True,
                                latency_ms=s3_latency_ms,
                                iteration=it,
                                variant="warm",
                            )
                        )

            # --- Query (c): FTS across prompt/completion/tool_io + GROUP BY agent (rare & medium, warm & cold) ---
            for level, kw in (("rare", kw_rare), ("medium", kw_med)):
                # Prime warm caches once before the 5 alternating warm runs
                zen.run_fts_group_by(
                    kw, truth["fts_group_by"][level], cold=False, latency_ms=s3_latency_ms, iteration=-1, variant="warmup"
                )
                for eng in ("parquet_raw", "parquet_sorted", "vortex_sorted"):
                    duck_engines[eng].run_fts_group_by(
                        kw, truth["fts_group_by"][level], warm=True, latency_ms=s3_latency_ms, iteration=-1, variant="warmup"
                    )
                for it in range(iterations):
                    for eng in engine_order:
                        if eng == "zenith_s3":
                            measurements.append(
                                zen.run_fts_group_by(
                                    kw,
                                    truth["fts_group_by"][level],
                                    cold=False,
                                    latency_ms=s3_latency_ms,
                                    iteration=it,
                                    variant=f"warm_{level}",
                                )
                            )
                        else:
                            measurements.append(
                                duck_engines[eng].run_fts_group_by(
                                    kw,
                                    truth["fts_group_by"][level],
                                    warm=True,
                                    latency_ms=s3_latency_ms,
                                    iteration=it,
                                    variant=f"warm_{level}",
                                )
                            )
                # Also run Cold S3 on rare FTS so cold-read amplification is measured directly
                if level == "rare":
                    for it in range(iterations):
                        for eng in engine_order:
                            if eng == "zenith_s3":
                                measurements.append(
                                    zen.run_fts_group_by(
                                        kw,
                                        truth["fts_group_by"][level],
                                        cold=True,
                                        latency_ms=s3_latency_ms,
                                        iteration=it,
                                        variant="cold_rare",
                                    )
                                )
                            else:
                                measurements.append(
                                    duck_engines[eng].run_fts_group_by(
                                        kw,
                                        truth["fts_group_by"][level],
                                        warm=False,
                                        latency_ms=s3_latency_ms,
                                        iteration=it,
                                        variant="cold_rare",
                                    )
                                )

            # --- Query (d): Reconstruct multi-turn thread across multiple traces (COLD & WARM) ---
            for it in range(iterations):
                for eng in engine_order:
                    if eng == "zenith_s3":
                        measurements.append(
                            zen.run_thread_reconstruct(
                                thread_id,
                                truth["threads"][thread_id],
                                cold=True,
                                latency_ms=s3_latency_ms,
                                iteration=it,
                                variant="cold",
                            )
                        )
                        measurements.append(
                            zen.run_thread_reconstruct(
                                thread_id,
                                truth["threads"][thread_id],
                                cold=False,
                                latency_ms=s3_latency_ms,
                                iteration=it,
                                variant="warm",
                            )
                        )
                    else:
                        db = duck_engines[eng]
                        measurements.append(
                            db.run_thread_reconstruct(
                                thread_id,
                                truth["threads"][thread_id],
                                warm=False,
                                latency_ms=s3_latency_ms,
                                iteration=it,
                                variant="cold",
                            )
                        )
                        if it == 0:
                            db.run_thread_reconstruct(
                                thread_id,
                                truth["threads"][thread_id],
                                warm=True,
                                latency_ms=s3_latency_ms,
                                iteration=-1,
                                variant="warmup",
                            )
                        measurements.append(
                            db.run_thread_reconstruct(
                                thread_id,
                                truth["threads"][thread_id],
                                warm=True,
                                latency_ms=s3_latency_ms,
                                iteration=it,
                                variant="warm",
                            )
                        )

            # Also run Query (e) OTLP freshness directly against the live Zenith instance!
            otlp_zenith = run_otlp_freshness_zenith(zen, iterations=iterations, s3_latency_ms=s3_latency_ms)
            otlp_duckdb = run_otlp_freshness_duckdb_s3(
                proxy_endpoint=proxy.endpoint,
                s3_direct_endpoint=s3_direct_endpoint,
                iterations=iterations,
                s3_latency_ms=s3_latency_ms,
            )
        finally:
            zen.close()
            for db in duck_engines.values():
                db.close()

    summary = summarize_measurements(measurements)
    print("\n" + format_summary_table(summary))
    print(
        f"\n[otlp-freshness] zenith median={otlp_zenith['median_ms']}ms "
        f"(range {otlp_zenith['min_ms']}-{otlp_zenith['max_ms']}ms, protobuf_supported={otlp_zenith['otlp_protobuf_probe']['supported']}, "
        f"err={otlp_zenith['error_count']}, parity={otlp_zenith['parity_ok']})"
    )
    print(
        f"[otlp-freshness] duckdb-s3-microbatch median={otlp_duckdb['median_ms']}ms "
        f"(range {otlp_duckdb['min_ms']}-{otlp_duckdb['max_ms']}ms, "
        f"err={otlp_duckdb['error_count']}, parity={otlp_duckdb['parity_ok']})"
    )

    payload = {
        "machine": machine,
        "manifest": manifest,
        "format_prep": fmt_info,
        "zenith_ingest": zen_ingest_info,
        "parity_sweep_ok": parity_sweep_ok,
        "s3_latency_ms": s3_latency_ms,
        "iterations": iterations,
        "summary": summary,
        "otlp_freshness": {"zenith": otlp_zenith, "duckdb_s3": otlp_duckdb},
        "raw_measurements": [m.to_dict() for m in measurements],
    }
    results_path.parent.mkdir(parents=True, exist_ok=True)
    results_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")

    if log_path is not None:
        any_err = sum(r["error_count"] for r in summary)
        all_par = all(r["parity_ok"] for r in summary) and parity_sweep_ok
        append_log(
            log_path,
            f"baseline-{preset}",
            f"Ran {iterations} alternating rounds on {manifest['total_spans']} spans (S3 RTT {s3_latency_ms}ms) across Zenith + DuckDB Parquet(raw/sorted) + Vortex(sorted)",
            "Measure cold S3 vs warm cache performance and storage amplification with exact oracle parity",
            str(results_path),
            f"errors={any_err} parity={'ALL_OK' if all_par else 'FAILED'} zenith_seg_mb={zen_ingest_info.get('segments_bytes', 0)/(1024**2):.1f} pq_sorted_mb={fmt_info['parquet_sorted_bytes']/(1024**2):.1f} vx_sorted_mb={fmt_info['vortex_sorted_bytes']/(1024**2):.1f}",
        )
    return payload


def run_stress_and_faults(
    *,
    work_dir: Path,
    results_path: Path,
    zen_bin: Path,
    stress_mb: int = 200,
    s3_latency_ms: float = 20.0,
    s3_direct_endpoint: str = "http://127.0.0.1:19000",
    proxy_port: int = 19112,
    log_path: Path | None = None,
) -> dict[str, Any]:
    """Run Query (f) 200 MB memory stress suite and S3/SIGKILL fault-injection suite."""
    with BackgroundS3Proxy(upstream_url=s3_direct_endpoint, port=proxy_port) as proxy:
        stress = run_stress_200mb_suite(
            stress_dir=work_dir / "stress_200mb",
            zen_bin=zen_bin,
            proxy_endpoint=proxy.endpoint,
            s3_direct_endpoint=s3_direct_endpoint,
            target_bytes=stress_mb * 1024 * 1024,
            s3_latency_ms=s3_latency_ms,
        )
        faults = run_fault_injection_suite(
            zen_bin=zen_bin,
            proxy_endpoint=proxy.endpoint,
            s3_direct_endpoint=s3_direct_endpoint,
        )

    payload = {"stress_200mb": stress, "fault_injection": faults}
    results_path.parent.mkdir(parents=True, exist_ok=True)
    results_path.write_text(json.dumps(payload, indent=2), encoding="utf-8")

    if log_path is not None:
        z_s = stress["engines"].get("zenith_s3", {})
        p_s = stress["engines"].get("duckdb_parquet", {})
        v_s = stress["engines"].get("duckdb_vortex", {})
        append_log(
            log_path,
            "stress-200mb",
            f"Ran {stress_mb}MB single-trace memory ceiling test across Zenith, DuckDB Parquet, DuckDB Vortex",
            "Verify peak RSS and cold load behavior on jumbo single-trace fixture",
            str(results_path),
            f"zenith_rss={z_s.get('cold_query_peak_rss_mb', z_s.get('ingest_compact_peak_rss_mb'))}MB(par={z_s.get('parity_ok')}) pq_rss={p_s.get('peak_rss_mb')}MB(par={p_s.get('parity_ok')}) vx_rss={v_s.get('peak_rss_mb')}MB(par={v_s.get('parity_ok')})",
        )
        f_summary = " ".join(f"{k}={'PASS' if v['passed'] else 'FAIL'}" for k, v in faults.items())
        append_log(
            log_path,
            "fault-injection",
            "Tested Zenith against S3 PUT HTTP 500, S3 PUT TCP drop, and mid-ingest writer SIGKILL",
            "Prove durability and atomic error handling under storage/process faults",
            str(results_path),
            f_summary,
        )
    return payload
