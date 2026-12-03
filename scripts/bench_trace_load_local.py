#!/usr/bin/env python3
"""Warm trace/thread load latency and throughput for one or more Kura binaries (local, no Docker).

Ingests a frozen Phase 1 dataset once (with the first binary) into a local `--data-dir`, then
starts each binary read-write on that same directory in alternating rounds and measures:

- warm latency of `GET /v1/traces/{id}` and `GET /v1/threads/{id}` over the manifest's sample ids
  (median per request, each id requested `--iterations` times after one warm-up);
- throughput and p50/p99 of trace loads with `--clients` concurrent clients for `--load-seconds`.

A SHA-256 over every response body is printed per binary: equal digests mean identical answers.

    uv run scripts/bench_trace_load_local.py --dataset-dir .data/medium \\
        --bin base=/path/to/old/kura --bin new=.cache/.bin/kura
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import statistics
import subprocess
import tempfile
import threading
import time
from pathlib import Path
from typing import Any

import httpx
import pyarrow.parquet as pq


def start(bin_path: Path, data_dir: Path, port: int) -> subprocess.Popen[bytes]:
    env = dict(os.environ)
    env.setdefault("RUST_LOG", "warn,kura::access=off")
    proc = subprocess.Popen(
        [str(bin_path), "--listen", f"127.0.0.1:{port}", "--data-dir", str(data_dir), "--max-concurrent-queries", "64"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        env=env,
    )
    deadline = time.perf_counter() + 60
    while time.perf_counter() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"{bin_path} exited with code {proc.returncode}")
        try:
            if httpx.get(f"http://127.0.0.1:{port}/v1/readyz", timeout=2.0).status_code == 200:
                return proc
        except httpx.HTTPError:
            pass
        time.sleep(0.05)
    raise TimeoutError("kura did not become ready")


def stop(proc: subprocess.Popen[bytes]) -> None:
    proc.terminate()
    proc.wait(timeout=60)


def ingest(client: httpx.Client, files: list[Path]) -> None:
    pending: list[dict[str, Any]] = []
    pending_bytes = batches = 0
    for pfile in files:
        pf = pq.ParquetFile(pfile)
        for rg in range(pf.num_row_groups):
            for row in pf.read_row_group(rg).to_pylist():
                est = sum(len(row[c] or "") for c in ("prompt", "completion", "tool_io_text")) + 512
                if pending and (len(pending) >= 2_000 or pending_bytes + est > 32 << 20):
                    client.post("/v1/ingest", json={"batch_id": f"bulk-{batches:05d}", "spans": pending}).raise_for_status()
                    batches, pending, pending_bytes = batches + 1, [], 0
                pending.append(row)
                pending_bytes += est
    if pending:
        client.post("/v1/ingest", json={"batch_id": f"bulk-{batches:05d}", "spans": pending}).raise_for_status()
    client.post("/v1/compact").raise_for_status()


def measure(base: str, paths: list[str], iterations: int) -> tuple[float, str]:
    digest = hashlib.sha256()
    per_request = []
    with httpx.Client(base_url=base, timeout=120.0) as c:
        for p in paths:
            r = c.get(p)
            r.raise_for_status()
            digest.update(r.content)
            samples = []
            for _ in range(iterations):
                t0 = time.perf_counter()
                c.get(p).raise_for_status()
                samples.append((time.perf_counter() - t0) * 1000.0)
            per_request.append(statistics.median(samples))
    return statistics.median(per_request), digest.hexdigest()[:16]


def load(base: str, paths: list[str], clients: int, seconds: float) -> dict[str, float]:
    lat: list[float] = []
    lock = threading.Lock()
    stop_at = time.perf_counter() + seconds

    def worker(k: int) -> None:
        mine = []
        with httpx.Client(base_url=base, timeout=120.0) as c:
            i = k
            while time.perf_counter() < stop_at:
                t0 = time.perf_counter()
                c.get(paths[i % len(paths)]).raise_for_status()
                mine.append((time.perf_counter() - t0) * 1000.0)
                i += 1
        with lock:
            lat.extend(mine)

    threads = [threading.Thread(target=worker, args=(k,)) for k in range(clients)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    lat.sort()
    if not lat:
        return {"qps": 0.0, "p50_ms": 0.0, "p99_ms": 0.0}
    return {
        "qps": len(lat) / seconds,
        "p50_ms": lat[len(lat) // 2],
        "p99_ms": lat[min(len(lat) - 1, int(len(lat) * 0.99))],
    }


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dataset-dir", type=Path, default=Path(".data/medium"))
    ap.add_argument("--bin", action="append", required=True, metavar="LABEL=PATH")
    ap.add_argument("--port", type=int, default=18199)
    ap.add_argument("--iterations", type=int, default=7)
    ap.add_argument("--rounds", type=int, default=3)
    ap.add_argument("--clients", type=int, default=8)
    ap.add_argument("--load-seconds", type=float, default=5.0)
    ap.add_argument("--results", type=Path, default=None)
    args = ap.parse_args()

    bins = [(x.split("=", 1)[0], Path(x.split("=", 1)[1]).resolve()) for x in args.bin]
    manifest = json.loads((args.dataset_dir / "manifest.json").read_text(encoding="utf-8"))
    files = [args.dataset_dir / p if not Path(p).is_absolute() else Path(p) for p in manifest["parquet_files"]]
    files = [f if f.exists() else args.dataset_dir / f.name for f in files]
    traces = [f"/v1/traces/{t}" for t in manifest["sample_trace_ids"]]
    threads = [f"/v1/threads/{t}" for t in manifest["sample_thread_ids"]]
    base = f"http://127.0.0.1:{args.port}"
    out: dict[str, dict[str, Any]] = {label: {"trace_ms": [], "thread_ms": [], "qps": [], "p50_ms": [], "p99_ms": []} for label, _ in bins}

    with tempfile.TemporaryDirectory(prefix="kura-trace-load-") as tmp:
        data_dir = Path(tmp) / "data"
        proc = start(bins[0][1], data_dir, args.port)
        try:
            with httpx.Client(base_url=base, timeout=900.0) as c:
                ingest(c, files)
        finally:
            stop(proc)
        for _ in range(args.rounds):
            for label, path in bins:
                proc = start(path, data_dir, args.port)
                try:
                    t_ms, t_sha = measure(base, traces, args.iterations)
                    th_ms, th_sha = measure(base, threads, args.iterations)
                    ld = load(base, traces, args.clients, args.load_seconds)
                finally:
                    stop(proc)
                o = out[label]
                o["trace_ms"].append(t_ms)
                o["thread_ms"].append(th_ms)
                for key in ("qps", "p50_ms", "p99_ms"):
                    o[key].append(ld[key])
                o["sha"] = f"{t_sha}/{th_sha}"

    print(f"{len(traces)} traces, {len(threads)} threads, {args.rounds} rounds; latency = best round, load = {args.clients} clients")
    print(f"{'binary':<10}{'trace ms':>10}{'thread ms':>11}{'load qps':>10}{'p50 ms':>8}{'p99 ms':>8}  responses sha256")
    summary = {}
    for label, _ in bins:
        o = out[label]
        row = {
            "trace_ms": round(min(o["trace_ms"]), 2), "thread_ms": round(min(o["thread_ms"]), 2),
            "qps": round(max(o["qps"]), 1), "p50_ms": round(min(o["p50_ms"]), 2), "p99_ms": round(min(o["p99_ms"]), 2),
            "sha": o["sha"],
        }  # fmt: skip
        summary[label] = row
        print(f"{label:<10}{row['trace_ms']:>10.2f}{row['thread_ms']:>11.2f}{row['qps']:>10.1f}{row['p50_ms']:>8.2f}{row['p99_ms']:>8.2f}  {row['sha']}")
    if args.results:
        args.results.parent.mkdir(parents=True, exist_ok=True)
        args.results.write_text(json.dumps(summary, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
