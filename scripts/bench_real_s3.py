#!/usr/bin/env python3
"""Kura against a real object store (S3, R2, GCS-S3, ...): no proxy, no simulated latency.

Ingests a frozen Phase 1 dataset (`uv run kura-bench generate ...`) into a fresh prefix of a real
bucket, compacts, and measures the four Phase 1 queries plus search count + newest 20 hits:

- cold: a fresh Kura process with no disk cache answers the query once (process start and
  `CURRENT` load are reported separately as `startup_ms`);
- warm: the same process answers it again (median of `--iterations`).

Object-store cost per query comes from Kura's own counters (`kura_s3_range_gets_total`,
`kura_s3_range_bytes_total` on `/metrics`), which count every range GET issued on a cache miss.
They do not include the `CURRENT` read at process start.

Credentials are read from KURA_S3_ACCESS_KEY / KURA_S3_SECRET_KEY and never printed.

    KURA_S3_ACCESS_KEY=... KURA_S3_SECRET_KEY=... uv run scripts/bench_real_s3.py \\
        --endpoint https://<account>.r2.cloudflarestorage.com --region auto \\
        --bucket my-bench-bucket --dataset-dir .data/medium
"""

from __future__ import annotations

import argparse
import json
import os
import statistics
import subprocess
import tempfile
import time
import uuid
from pathlib import Path
from typing import Any, Callable

import httpx
import pyarrow.parquet as pq


class Kura:
    def __init__(self, args: argparse.Namespace, prefix: str, log_dir: Path) -> None:
        self.base = f"http://127.0.0.1:{args.port}"
        self.cmd = [
            str(args.bin), "--listen", f"127.0.0.1:{args.port}",
            "--s3-endpoint", args.endpoint, "--s3-region", args.region,
            "--s3-bucket", args.bucket, "--s3-prefix", prefix,
        ]  # fmt: skip
        self.log_dir = log_dir
        self.proc: subprocess.Popen[bytes] | None = None
        self.client = httpx.Client(base_url=self.base, timeout=900.0)

    def start(self) -> float:
        """Start a fresh process (empty RAM cache, no disk cache); return ms until ready."""
        self.stop()
        t0 = time.perf_counter()
        log = open(self.log_dir / "kura.log", "ab")
        self.proc = subprocess.Popen(self.cmd, stdout=log, stderr=subprocess.STDOUT)
        while True:
            if self.proc.poll() is not None:
                raise RuntimeError(f"kura exited with code {self.proc.returncode}; see {log.name}")
            try:
                if self.client.get("/v1/readyz", timeout=2.0).status_code == 200:
                    return (time.perf_counter() - t0) * 1000.0
            except httpx.HTTPError:
                pass
            if time.perf_counter() - t0 > 120:
                raise TimeoutError("kura did not become ready")
            time.sleep(0.01)

    def stop(self) -> None:
        if self.proc is not None:
            self.proc.terminate()
            self.proc.wait(timeout=60)
            self.proc = None

    def s3_counters(self) -> tuple[int, int]:
        gets = nbytes = 0
        for line in self.client.get("/metrics").text.splitlines():
            if line.startswith("kura_s3_range_gets_total "):
                gets = int(float(line.split()[1]))
            elif line.startswith("kura_s3_range_bytes_total "):
                nbytes = int(float(line.split()[1]))
        return gets, nbytes


def result_rows(r: httpx.Response) -> int:
    """Rows a response carries, to compare engines: NDJSON lines, or the match total for counts."""
    try:
        body = r.json()
    except ValueError:
        return sum(1 for line in r.text.splitlines() if line.strip())
    if isinstance(body, dict) and "total_matches" in body:
        return int(body["total_matches"])
    if isinstance(body, list):
        return sum(int(x.get("match_count", 1)) for x in body) if body and "match_count" in body[0] else len(body)
    return 1


def ingest(k: Kura, files: list[Path], batch_rows: int = 2_000, max_bytes: int = 32 << 20) -> tuple[int, float]:
    sent = batches = 0
    pending: list[dict[str, Any]] = []
    pending_bytes = 0
    t0 = time.perf_counter()

    def flush() -> None:
        nonlocal sent, batches, pending, pending_bytes
        if pending:
            k.client.post("/v1/ingest", json={"batch_id": f"bulk-{batches:05d}", "spans": pending}).raise_for_status()
            sent += len(pending)
            batches += 1
            pending, pending_bytes = [], 0

    for pfile in files:
        pf = pq.ParquetFile(pfile)
        for rg in range(pf.num_row_groups):
            for row in pf.read_row_group(rg).to_pylist():
                est = sum(len(row[c] or "") for c in ("prompt", "completion", "tool_io_text")) + 512
                if pending and (len(pending) >= batch_rows or pending_bytes + est > max_bytes):
                    flush()
                pending.append(row)
                pending_bytes += est
    flush()
    return sent, time.perf_counter() - t0


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--endpoint", required=True)
    ap.add_argument("--bucket", required=True)
    ap.add_argument("--region", default="us-east-1")
    ap.add_argument("--prefix", default=None, help="Key prefix (default: a fresh kura-bench-<uuid>)")
    ap.add_argument("--reuse", action="store_true", help="Skip ingest: --prefix already holds the dataset")
    ap.add_argument("--dataset-dir", type=Path, default=Path(".data/medium"))
    ap.add_argument("--bin", type=Path, default=Path(".cache/.bin/kura"))
    ap.add_argument("--port", type=int, default=18198)
    ap.add_argument("--iterations", type=int, default=5)
    ap.add_argument("--results", type=Path, default=None)
    args = ap.parse_args()
    for var in ("KURA_S3_ACCESS_KEY", "KURA_S3_SECRET_KEY"):
        if not os.environ.get(var):
            raise SystemExit(f"{var} must be set")

    manifest = json.loads((args.dataset_dir / "manifest.json").read_text(encoding="utf-8"))
    files = [args.dataset_dir / p for p in manifest["parquet_files"]]
    prefix = args.prefix or f"kura-bench-{uuid.uuid4().hex[:12]}"
    trace_id, thread_id = manifest["sample_trace_ids"][0], manifest["sample_thread_ids"][0]
    kw = manifest["fts_keywords"]["rare"]

    queries: list[tuple[str, Callable[[httpx.Client], httpx.Response]]] = [
        ("trace_load", lambda c: c.get(f"/v1/traces/{trace_id}")),
        ("metadata_filter", lambda c: c.post("/v1/spans/filter", json=manifest["filter_spec"])),
        ("fts_count_by_agent", lambda c: c.get("/v1/search/count-by-agent", params={"q": kw})),
        ("thread_reconstruct", lambda c: c.get(f"/v1/threads/{thread_id}")),
        ("search_count_top20", lambda c: c.post("/v1/search", json={"q": kw, "limit": 20})),
    ]

    with tempfile.TemporaryDirectory(prefix="kura-real-s3-") as tmp:
        k = Kura(args, prefix, Path(tmp))
        try:
            out: dict[str, Any] = {"endpoint_host": httpx.URL(args.endpoint).host, "prefix": prefix}
            k.start()
            if not args.reuse:
                sent, ingest_s = ingest(k, files)
                t0 = time.perf_counter()
                k.client.post("/v1/compact").raise_for_status()
                out.update(spans=sent, ingest_seconds=round(ingest_s, 2), compact_seconds=round(time.perf_counter() - t0, 2))
            stats = k.client.get("/v1/stats").json()
            out.update(live_runs=stats["live_runs"], total_object_bytes=stats["total_object_bytes"])

            rows = []
            for name, fn in queries:
                cold_ms, cold_gets, cold_bytes, startup, warm_ms, sizes = [], [], [], [], [], set()
                for _ in range(args.iterations):
                    startup.append(k.start())
                    g0, b0 = k.s3_counters()
                    t0 = time.perf_counter()
                    r = fn(k.client)
                    cold_ms.append((time.perf_counter() - t0) * 1000.0)
                    r.raise_for_status()
                    g1, b1 = k.s3_counters()
                    cold_gets.append(g1 - g0)
                    cold_bytes.append(b1 - b0)
                    sizes.add(len(r.content))
                    n_rows = result_rows(r)
                    t0 = time.perf_counter()
                    fn(k.client).raise_for_status()
                    warm_ms.append((time.perf_counter() - t0) * 1000.0)
                    g2, _ = k.s3_counters()
                    assert g2 == g1, f"{name}: warm repeat issued {g2 - g1} S3 GETs"
                assert len(sizes) == 1, f"{name}: response size changed between iterations: {sizes}"
                rows.append(
                    {
                        "query": name,
                        "cold_ms": round(statistics.median(cold_ms), 2),
                        "cold_ms_min": round(min(cold_ms), 2),
                        "cold_ms_max": round(max(cold_ms), 2),
                        "cold_range_gets": int(statistics.median(cold_gets)),
                        "cold_range_bytes": int(statistics.median(cold_bytes)),
                        "warm_ms": round(statistics.median(warm_ms), 2),
                        "startup_ms": round(statistics.median(startup), 2),
                        "response_bytes": sizes.pop(),
                        "result_rows": n_rows,
                    }
                )
            out["queries"] = rows
        finally:
            k.stop()

    print(json.dumps({key: v for key, v in out.items() if key != "queries"}))
    print(f"{'query':<22}{'cold ms (min-max)':>26}{'GETs':>6}{'bytes':>12}{'warm ms':>10}{'startup ms':>12}{'rows':>8}")
    for r in out["queries"]:
        span = f"{r['cold_ms']:.1f} ({r['cold_ms_min']:.0f}-{r['cold_ms_max']:.0f})"
        print(f"{r['query']:<22}{span:>26}{r['cold_range_gets']:>6}{r['cold_range_bytes']:>12}{r['warm_ms']:>10.2f}{r['startup_ms']:>12.1f}{r['result_rows']:>8}")
    if args.results:
        args.results.parent.mkdir(parents=True, exist_ok=True)
        args.results.write_text(json.dumps(out, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
