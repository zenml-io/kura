#!/usr/bin/env python3
"""Phase 1 dataset in local `--data-dir` mode: storage footprint + search-hit latency (no Docker).

Ingests a frozen Phase 1 dataset (`uv run kura-bench generate ...`) with the same arrival-ordered
2,000-span batches as `kura-bench run-kura`, compacts, and reports:

- the storage breakdown (`/v1/stats`): total / Parquet / FTS / filter / routes bytes;
- `POST /v1/search` latency for the three frozen FTS keywords, as a count and as
  count + newest 20 hits with snippets (the path a UI needs).

Shared-context prompts make Phase 1 the dataset where Parquet page layout changes move storage the
most, so run this next to `bench_complex_search.py` (Bench v2) for every layout or read-path change.

    uv run scripts/bench_phase1_local.py --dataset-dir .data/medium
"""

from __future__ import annotations

import argparse
import json
import statistics
import subprocess
import tempfile
import time
from pathlib import Path
from typing import Any

import httpx
import pyarrow.parquet as pq


def wait_ready(base: str, proc: subprocess.Popen[bytes], timeout_s: float = 30.0) -> None:
    deadline = time.perf_counter() + timeout_s
    while time.perf_counter() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"kura exited early with code {proc.returncode}")
        try:
            if httpx.get(f"{base}/v1/readyz", timeout=2.0).status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.05)
    raise TimeoutError("kura did not become ready")


def ingest(client: httpx.Client, files: list[Path], batch_rows: int, max_batch_bytes: int) -> int:
    sent = 0
    batches = 0
    pending: list[dict[str, Any]] = []
    pending_bytes = 0

    def flush() -> None:
        nonlocal sent, batches, pending, pending_bytes
        if not pending:
            return
        r = client.post("/v1/ingest", json={"batch_id": f"bulk-{batches:05d}", "spans": pending})
        r.raise_for_status()
        sent += len(pending)
        batches += 1
        pending = []
        pending_bytes = 0

    for pfile in files:
        pf = pq.ParquetFile(pfile)
        for rg in range(pf.num_row_groups):
            for row in pf.read_row_group(rg).to_pylist():
                est = sum(len(row[c] or "") for c in ("prompt", "completion", "tool_io_text")) + 512
                if pending and (len(pending) >= batch_rows or pending_bytes + est > max_batch_bytes):
                    flush()
                pending.append(row)
                pending_bytes += est
    flush()
    return sent


def timed(client: httpx.Client, body: dict[str, Any], iterations: int) -> tuple[float, dict[str, Any]]:
    samples = []
    out: dict[str, Any] = {}
    for _ in range(iterations):
        t0 = time.perf_counter()
        r = client.post("/v1/search", json=body)
        samples.append((time.perf_counter() - t0) * 1000.0)
        r.raise_for_status()
        out = r.json()
    return statistics.median(samples), out


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dataset-dir", type=Path, default=Path(".data/medium"))
    ap.add_argument("--bin", type=Path, default=Path(".cache/.bin/kura"))
    ap.add_argument("--port", type=int, default=18197)
    ap.add_argument("--iterations", type=int, default=7)
    ap.add_argument("--results", type=Path, default=None)
    args = ap.parse_args()

    manifest = json.loads((args.dataset_dir / "manifest.json").read_text(encoding="utf-8"))
    files = [args.dataset_dir / p if not Path(p).is_absolute() else Path(p) for p in manifest["parquet_files"]]
    files = [f if f.exists() else args.dataset_dir / f.name for f in files]
    base = f"http://127.0.0.1:{args.port}"

    with tempfile.TemporaryDirectory(prefix="kura-phase1-") as tmp:
        log = open(Path(tmp) / "kura.log", "wb")
        proc = subprocess.Popen(
            [str(args.bin), "--listen", f"127.0.0.1:{args.port}", "--data-dir", str(Path(tmp) / "data")],
            stdout=log,
            stderr=subprocess.STDOUT,
        )
        try:
            wait_ready(base, proc)
            with httpx.Client(base_url=base, timeout=600.0) as client:
                t0 = time.perf_counter()
                sent = ingest(client, files, 2_000, 32 * 1024 * 1024)
                ingest_s = time.perf_counter() - t0
                t0 = time.perf_counter()
                client.post("/v1/compact").raise_for_status()
                compact_s = time.perf_counter() - t0
                stats = client.get("/v1/stats").json()

                queries = []
                for label, kw in manifest["fts_keywords"].items():
                    count_ms, c = timed(client, {"q": kw, "limit": 0}, args.iterations)
                    hits_ms, h = timed(client, {"q": kw, "limit": 20}, args.iterations)
                    queries.append(
                        {
                            "keyword": label,
                            "matches": c.get("total_matches"),
                            "count_ms": round(count_ms, 2),
                            "count_top20_ms": round(hits_ms, 2),
                            "hits_returned": len(h.get("hits", [])),
                            "newest_hit_ids": [x["span_id"] for x in h.get("hits", [])],
                        }
                    )
        finally:
            proc.terminate()
            proc.wait(timeout=30)
            log.close()

    mb = 1024 * 1024
    result = {
        "spans": sent,
        "ingest_seconds": round(ingest_s, 2),
        "compact_seconds": round(compact_s, 2),
        "live_runs": stats["live_runs"],
        "total_mb": round(stats["total_object_bytes"] / mb, 3),
        "parquet_mb": round(stats["parquet_bytes"] / mb, 3),
        "fts_mb": round(stats["fts_bytes"] / mb, 3),
        "filter_mb": round(stats["filter_bytes"] / mb, 3),
        "routes_mb": round(stats["routes_bytes"] / mb, 3),
        "queries": queries,
    }
    print(
        f"Phase 1 local: {sent:,} spans | ingest={ingest_s:.1f}s compact={compact_s:.1f}s | "
        f"total={result['total_mb']:.2f} MB (parquet={result['parquet_mb']:.2f}, fts={result['fts_mb']:.2f})"
    )
    for q in queries:
        print(
            f"  {q['keyword']:<7} matches={q['matches']:<7} count={q['count_ms']:>8.2f} ms   "
            f"count+top20={q['count_top20_ms']:>8.2f} ms"
        )
    if args.results:
        args.results.parent.mkdir(parents=True, exist_ok=True)
        args.results.write_text(json.dumps(result, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
