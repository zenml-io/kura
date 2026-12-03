#!/usr/bin/env python3
"""Measure `CURRENT` manifest growth and per-commit / per-query cost as live runs accumulate.

Local --data-dir mode (CAS = local file). Builds many WAL runs whose Bloom filters are
sized like real compacted runs (thousands of distinct traces/threads per run), with background
compaction disabled, and at checkpoints measures:
  - CURRENT size on disk
  - latency of a 1-span ingest commit (rewrites CURRENT)
  - latency of a warm exact-count search and a trace lookup (fan-out over live runs)

    uv run scripts/bench_manifest_scale.py [--bin .cache/.bin/kura] [--traces-per-run 3000]
"""
import argparse
import json
import statistics
import subprocess
import tempfile
import time
import urllib.request
from pathlib import Path

_ap = argparse.ArgumentParser(description=__doc__)
_ap.add_argument("--bin", default=".cache/.bin/kura")
_ap.add_argument("--data-dir", default=None, help="Scratch data dir (default: fresh temp dir)")
_ap.add_argument("--traces-per-run", type=int, default=3000)
_ap.add_argument("--results", default=None)
_args = _ap.parse_args()
BIN = _args.bin
DATA = Path(_args.data_dir or tempfile.mkdtemp(prefix="kura-manifest-scale-"))
TRACES_PER_RUN = _args.traces_per_run
CHECKPOINTS = [1, 10, 50, 100, 200, 400, 800, 1200]
PORT = 18140


def http(url, payload=None, method=None):
    data = json.dumps(payload).encode() if payload is not None else None
    req = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json"} if data else {},
                                 method=method or ("POST" if data else "GET"))
    with urllib.request.urlopen(req, timeout=300) as r:
        return json.loads(r.read())


def span(i, trace, thread, ts):
    return {
        "trace_id": f"{trace:032x}", "span_id": f"{i + 1:016x}", "thread_id": f"th-{thread}",
        "turn_index": 0, "agent": "a", "name": "llm", "span_type": "llm", "status": "ok",
        "start_time_ms": ts, "end_time_ms": ts + 5, "prompt": f"marker{i % 97} hello",
    }


proc = subprocess.Popen([BIN, "--data-dir", str(DATA), "--listen", f"127.0.0.1:{PORT}",
                         "--auto-compact-wal-runs", "0"], stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
base = f"http://127.0.0.1:{PORT}"
for _ in range(200):
    try:
        urllib.request.urlopen(base + "/v1/healthz", timeout=1)
        break
    except Exception:
        time.sleep(0.05)
try:
    runs = 0
    sid = 0
    trace = 1
    ts = 1_790_000_000_000
    rows = []
    print(f"data dir: {DATA}", flush=True)
    for cp in CHECKPOINTS:
        t_build = time.perf_counter()
        while runs < cp:
            spans = []
            for k in range(TRACES_PER_RUN):
                spans.append(span(sid, trace, trace, ts))
                sid += 1
                trace += 1
                ts += 1
            http(base + "/v1/ingest", {"batch_id": f"r{runs}", "spans": spans})
            runs += 1
        build_s = time.perf_counter() - t_build
        cur = (DATA / "kura" / "CURRENT").stat().st_size
        commit = []
        for j in range(5):
            t0 = time.perf_counter()
            http(base + "/v1/ingest", {"batch_id": f"probe-{cp}-{j}", "spans": [span(sid, trace, trace, ts)]})
            commit.append((time.perf_counter() - t0) * 1000)
            sid += 1
            trace += 1
            ts += 1
            runs += 1
        q = {"q": "marker42", "limit": 0, "count": "exact"}
        http(base + "/v1/search", q)
        search = []
        for _ in range(3):
            t0 = time.perf_counter()
            http(base + "/v1/search", q)
            search.append((time.perf_counter() - t0) * 1000)
        tid = f"{(trace // 2):032x}"
        lookup = []
        for _ in range(3):
            t0 = time.perf_counter()
            http(base + f"/v1/traces/{tid}")
            lookup.append((time.perf_counter() - t0) * 1000)
        row = {
            "live_runs": runs, "current_mb": round(cur / 1e6, 3), "bytes_per_run": round(cur / runs),
            "commit_ms_p50": round(statistics.median(commit), 1), "search_ms_p50": round(statistics.median(search), 1),
            "trace_lookup_ms_p50": round(statistics.median(lookup), 1), "build_s": round(build_s, 1),
        }
        rows.append(row)
        print(json.dumps(row), flush=True)
    if _args.results:
        Path(_args.results).write_text(json.dumps({"traces_per_run": TRACES_PER_RUN, "rows": rows}, indent=2))
finally:
    proc.terminate()
    proc.wait()
