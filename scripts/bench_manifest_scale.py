#!/usr/bin/env python3
"""Measure `CURRENT` manifest growth and per-commit / per-query cost as live runs accumulate.

Local --data-dir mode (CAS = local file). Builds many WAL runs whose Bloom filters are
sized like real compacted runs (thousands of distinct traces/threads per run), with background
compaction disabled, and at checkpoints measures:
  - CURRENT size on disk (and bytes per live run)
  - latency of a 1-span ingest commit (rewrites CURRENT), one client at a time
  - single-writer commit throughput: `--commit-clients` clients each sending 1-span ingests at
    once (every commit still goes through the writer's one `publish_gate`)
  - latency of a warm exact-count search and a warm trace lookup (fan-out over live runs)
  - cold-start trace lookup: restart the server, then time the first lookup (the server must
    first have the Bloom filters of every run whose trace-id range can hold the trace, from
    `CURRENT` or from each run's `routes` extent; trace ids here rise monotonically, so each
    run covers its own range and few frames are read)

    uv run scripts/bench_manifest_scale.py [--bin .cache/.bin/kura] [--traces-per-run 3000]
"""
import argparse
import json
import statistics
import subprocess
import tempfile
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

_ap = argparse.ArgumentParser(description=__doc__)
_ap.add_argument("--bin", default=".cache/.bin/kura")
_ap.add_argument("--data-dir", default=None, help="Scratch data dir (default: fresh temp dir)")
_ap.add_argument("--traces-per-run", type=int, default=3000)
_ap.add_argument("--commit-clients", type=int, default=8, help="Concurrent clients for the commits/s probe")
_ap.add_argument("--commits-per-probe", type=int, default=24, help="1-span commits per commits/s probe")
_ap.add_argument("--port", type=int, default=18140)
_ap.add_argument("--results", default=None)
_args = _ap.parse_args()
BIN = _args.bin
DATA = Path(_args.data_dir or tempfile.mkdtemp(prefix="kura-manifest-scale-"))
TRACES_PER_RUN = _args.traces_per_run
CHECKPOINTS = [1, 10, 50, 100, 200, 400, 800, 1200]
PORT = _args.port
BASE = f"http://127.0.0.1:{PORT}"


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


def start_server():
    try:  # refuse to measure some other process that already holds the port
        urllib.request.urlopen(BASE + "/v1/healthz", timeout=1)
        raise RuntimeError(f"port {PORT} is already serving; stop that process or pass --port")
    except OSError:
        pass
    log = tempfile.TemporaryFile()
    proc = subprocess.Popen([BIN, "--data-dir", str(DATA), "--listen", f"127.0.0.1:{PORT}",
                             "--auto-compact-wal-runs", "0"], stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                            stderr=log, start_new_session=True)
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline and proc.poll() is None:
        try:
            urllib.request.urlopen(BASE + "/v1/healthz", timeout=1)
            return proc
        except Exception:
            time.sleep(0.01)
    proc.kill()
    log.seek(0)
    raise RuntimeError(f"server did not become healthy (exit {proc.poll()}): {log.read()[-2000:].decode(errors='replace')}")


def stop_server(proc):
    proc.terminate()
    proc.wait()


class Ids:
    def __init__(self):
        self.sid, self.trace, self.ts = 0, 1, 1_790_000_000_000

    def next_span(self):
        s = span(self.sid, self.trace, self.trace, self.ts)
        self.sid += 1
        self.trace += 1
        self.ts += 1
        return s


proc = start_server()
try:
    ids = Ids()
    runs = 0  # every live run, including the small runs the probes below add
    big_runs = 0  # runs with TRACES_PER_RUN traces; checkpoints count these
    rows = []
    print(f"data dir: {DATA}", flush=True)
    for cp in CHECKPOINTS:
        t_build = time.perf_counter()
        while big_runs < cp:
            http(BASE + "/v1/ingest", {"batch_id": f"r{big_runs}", "spans": [ids.next_span() for _ in range(TRACES_PER_RUN)]})
            runs += 1
            big_runs += 1
        build_s = time.perf_counter() - t_build
        cur = (DATA / "kura" / "CURRENT").stat().st_size
        live_at_measure = runs
        commit = []
        for j in range(5):
            t0 = time.perf_counter()
            http(BASE + "/v1/ingest", {"batch_id": f"probe-{cp}-{j}", "spans": [ids.next_span()]})
            commit.append((time.perf_counter() - t0) * 1000)
            runs += 1
        batches = [{"batch_id": f"tput-{cp}-{j}", "spans": [ids.next_span()]} for j in range(_args.commits_per_probe)]
        t0 = time.perf_counter()
        with ThreadPoolExecutor(_args.commit_clients) as pool:
            list(pool.map(lambda b: http(BASE + "/v1/ingest", b), batches))
        commits_per_s = len(batches) / (time.perf_counter() - t0)
        runs += len(batches)
        q = {"q": "marker42", "limit": 0, "count": "exact"}
        http(BASE + "/v1/search", q)
        search = []
        for _ in range(3):
            t0 = time.perf_counter()
            http(BASE + "/v1/search", q)
            search.append((time.perf_counter() - t0) * 1000)
        tid = f"{(ids.trace // 2):032x}"
        lookup = []
        for _ in range(3):
            t0 = time.perf_counter()
            http(BASE + f"/v1/traces/{tid}")
            lookup.append((time.perf_counter() - t0) * 1000)
        # Cold start: restart, then time the first lookup of a trace the warm probe never read.
        stop_server(proc)
        t0 = time.perf_counter()
        proc = start_server()
        restart_ms = (time.perf_counter() - t0) * 1000
        cold_tid = f"{(ids.trace // 3):032x}"
        t0 = time.perf_counter()
        http(BASE + f"/v1/traces/{cold_tid}")
        cold_ms = (time.perf_counter() - t0) * 1000
        row = {
            "live_runs": live_at_measure, "big_runs": big_runs, "current_mb": round(cur / 1e6, 3), "bytes_per_run": round(cur / live_at_measure),
            "commit_ms_p50": round(statistics.median(commit), 1), "commits_per_s": round(commits_per_s, 1),
            "search_ms_p50": round(statistics.median(search), 1),
            "trace_lookup_ms_p50": round(statistics.median(lookup), 1),
            "cold_restart_ms": round(restart_ms, 1), "cold_trace_lookup_ms": round(cold_ms, 1),
            "build_s": round(build_s, 1),
        }
        rows.append(row)
        print(json.dumps(row), flush=True)
    if _args.results:
        Path(_args.results).write_text(json.dumps({"traces_per_run": TRACES_PER_RUN, "commit_clients": _args.commit_clients,
                                                   "rows": rows}, indent=2))
finally:
    stop_server(proc)
