#!/usr/bin/env python3
"""Sustained ingest with N read-only replicas: how fast can one writer go, and what do readers see?

For each target rate and replica count it starts one Kura writer and N `--read-only` replicas on a
fresh prefix of an S3 endpoint (the local VersityGW from `deploy/docker-compose.bench.yml` by
default), then for `--seconds`:

- paces Bench v2 span batches (~12 KB of prompt text per span) into the writer at the target rate
  from `--senders` threads, recording per-batch latency and the achieved spans/s;
- runs a search count and a trace load in a loop against every replica (or against the writer
  when N = 0), recording latency;
- samples how many rows each replica can see versus the writer every 250 ms (replica lag).

After the senders stop it reports how long each replica takes to see every row.

    docker compose -f deploy/docker-compose.bench.yml up -d --wait
    uv run scripts/bench_ingest_replicas.py --rates 2000,5000,10000 --replicas 0,1,2,4
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import os
import random
import statistics
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from pathlib import Path
from typing import Any

import boto3
import httpx

_spec = importlib.util.spec_from_file_location("bench_v2", Path(__file__).with_name("bench_complex_search.py"))
assert _spec and _spec.loader
bench_v2 = importlib.util.module_from_spec(_spec)
sys.modules["bench_v2"] = bench_v2
_spec.loader.exec_module(bench_v2)

ID_KEYS = (b'"trace_id": "0000', b'"span_id": "0000', b'"parent_span_id": "0000')


def make_pool(batch_size: int, batches: int) -> list[bytes]:
    """Pre-encode `batches` distinct span lists; `stamp` makes each send's ids unique."""
    rng = random.Random(20261203)
    vocab = bench_v2.build_realistic_vocab(rng)
    now_ms = int(time.time() * 1000)
    pool = []
    for b in range(batches):
        spans = bench_v2.generate_batch(rng, vocab, b * batch_size, batch_size, now_ms)
        body = json.dumps(spans).encode()
        assert all(k in body for k in ID_KEYS[:2]), "id layout changed; update ID_KEYS"
        pool.append(body)
    return pool


def stamp(body: bytes, seq: int) -> bytes:
    """Rewrite the leading id digits so a pool batch sent for the `seq`-th time is all-new spans."""
    tag = f"{seq + 1:04x}".encode()
    for key in ID_KEYS:
        body = body.replace(key, key[:-4] + tag)
    body = body.replace(b'"thread_id": "thread-', b'"thread_id": "thread-' + tag + b"-")
    return b'{"batch_id": "b-' + tag + b'", "spans": ' + body + b"}"


def pct(xs: list[float], p: float) -> float:
    if not xs:
        return float("nan")
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(len(xs) * p))]


class Node:
    def __init__(self, bin_path: Path, port: int, s3: dict[str, str], prefix: str, read_only: bool, poll_ms: int) -> None:
        self.base = f"http://127.0.0.1:{port}"
        cmd = [
            str(bin_path), "--listen", f"127.0.0.1:{port}", "--s3-endpoint", s3["endpoint"],
            "--s3-bucket", s3["bucket"], "--s3-prefix", prefix, "--max-concurrent-queries", "64",
        ]  # fmt: skip
        if read_only:
            cmd += ["--read-only", "--replica-poll-ms", str(poll_ms)]
        env = dict(os.environ)
        env.setdefault("RUST_LOG", "warn,kura::access=off")
        self.proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, env=env)
        deadline = time.perf_counter() + 60
        while True:
            if self.proc.poll() is not None:
                raise RuntimeError(f"kura on port {port} exited with code {self.proc.returncode}")
            try:
                if httpx.get(f"{self.base}/v1/readyz", timeout=2.0).status_code == 200:
                    return
            except httpx.HTTPError:
                pass
            if time.perf_counter() > deadline:
                raise TimeoutError(f"kura on port {port} did not become ready")
            time.sleep(0.05)

    def rows(self, client: httpx.Client) -> int:
        return int(client.get(f"{self.base}/v1/stats").json()["total_rows"])

    def stop(self) -> None:
        self.proc.terminate()
        self.proc.wait(timeout=60)


def run_config(args: argparse.Namespace, pool: list[bytes], rate: int, n_replicas: int, s3: dict[str, str]) -> dict[str, Any]:
    prefix = f"ingest-curve-{uuid.uuid4().hex[:10]}"
    writer = Node(args.bin, args.port, s3, prefix, False, args.replica_poll_ms)
    replicas: list[Node] = []
    stop_flag = threading.Event()
    lock = threading.Lock()
    ingest_ms: list[float] = []
    search_ms: list[float] = []
    trace_ms: list[float] = []
    lag_rows: list[int] = []
    errors: list[str] = []
    accepted = 0
    try:
        replicas = [Node(args.bin, args.port + 1 + i, s3, prefix, True, args.replica_poll_ms) for i in range(n_replicas)]
        readers = replicas or [writer]
        interval = args.batch_size / rate
        total_batches = int(args.seconds * rate / args.batch_size)
        next_seq = iter(range(total_batches))
        t0 = time.perf_counter() + 0.5

        def sender() -> None:
            nonlocal accepted
            with httpx.Client(timeout=120.0) as c:
                while True:
                    with lock:
                        seq = next(next_seq, None)
                    if seq is None:
                        return
                    delay = t0 + seq * interval - time.perf_counter()
                    if delay > 0:
                        time.sleep(delay)
                    body = stamp(pool[seq % len(pool)], seq)
                    s = time.perf_counter()
                    try:
                        r = c.post(f"{writer.base}/v1/ingest", content=body, headers={"content-type": "application/json"})
                        r.raise_for_status()
                        n = int(r.json()["spans_accepted"])
                    except (httpx.HTTPError, KeyError, ValueError) as e:
                        with lock:
                            errors.append(repr(e)[:200])
                        continue
                    with lock:
                        ingest_ms.append((time.perf_counter() - s) * 1000.0)
                        accepted += n

        def reader(node: Node) -> None:
            first_trace = f"{1:04x}" + f"{1:028x}"  # trace 1 of the first batch sent
            with httpx.Client(timeout=120.0) as c:
                while not stop_flag.is_set():
                    try:
                        s = time.perf_counter()
                        c.post(f"{node.base}/v1/search", json={"q": "rate_limit_exceeded", "limit": 0}).raise_for_status()
                        a = (time.perf_counter() - s) * 1000.0
                        s = time.perf_counter()
                        c.get(f"{node.base}/v1/traces/{first_trace}").raise_for_status()
                        b = (time.perf_counter() - s) * 1000.0
                    except httpx.HTTPError as e:
                        with lock:
                            errors.append("read " + repr(e)[:200])
                        time.sleep(0.05)
                        continue
                    with lock:
                        search_ms.append(a)
                        trace_ms.append(b)

        def lag_sampler() -> None:
            with httpx.Client(timeout=30.0) as c:
                while not stop_flag.is_set():
                    try:
                        w = writer.rows(c)
                        lags = [w - r.rows(c) for r in replicas]
                    except (httpx.HTTPError, KeyError, ValueError):
                        lags = []
                    with lock:
                        lag_rows.extend(max(0, x) for x in lags)
                    time.sleep(0.25)

        senders = [threading.Thread(target=sender) for _ in range(args.senders)]
        others = [threading.Thread(target=reader, args=(n,)) for n in readers]
        if replicas:
            others.append(threading.Thread(target=lag_sampler))
        for t in senders + others:
            t.start()
        for t in senders:
            t.join()
        ingest_wall = time.perf_counter() - t0
        catch_up = 0.0
        with httpx.Client(timeout=30.0) as c:
            target = writer.rows(c)
            s = time.perf_counter()
            while replicas and any(r.rows(c) < target for r in replicas):
                if time.perf_counter() - s > 60:
                    errors.append("replica did not catch up within 60 s")
                    break
                time.sleep(0.02)
            catch_up = time.perf_counter() - s if replicas else 0.0
            stats = c.get(f"{writer.base}/v1/stats").json()
        stop_flag.set()
        for t in others:
            t.join()
    finally:
        stop_flag.set()
        for n in replicas:
            n.stop()
        writer.stop()

    return {
        "target_spans_per_s": rate,
        "replicas": n_replicas,
        "achieved_spans_per_s": round(accepted / ingest_wall, 0),
        "accepted_spans": accepted,
        "ingest_p50_ms": round(pct(ingest_ms, 0.5), 1),
        "ingest_p99_ms": round(pct(ingest_ms, 0.99), 1),
        "search_p50_ms": round(pct(search_ms, 0.5), 1),
        "search_p99_ms": round(pct(search_ms, 0.99), 1),
        "trace_p50_ms": round(pct(trace_ms, 0.5), 1),
        "trace_p99_ms": round(pct(trace_ms, 0.99), 1),
        "reads": len(search_ms),
        "lag_s_p50": round(statistics.median(lag_rows) / rate, 2) if lag_rows else 0.0,
        "lag_s_max": round(max(lag_rows) / rate, 2) if lag_rows else 0.0,
        "catch_up_s": round(catch_up, 2),
        "live_runs_end": stats["live_runs"],
        "stored_mb": round(stats["total_object_bytes"] / 1e6, 1),
        "errors": len(errors),
        "first_error": errors[0] if errors else None,
    }


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bin", type=Path, default=Path(".cache/.bin/kura"))
    ap.add_argument("--s3-endpoint", default="http://127.0.0.1:19000")
    ap.add_argument("--s3-bucket", default="kura-ingest-curve")
    ap.add_argument("--rates", default="2000,5000,10000", help="Target spans/s, comma separated")
    ap.add_argument("--replicas", default="0,1,2,4", help="Replica counts, comma separated")
    ap.add_argument("--seconds", type=float, default=30.0)
    ap.add_argument("--batch-size", type=int, default=1000)
    ap.add_argument("--pool-batches", type=int, default=20)
    ap.add_argument("--senders", type=int, default=8)
    ap.add_argument("--replica-poll-ms", type=int, default=500)
    ap.add_argument("--port", type=int, default=18310)
    ap.add_argument("--results", type=Path, default=None)
    args = ap.parse_args()
    args.bin = args.bin.resolve()

    s3 = {"endpoint": args.s3_endpoint, "bucket": args.s3_bucket}
    client = boto3.client(
        "s3", endpoint_url=args.s3_endpoint, region_name="us-east-1",
        aws_access_key_id="kuraadmin", aws_secret_access_key="kurabenchpassword",
    )  # fmt: skip
    if args.s3_bucket not in [b["Name"] for b in client.list_buckets().get("Buckets", [])]:
        client.create_bucket(Bucket=args.s3_bucket)

    print(f"building {args.pool_batches} x {args.batch_size}-span batches ...", flush=True)
    pool = make_pool(args.batch_size, args.pool_batches)
    print(f"mean span JSON: {sum(map(len, pool)) / (len(pool) * args.batch_size) / 1024:.1f} KB", flush=True)

    rows = []
    with tempfile.TemporaryDirectory(prefix="kura-ingest-curve-"):
        for rate in (int(x) for x in args.rates.split(",")):
            for n in (int(x) for x in args.replicas.split(",")):
                r = run_config(args, pool, rate, n, s3)
                rows.append(r)
                print(json.dumps(r), flush=True)

    print(f"\n{'target/s':>9}{'repl':>5}{'achieved/s':>11}{'ingest p50/p99 ms':>19}{'search p50/p99':>16}{'trace p50/p99':>15}{'lag p50/max s':>15}{'catch-up s':>11}{'errors':>7}")
    for r in rows:
        print(
            f"{r['target_spans_per_s']:>9}{r['replicas']:>5}{r['achieved_spans_per_s']:>11.0f}"
            f"{r['ingest_p50_ms']:>10.0f}/{r['ingest_p99_ms']:<8.0f}{r['search_p50_ms']:>8.1f}/{r['search_p99_ms']:<7.1f}"
            f"{r['trace_p50_ms']:>7.1f}/{r['trace_p99_ms']:<7.1f}{r['lag_s_p50']:>7.2f}/{r['lag_s_max']:<7.2f}{r['catch_up_s']:>11.2f}{r['errors']:>7}"
        )
    if args.results:
        args.results.parent.mkdir(parents=True, exist_ok=True)
        args.results.write_text(json.dumps(rows, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
