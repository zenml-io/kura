#!/usr/bin/env python3
"""ClickHouse server with MergeTree on a real object store: the comparison for `bench_real_s3.py`.

Loads the same frozen Phase 1 dataset into a ClickHouse server whose table lives on an S3 disk
(wrapped in ClickHouse's local filesystem cache, the usual production setup), with text indexes on
the three text columns and a bloom filter on `trace_id`, then measures the same five queries:

- cold: the server is restarted and its filesystem cache wiped, then the query runs once;
- warm: the same query runs again.

S3 requests and bytes per cold query come from ClickHouse's own `system.query_log` ProfileEvents
(`S3GetObject`, `ReadBufferFromS3Bytes`).

Differences to keep in mind when reading the numbers: ClickHouse keeps part metadata on local disk
(Kura reads its manifest from the bucket at start), and the full-text queries use `hasToken`
(whole-token match served by the text index) where Kura's count-by-agent matches substrings; the
script prints row counts so the two can be compared.

    # needs a ClickHouse server binary (a release download or a package install)
    KURA_S3_ACCESS_KEY=... KURA_S3_SECRET_KEY=... uv run scripts/bench_clickhouse_s3.py \\
        --clickhouse-bin ./clickhouse --endpoint https://<account>.r2.cloudflarestorage.com \\
        --region auto --bucket my-bench-bucket --dataset-dir .data/medium
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import statistics
import subprocess
import tempfile
import time
import uuid
from pathlib import Path
from typing import Any

import httpx

TEXT_COLS = ("prompt", "completion", "tool_io_text")

CONFIG = """<clickhouse>
  <logger><level>warning</level><console>0</console><log>{work}/server.log</log><errorlog>{work}/server.err.log</errorlog></logger>
  <path>{work}/data/</path>
  <tmp_path>{work}/tmp/</tmp_path>
  <user_files_path>{user_files}/</user_files_path>
  <http_port>{port}</http_port>
  <tcp_port>{tcp_port}</tcp_port>
  <listen_host>127.0.0.1</listen_host>
  <mark_cache_size>5368709120</mark_cache_size>
  <users><default><password></password><profile>default</profile><quota>default</quota><access_management>1</access_management><networks><ip>::/0</ip></networks></default></users>
  <profiles><default>
    <s3_strict_upload_part_size>16777216</s3_strict_upload_part_size>
    <s3_upload_part_size_multiply_factor>1</s3_upload_part_size_multiply_factor>
  </default></profiles>
  <quotas><default/></quotas>
  <query_log><database>system</database><table>query_log</table><flush_interval_milliseconds>500</flush_interval_milliseconds></query_log>
  {compression}
  <storage_configuration>
    <disks>
      <s3>
        <type>s3</type>
        <endpoint>{endpoint}/{bucket}/{prefix}/</endpoint>
        <access_key_id from_env="KURA_S3_ACCESS_KEY"/>
        <secret_access_key from_env="KURA_S3_SECRET_KEY"/>
        <region>{region}</region>
        <!-- Cloudflare R2 rejects multipart uploads whose parts differ in size. -->
        <s3_strict_upload_part_size>16777216</s3_strict_upload_part_size>
        <s3_upload_part_size_multiply_factor>1</s3_upload_part_size_multiply_factor>
      </s3>
      <s3cache>
        <type>cache</type>
        <disk>s3</disk>
        <path>{work}/fscache/</path>
        <max_size>20Gi</max_size>
      </s3cache>
    </disks>
    <policies><s3cache><volumes><main><disk>s3cache</disk></main></volumes></s3cache></policies>
  </storage_configuration>
</clickhouse>
"""


ZSTD = "<compression><case><min_part_size>0</min_part_size><method>zstd</method></case></compression>"


class Server:
    def __init__(self, args: argparse.Namespace, work: Path, prefix: str) -> None:
        self.work = work
        self.base = f"http://127.0.0.1:{args.port}"
        cfg = work / "config.xml"
        cfg.write_text(
            CONFIG.format(
                work=work, user_files=args.dataset_dir.resolve(), port=args.port, tcp_port=args.port + 1,
                endpoint=args.endpoint.rstrip("/"), bucket=args.bucket, prefix=prefix, region=args.region,
                compression=ZSTD if args.compression == "zstd" else "",
            ),
            encoding="utf-8",
        )  # fmt: skip
        self.cmd = [str(args.clickhouse_bin.resolve()), "server", f"--config-file={cfg}"]
        self.proc: subprocess.Popen[bytes] | None = None
        self.client = httpx.Client(base_url=self.base, timeout=1800.0)

    def start(self, wipe_cache: bool = False) -> float:
        self.stop()
        if wipe_cache:
            shutil.rmtree(self.work / "fscache", ignore_errors=True)
        t0 = time.perf_counter()
        self.proc = subprocess.Popen(self.cmd, cwd=self.work, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        while True:
            if self.proc.poll() is not None:
                err = (self.work / "server.err.log").read_text(errors="replace")[-2000:]
                raise RuntimeError(f"clickhouse exited with code {self.proc.returncode}\n{err}")
            try:
                if self.client.get("/ping", timeout=2.0).status_code == 200:
                    return (time.perf_counter() - t0) * 1000.0
            except httpx.HTTPError:
                pass
            if time.perf_counter() - t0 > 180:
                raise TimeoutError("clickhouse did not become ready")
            time.sleep(0.01)

    def stop(self) -> None:
        if self.proc is not None:
            self.proc.terminate()
            self.proc.wait(timeout=120)
            self.proc = None

    def q(self, sql: str, query_id: str | None = None, fmt: str | None = None) -> str:
        params: dict[str, Any] = {"schema_inference_make_columns_nullable": 0}
        if query_id:
            params["query_id"] = query_id
        r = self.client.post("/", params=params, content=(sql + (f" FORMAT {fmt}" if fmt else "")).encode())
        if r.status_code != 200:
            raise RuntimeError(f"clickhouse error for {sql[:120]!r}: {r.text[:800]}")
        return r.text


def lit(s: str) -> str:
    return "'" + s.replace("\\", "\\\\").replace("'", "\\'") + "'"


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--clickhouse-bin", type=Path, required=True)
    ap.add_argument("--endpoint", required=True)
    ap.add_argument("--bucket", required=True)
    ap.add_argument("--region", default="us-east-1")
    ap.add_argument("--prefix", default=None)
    ap.add_argument("--dataset-dir", type=Path, default=Path(".data/medium"))
    ap.add_argument("--compression", choices=("default", "zstd"), default="default", help="default = LZ4")
    ap.add_argument("--port", type=int, default=18223)
    ap.add_argument("--iterations", type=int, default=5)
    ap.add_argument("--results", type=Path, default=None)
    args = ap.parse_args()
    for var in ("KURA_S3_ACCESS_KEY", "KURA_S3_SECRET_KEY"):
        if not os.environ.get(var):
            raise SystemExit(f"{var} must be set")

    manifest = json.loads((args.dataset_dir / "manifest.json").read_text(encoding="utf-8"))
    prefix = args.prefix or f"clickhouse-bench-{uuid.uuid4().hex[:12]}"
    trace_id, thread_id = manifest["sample_trace_ids"][0], manifest["sample_thread_ids"][0]
    kw = manifest["fts_keywords"]["rare"]
    f = manifest["filter_spec"]
    fts = " OR ".join(f"hasToken({c}, {lit(kw)})" for c in TEXT_COLS)
    substr = " OR ".join(f"positionCaseInsensitive({c}, {lit(kw)}) > 0" for c in TEXT_COLS)
    # Each query is a list of statements; their times and S3 counters are summed.
    queries: list[tuple[str, list[str]]] = [
        ("trace_load", [f"SELECT * FROM spans WHERE trace_id = {lit(trace_id)} ORDER BY start_time_ms, span_id"]),
        (
            "metadata_filter",
            [
                f"SELECT * FROM spans WHERE agent = {lit(f['agent'])} AND status = {lit(f['status'])} "
                f"AND start_time_ms >= {f['window_start_ms']} AND start_time_ms <= {f['window_end_ms']} "
                f"ORDER BY start_time_ms DESC, span_id LIMIT {f['top_k']}"
            ],
        ),
        ("fts_count_by_agent", [f"SELECT agent, count() AS c FROM spans WHERE {fts} GROUP BY agent ORDER BY c DESC, agent"]),
        ("thread_reconstruct", [f"SELECT * FROM spans WHERE thread_id = {lit(thread_id)} ORDER BY turn_index, start_time_ms, span_id"]),
        (
            "search_count_top20",
            [
                f"SELECT count() FROM spans WHERE {fts}",
                f"SELECT * FROM spans WHERE {fts} ORDER BY start_time_ms DESC, span_id LIMIT 20",
            ],
        ),
    ]

    with tempfile.TemporaryDirectory(prefix="ch-real-s3-") as tmp:
        srv = Server(args, Path(tmp), prefix)
        try:
            srv.start()
            version = srv.q("SELECT version()").strip()
            src = "SELECT * FROM file('**/*.parquet', Parquet)"
            t0 = time.perf_counter()
            srv.q(
                "CREATE TABLE spans ENGINE = MergeTree ORDER BY (thread_id, start_time_ms, span_id) "
                f"SETTINGS storage_policy = 's3cache' EMPTY AS {src}"
            )
            srv.q("ALTER TABLE spans ADD INDEX idx_trace trace_id TYPE bloom_filter(0.01) GRANULARITY 1")
            for c in TEXT_COLS:
                srv.q(f"ALTER TABLE spans ADD INDEX idx_{c} {c} TYPE text(tokenizer = splitByNonAlpha) GRANULARITY 1")
            srv.q(f"INSERT INTO spans {src}")
            srv.q("OPTIMIZE TABLE spans FINAL")
            load_s = time.perf_counter() - t0
            rows = int(srv.q("SELECT count() FROM spans"))
            assert rows == manifest["total_spans"], f"loaded {rows} rows, expected {manifest['total_spans']}"
            disk_bytes, idx_bytes = (
                int(x)
                for x in srv.q(
                    "SELECT sum(bytes_on_disk), sum(secondary_indices_compressed_bytes) FROM system.parts "
                    "WHERE table = 'spans' AND active",
                    fmt="TSV",
                ).split()
            )
            token_total = int(srv.q(f"SELECT count() FROM spans WHERE {fts}"))
            substr_total = int(srv.q(f"SELECT count() FROM spans WHERE {substr}"))
            out: dict[str, Any] = {
                "clickhouse_version": version, "compression": args.compression, "spans": rows, "load_seconds": round(load_s, 2),
                "bytes_on_disk": disk_bytes, "secondary_index_bytes": idx_bytes,
                "fts_token_matches": token_total, "fts_substring_matches": substr_total,
            }  # fmt: skip

            result = []
            for name, stmts in queries:
                cold_ms, warm_ms, startup, ids, n_rows = [], [], [], [], 0
                for _ in range(args.iterations):
                    startup.append(srv.start(wipe_cache=True))
                    total, qids, n_rows = 0.0, [], 0
                    for sql in stmts:
                        qid = uuid.uuid4().hex
                        t0 = time.perf_counter()
                        text = srv.q(sql, query_id=qid, fmt="JSONEachRow")
                        total += (time.perf_counter() - t0) * 1000.0
                        qids.append(qid)
                        lines = [json.loads(x) for x in text.splitlines() if x.strip()]
                        n_rows += sum(int(x["c"]) for x in lines) if lines and set(lines[0]) == {"agent", "c"} else len(lines)
                    cold_ms.append(total)
                    ids.append(qids)
                    t0 = time.perf_counter()
                    for sql in stmts:
                        srv.q(sql, fmt="JSONEachRow")
                    warm_ms.append((time.perf_counter() - t0) * 1000.0)
                    srv.q("SYSTEM FLUSH LOGS")
                gets, nbytes = [], []
                for qids in ids:
                    g, b = srv.q(
                        "SELECT sum(ProfileEvents['S3GetObject']), sum(ProfileEvents['ReadBufferFromS3Bytes']) "
                        f"FROM system.query_log WHERE type = 'QueryFinish' AND query_id IN ({', '.join(lit(x) for x in qids)})",
                        fmt="TSV",
                    ).split()
                    gets.append(int(g))
                    nbytes.append(int(b))
                result.append(
                    {
                        "query": name,
                        "cold_ms": round(statistics.median(cold_ms), 2),
                        "cold_ms_min": round(min(cold_ms), 2),
                        "cold_ms_max": round(max(cold_ms), 2),
                        "cold_s3_gets": int(statistics.median(gets)),
                        "cold_s3_bytes": int(statistics.median(nbytes)),
                        "warm_ms": round(statistics.median(warm_ms), 2),
                        "startup_ms": round(statistics.median(startup), 2),
                        "result_rows": n_rows,
                    }
                )
            out["queries"] = result
            srv.q("DROP TABLE spans SYNC")
        finally:
            srv.stop()

    print(json.dumps({key: v for key, v in out.items() if key != "queries"}))
    print(f"{'query':<22}{'cold ms (min-max)':>26}{'GETs':>6}{'bytes':>12}{'warm ms':>10}{'startup ms':>12}{'rows':>8}")
    for r in out["queries"]:
        span = f"{r['cold_ms']:.1f} ({r['cold_ms_min']:.0f}-{r['cold_ms_max']:.0f})"
        print(f"{r['query']:<22}{span:>26}{r['cold_s3_gets']:>6}{r['cold_s3_bytes']:>12}{r['warm_ms']:>10.2f}{r['startup_ms']:>12.1f}{r['result_rows']:>8}")
    if args.results:
        args.results.parent.mkdir(parents=True, exist_ok=True)
        args.results.write_text(json.dumps(out, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
