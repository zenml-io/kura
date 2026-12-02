"""Baseline A: Polarityinc/zenith (release build) over S3Proxy + Postgres catalog.

Manages the `zen` server lifecycle, writes tuned TOML configs, ingests arrival-ordered
Parquet batches via `/v1/ingest`, triggers `/v1/compact-full`, runs Queries (a)-(d)
with exact parity against DuckDBTruthOracle, and supports genuine cold-S3 restarts.
"""

from __future__ import annotations

import json
import os
import shutil
import signal
import subprocess
import time
from pathlib import Path
from typing import Any

import httpx
import psutil
import pyarrow.parquet as pq

from kura_bench.duckdb_baseline import (
    S3_ACCESS_KEY,
    S3_REGION,
    S3_SECRET_KEY,
    clear_prefix,
    ensure_bucket,
)
from kura_bench.oracle import (
    QueryMeasurement,
    compare_exact,
    normalize_filter_rows,
    normalize_fts_group_rows,
    normalize_thread_rows,
    normalize_trace_rows,
)

POSTGRES_URL = "postgres://kura:kura_bench_password@127.0.0.1:15432/zenith"
ZENITH_TENANT_ID = 0  # Matches anonymous OTLP tenant_id so /v1/ingest and /v1/traces share one tenant


def reset_postgres_catalog() -> None:
    """Drop and recreate public schema in the local benchmark Postgres container."""
    subprocess.run(
        [
            "docker",
            "exec",
            "kura-bench-postgres",
            "psql",
            "-U",
            "kura",
            "-d",
            "zenith",
            "-v",
            "ON_ERROR_STOP=1",
            "-c",
            "DROP SCHEMA public CASCADE; CREATE SCHEMA public;",
        ],
        check=True,
        capture_output=True,
        text=True,
    )


def write_zenith_config(
    config_path: Path,
    *,
    http_port: int,
    grpc_port: int,
    s3_endpoint: str,
    bucket: str,
    cache_dir: Path,
    nvme_cache_bytes: int = 2 * 1024 * 1024 * 1024,
    result_cache_bytes: int = 512 * 1024 * 1024,
) -> Path:
    """Write a tuned ZenithDB TOML config pointing S3 at S3Proxy and catalog at Postgres."""
    config_path.parent.mkdir(parents=True, exist_ok=True)
    cache_dir.mkdir(parents=True, exist_ok=True)
    toml_text = f"""
[server]
listen = "127.0.0.1:{grpc_port}"
http_listen = "127.0.0.1:{http_port}"

[storage]
backend = "s3"
fs_root = "{cache_dir / 'unused_fs'}"
bucket = "{bucket}"
region = "{S3_REGION}"
endpoint = "{s3_endpoint}"
access_key = "{S3_ACCESS_KEY}"
secret_key = "{S3_SECRET_KEY}"
nvme_cache_dir = "{cache_dir}"
nvme_cache_bytes = {nvme_cache_bytes}

[catalog]
backend = "postgres"
postgres_url = "{POSTGRES_URL}"

[ingest]
flush_interval_ms = 100
flush_max_bytes = 67_108_864
writer_threads = 4

[compact]
trigger_wal_count = 10000
trigger_wal_bytes = 2_147_483_648
trigger_age_seconds = 86400
target_segment_bytes = 268_435_456
worker_threads = 2

[query]
max_concurrent_queries = 64
result_cache_max_bytes = {result_cache_bytes}
tenant_qps_limit = 0
tenant_burst = 10000

[fts]
indexed_fields = ["prompt", "completion", "tool_io_text"]

[bitmap_index]
indexed_columns = ["model", "tool_name", "status", "span_type", "provider", "user_id"]

[jsonpath_index]
sample_size = 10_000
min_presence_pct = 1.0
max_paths_per_segment = 256

[vector]
enabled = false
dimensions = 1536
hnsw_m = 16
hnsw_ef_construction = 200
hnsw_ef_search = 50
quantize = false

[telemetry]
log_level = "warn"
otlp_endpoint = ""
""".lstrip()
    config_path.write_text(toml_text, encoding="utf-8")
    return config_path


class ZenithServerProcess:
    """Manages a local `zen serve` release binary subprocess."""

    def __init__(
        self,
        *,
        zen_bin: Path,
        config_path: Path,
        http_port: int,
        cache_dir: Path,
        log_path: Path,
    ) -> None:
        self.zen_bin = zen_bin
        self.config_path = config_path
        self.http_port = http_port
        self.base_url = f"http://127.0.0.1:{http_port}"
        self.cache_dir = cache_dir
        self.log_path = log_path
        self.proc: subprocess.Popen[str] | None = None
        self._log_fh: Any = None

    def start(self, *, clear_cache: bool = False, timeout_s: float = 30.0) -> None:
        if self.proc is not None and self.proc.poll() is None:
            self.stop()
        if clear_cache and self.cache_dir.exists():
            shutil.rmtree(self.cache_dir)
            self.cache_dir.mkdir(parents=True, exist_ok=True)
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        self._log_fh = self.log_path.open("a", encoding="utf-8")
        env = os.environ.copy()
        env["AWS_VIRTUAL_HOSTED_STYLE_REQUEST"] = "false"
        env["AWS_ALLOW_HTTP"] = "true"
        env["AWS_EC2_METADATA_DISABLED"] = "true"
        env["AWS_CONDITIONAL_PUT"] = "etag"
        self.proc = subprocess.Popen(
            [str(self.zen_bin), "serve", "--config", str(self.config_path)],
            stdout=self._log_fh,
            stderr=subprocess.STDOUT,
            env=env,
            text=True,
        )
        deadline = time.perf_counter() + timeout_s
        with httpx.Client(timeout=2.0) as client:
            while time.perf_counter() < deadline:
                if self.proc.poll() is not None:
                    raise RuntimeError(
                        f"zen exited prematurely with code {self.proc.returncode}; see {self.log_path}"
                    )
                try:
                    r = client.get(f"{self.base_url}/v1/readyz")
                    if r.status_code == 200:
                        return
                except httpx.HTTPError:
                    pass
                time.sleep(0.1)
        raise TimeoutError(f"zen did not become ready within {timeout_s}s; see {self.log_path}")

    def kill_hard(self) -> None:
        """Send SIGKILL to simulate sudden writer/server crash."""
        if self.proc is not None and self.proc.poll() is None:
            os.kill(self.proc.pid, signal.SIGKILL)
            self.proc.wait(timeout=10)
        self.proc = None
        if self._log_fh is not None:
            self._log_fh.close()
            self._log_fh = None

    def stop(self) -> None:
        if self.proc is not None and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=5)
        self.proc = None
        if self._log_fh is not None:
            self._log_fh.close()
            self._log_fh = None

    def rss_mb(self) -> float | None:
        if self.proc is None or self.proc.poll() is not None:
            return None
        try:
            return round(psutil.Process(self.proc.pid).memory_info().rss / (1024 * 1024), 2)
        except psutil.Error:
            return None


def _clean_parent_id(val: Any) -> str | None:
    if val in (None, "", "00000000000000000000000000"):
        return None
    return str(val)


def _row_to_zenith_span(row: dict[str, Any]) -> dict[str, Any]:
    """Map canonical Kura span row to Zenith's SpanIn JSON contract."""
    meta = json.loads(row["attributes_json"])
    meta["name"] = row["name"]
    meta["turn_index"] = int(row["turn_index"])
    meta["agent"] = row["agent"]
    meta["thread_id"] = row["thread_id"]
    return {
        "trace_id": row["trace_id"],
        "span_id": row["span_id"],
        "parent_span_id": row["parent_span_id"],
        "start_time_ms": int(row["start_time_ms"]),
        "end_time_ms": int(row["end_time_ms"]),
        "span_type": row["span_type"],
        "status": row["status"],
        "provider": row["provider"],
        "model": row["model"],
        "tool_name": row["tool_name"],
        "prompt": row["prompt"],
        "completion": row["completion"],
        "prompt_tokens": int(row["input_tokens"]),
        "completion_tokens": int(row["output_tokens"]),
        "cost_usd": float(row["cost_usd"]),
        "tool_io_text": row["tool_io_text"],
        "user_id": row["agent"],          # top-level column for agent filter & GROUP BY
        "session_id": row["thread_id"],   # top-level column for multi-turn thread lookup
        "request_id": row["name"],        # top-level column for span name
        "metadata": meta,
    }


class ZenithBaseline:
    """Baseline A adapter for ZenithDB over S3Proxy + Postgres."""

    def __init__(
        self,
        *,
        zen_bin: Path,
        work_dir: Path,
        proxy_endpoint: str,
        s3_direct_endpoint: str,
        bucket: str = "zenith-bench",
        http_port: int = 18080,
        grpc_port: int = 15051,
        tenant_id: int = ZENITH_TENANT_ID,
    ) -> None:
        self.zen_bin = zen_bin
        self.work_dir = work_dir
        self.proxy_endpoint = proxy_endpoint.rstrip("/")
        self.s3_direct_endpoint = s3_direct_endpoint.rstrip("/")
        self.bucket = bucket
        self.http_port = http_port
        self.grpc_port = grpc_port
        self.tenant_id = tenant_id
        self.cache_dir = work_dir / "zenith_cache"
        self.config_path = write_zenith_config(
            work_dir / "zenith.toml",
            http_port=http_port,
            grpc_port=grpc_port,
            s3_endpoint=self.proxy_endpoint,
            bucket=bucket,
            cache_dir=self.cache_dir,
        )
        self.server = ZenithServerProcess(
            zen_bin=zen_bin,
            config_path=self.config_path,
            http_port=http_port,
            cache_dir=self.cache_dir,
            log_path=work_dir / "zenith.log",
        )
        self._client = httpx.Client(base_url=self.server.base_url, timeout=180.0)
        self._control = httpx.Client(base_url=self.proxy_endpoint, timeout=30.0)

    @property
    def engine_name(self) -> str:
        return "zenith_s3"

    def close(self) -> None:
        self._client.close()
        self._control.close()
        self.server.stop()

    def reset_storage_and_start(self) -> None:
        """Wipe Postgres catalog + Zenith S3 bucket + local cache, then start `zen` cleanly."""
        self.server.stop()
        reset_postgres_catalog()
        ensure_bucket(self.s3_direct_endpoint, self.bucket)
        clear_prefix(self.s3_direct_endpoint, self.bucket, "")
        self._reset_proxy(latency_ms=0.0)
        self.server.start(clear_cache=True)

    def restart_cold(self) -> None:
        """Restart `zen` with wiped local cache so the next query reads cold from S3."""
        self.server.stop()
        self.server.start(clear_cache=True)

    def _reset_proxy(self, latency_ms: float) -> None:
        self._control.post("/__kura_control/reset", json={"keep_config": False}).raise_for_status()
        self._control.post(
            "/__kura_control/config",
            json={"latency_ms": latency_ms, "latency_jitter_ms": 0.0},
        ).raise_for_status()

    def _proxy_stats(self) -> dict[str, Any]:
        return self._control.get("/__kura_control/stats").json()["stats"]

    def ingest_parquet_dataset(
        self,
        parquet_files: list[Path],
        *,
        batch_rows: int = 500,
        max_batch_bytes: int = 32 * 1024 * 1024,
        compact: bool = True,
    ) -> dict[str, Any]:
        """Stream arrival-ordered Parquet rows into Zenith via /v1/ingest, then compact."""
        self._reset_proxy(latency_ms=0.0)
        t0 = time.perf_counter()
        total_sent = 0
        total_batches = 0
        peak_rss = 0.0

        def send_batch(spans: list[dict[str, Any]]) -> None:
            nonlocal total_sent, total_batches, peak_rss
            if not spans:
                return
            resp = self._client.post(
                "/v1/ingest",
                json={"tenant_id": self.tenant_id, "spans": spans},
            )
            resp.raise_for_status()
            data = resp.json()
            assert data["spans_accepted"] == len(spans), f"short accept: {data}"
            total_sent += len(spans)
            total_batches += 1
            rss = self.server.rss_mb() or 0.0
            peak_rss = max(peak_rss, rss)

        pending: list[dict[str, Any]] = []
        pending_bytes = 0
        for pfile in parquet_files:
            pf = pq.ParquetFile(pfile)
            for rg_idx in range(pf.num_row_groups):
                table = pf.read_row_group(rg_idx)
                for row in table.to_pylist():
                    span_obj = _row_to_zenith_span(row)
                    est_bytes = (
                        len(span_obj["prompt"] or "")
                        + len(span_obj["completion"] or "")
                        + len(span_obj["tool_io_text"] or "")
                        + 512
                    )
                    if pending and (
                        len(pending) >= batch_rows or pending_bytes + est_bytes > max_batch_bytes
                    ):
                        send_batch(pending)
                        pending = []
                        pending_bytes = 0
                    pending.append(span_obj)
                    pending_bytes += est_bytes
        send_batch(pending)
        ingest_s = time.perf_counter() - t0
        ingest_proxy = self._proxy_stats()

        compact_info: dict[str, Any] = {}
        if compact:
            t_c = time.perf_counter()
            r_c = self._client.post("/v1/compact-full", json={"tenant_id": self.tenant_id})
            if r_c.status_code >= 400:
                raise RuntimeError(f"compact-full failed ({r_c.status_code}): {r_c.text}")
            compact_info = r_c.json()
            compact_info["wall_seconds"] = round(time.perf_counter() - t_c, 3)
            rss = self.server.rss_mb() or 0.0
            peak_rss = max(peak_rss, rss)

        segs = self._client.get("/v1/segments", params={"tenant_id": self.tenant_id}).json()
        return {
            "spans_ingested": total_sent,
            "batches": total_batches,
            "ingest_seconds": round(ingest_s, 3),
            "wal_bytes_written": ingest_proxy["bytes_written"],
            "compact": compact_info,
            "segments_count": segs.get("count", 0),
            "segments_bytes": sum(s["byte_count"] for s in segs.get("segments", [])),
            "peak_rss_mb": round(peak_rss, 2),
        }

    def execute_sql(self, sql: str) -> dict[str, Any]:
        resp = self._client.post(
            "/v1/query",
            json={
                "tenant_id": self.tenant_id,
                "query": sql,
                "dialect": "sql",
                "disable_route": True,
            },
        )
        resp.raise_for_status()
        return resp.json()["result"]

    def _timed_run(
        self,
        *,
        query_name: str,
        variant: str,
        iteration: int,
        cold: bool,
        latency_ms: float,
        expected: list[dict[str, Any]],
        fn: Any,
    ) -> QueryMeasurement:
        if cold:
            self.restart_cold()
        self._reset_proxy(latency_ms=latency_ms)
        error_count = 0
        actual: list[dict[str, Any]] = []
        t0 = time.perf_counter()
        try:
            actual = fn()
        except Exception as exc:
            error_count = 1
            parity_ok = False
            parity_diff = f"exception: {exc}"
        else:
            parity_ok, parity_diff = compare_exact(expected, actual)
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        stats = self._proxy_stats()
        return QueryMeasurement(
            engine=self.engine_name,
            query_name=query_name,
            variant=variant,
            iteration=iteration,
            latency_ms=round(elapsed_ms, 3),
            rows_matched=len(actual),
            bytes_read=int(stats["bytes_read"]),
            s3_requests=dict(stats["requests_by_method"]),
            error_count=error_count,
            parity_ok=parity_ok,
            parity_diff=parity_diff,
            rss_mb=self.server.rss_mb(),
        )

    def run_trace_load(
        self,
        trace_id: str,
        expected: list[dict[str, Any]],
        *,
        cold: bool,
        latency_ms: float,
        iteration: int,
        variant: str,
    ) -> QueryMeasurement:
        sql = (
            "SELECT span_id, parent_span_id, request_id, span_type, status, "
            "start_time_ms, end_time_ms, prompt, completion, tool_io_text "
            f"FROM spans WHERE trace_id = '{trace_id}'"
        )

        def _exec() -> list[dict[str, Any]]:
            res = self.execute_sql(sql)
            rows = []
            for row in res["rows"]:
                f = row["fields"]
                rows.append(
                    {
                        "span_id": f.get("span_id"),
                        "parent_span_id": _clean_parent_id(f.get("parent_span_id")),
                        "name": f.get("request_id"),
                        "span_type": f.get("span_type"),
                        "status": f.get("status"),
                        "start_time_ms": f.get("start_time_ms"),
                        "end_time_ms": f.get("end_time_ms"),
                        "prompt": f.get("prompt"),
                        "completion": f.get("completion"),
                        "tool_io_text": f.get("tool_io_text"),
                    }
                )
            return normalize_trace_rows(rows)

        return self._timed_run(
            query_name="q_a_trace_load",
            variant=variant,
            iteration=iteration,
            cold=cold,
            latency_ms=latency_ms,
            expected=expected,
            fn=_exec,
        )

    def run_metadata_filter(
        self,
        filter_spec: dict[str, Any],
        expected: list[dict[str, Any]],
        *,
        cold: bool,
        latency_ms: float,
        iteration: int,
        variant: str,
    ) -> QueryMeasurement:
        sql = (
            "SELECT trace_id, span_id, start_time_ms, request_id, status, user_id "
            "FROM spans "
            f"WHERE user_id = '{filter_spec['agent']}' "
            f"AND status = '{filter_spec['status']}' "
            f"AND start_time_ms >= {filter_spec['window_start_ms']} "
            f"AND start_time_ms <= {filter_spec['window_end_ms']} "
            f"ORDER BY start_time_ms DESC LIMIT {filter_spec['top_k']}"
        )

        def _exec() -> list[dict[str, Any]]:
            res = self.execute_sql(sql)
            rows = []
            for row in res["rows"]:
                f = row["fields"]
                rows.append(
                    {
                        "trace_id": f.get("trace_id"),
                        "span_id": f.get("span_id"),
                        "start_time_ms": f.get("start_time_ms"),
                        "name": f.get("request_id"),
                        "status": f.get("status"),
                        "agent": f.get("user_id"),
                    }
                )
            return normalize_filter_rows(rows)

        return self._timed_run(
            query_name="q_b_metadata_filter",
            variant=variant,
            iteration=iteration,
            cold=cold,
            latency_ms=latency_ms,
            expected=expected,
            fn=_exec,
        )

    def run_fts_group_by(
        self,
        keyword: str,
        expected: list[dict[str, Any]],
        *,
        cold: bool,
        latency_ms: float,
        iteration: int,
        variant: str,
    ) -> QueryMeasurement:
        sql = (
            "SELECT user_id, count(*) AS match_count "
            "FROM spans "
            f"WHERE text_match(prompt, '{keyword}') "
            f"OR text_match(completion, '{keyword}') "
            f"OR text_match(tool_io_text, '{keyword}') "
            "GROUP BY user_id"
        )

        def _exec() -> list[dict[str, Any]]:
            res = self.execute_sql(sql)
            rows = []
            for row in res["rows"]:
                f = row["fields"]
                count_val = f.get("match_count")
                if count_val is None:
                    count_val = f.get("count(*)") or f.get("count") or 0
                rows.append({"agent": f.get("user_id"), "match_count": int(count_val)})
            return normalize_fts_group_rows(rows)

        return self._timed_run(
            query_name="q_c_fts_group_by",
            variant=variant,
            iteration=iteration,
            cold=cold,
            latency_ms=latency_ms,
            expected=expected,
            fn=_exec,
        )

    def run_thread_reconstruct(
        self,
        thread_id: str,
        expected: list[dict[str, Any]],
        *,
        cold: bool,
        latency_ms: float,
        iteration: int,
        variant: str,
    ) -> QueryMeasurement:
        sql = (
            "SELECT trace_id, span_id, parent_span_id, request_id, status, "
            "start_time_ms, end_time_ms, prompt, completion, tool_io_text, metadata "
            f"FROM spans WHERE session_id = '{thread_id}'"
        )

        def _exec() -> list[dict[str, Any]]:
            res = self.execute_sql(sql)
            rows = []
            for row in res["rows"]:
                f = row["fields"]
                meta_raw = f.get("metadata")
                if isinstance(meta_raw, str):
                    meta = json.loads(meta_raw)
                elif isinstance(meta_raw, dict):
                    meta = meta_raw
                else:
                    meta = {}
                rows.append(
                    {
                        "trace_id": f.get("trace_id"),
                        "span_id": f.get("span_id"),
                        "parent_span_id": _clean_parent_id(f.get("parent_span_id")),
                        "turn_index": int(meta.get("turn_index", 0)),
                        "name": f.get("request_id"),
                        "status": f.get("status"),
                        "start_time_ms": f.get("start_time_ms"),
                        "end_time_ms": f.get("end_time_ms"),
                        "prompt": f.get("prompt"),
                        "completion": f.get("completion"),
                        "tool_io_text": f.get("tool_io_text"),
                    }
                )
            return normalize_thread_rows(rows)

        return self._timed_run(
            query_name="q_d_thread_reconstruct",
            variant=variant,
            iteration=iteration,
            cold=cold,
            latency_ms=latency_ms,
            expected=expected,
            fn=_exec,
        )
