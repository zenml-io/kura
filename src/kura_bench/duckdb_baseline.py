"""Baseline B: DuckDB over S3 (Parquet raw, Parquet trace-sorted, and Vortex trace-sorted).

All S3 reads go through S3Proxy so we capture exact wire-level bytes_read, request counts,
and configurable realistic S3 RTT latency.
"""

from __future__ import annotations

import json
import os
import time
from pathlib import Path
from typing import Any

import boto3
import duckdb
import httpx
import psutil
from botocore.config import Config

from kura_bench.oracle import (
    QueryMeasurement,
    compare_exact,
    normalize_filter_rows,
    normalize_fts_group_rows,
    normalize_thread_rows,
    normalize_trace_rows,
)

S3_ACCESS_KEY = "kuraadmin"
S3_SECRET_KEY = "kurabenchpassword"
S3_REGION = "us-east-1"


def make_s3_client(endpoint_url: str) -> Any:
    return boto3.client(
        "s3",
        endpoint_url=endpoint_url,
        aws_access_key_id=S3_ACCESS_KEY,
        aws_secret_access_key=S3_SECRET_KEY,
        region_name=S3_REGION,
        config=Config(s3={"addressing_style": "path"}),
    )


def ensure_bucket(endpoint_url: str, bucket: str) -> None:
    s3 = make_s3_client(endpoint_url)
    existing = {b["Name"] for b in s3.list_buckets().get("Buckets", [])}
    if bucket not in existing:
        s3.create_bucket(Bucket=bucket)


def clear_prefix(endpoint_url: str, bucket: str, prefix: str) -> None:
    s3 = make_s3_client(endpoint_url)
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        objs = [{"Key": obj["Key"]} for obj in page.get("Contents", [])]
        if objs:
            s3.delete_objects(Bucket=bucket, Delete={"Objects": objs})


def prepare_local_sorted_formats(
    dataset_dir: Path,
    *,
    shard_rows: int = 10_000,
) -> dict[str, Any]:
    """Build trace-sorted Parquet and trace-sorted Vortex shards locally for tuned Baseline B.

    Sorting by (trace_id, start_time_ms, span_id) matches Zenith's compaction sort order so
    Parquet row-group min/max stats and Vortex file pruning get a fair, tuned baseline.
    """
    glob_src = str(dataset_dir / "ingest_parquet" / "part-*.parquet")
    pq_sorted_dir = dataset_dir / "sorted_parquet"
    vx_sorted_dir = dataset_dir / "sorted_vortex"
    pq_sorted_dir.mkdir(parents=True, exist_ok=True)
    vx_sorted_dir.mkdir(parents=True, exist_ok=True)
    for p in pq_sorted_dir.glob("*.parquet"):
        p.unlink()
    for p in vx_sorted_dir.glob("*.vortex"):
        p.unlink()

    con = duckdb.connect()
    con.execute("LOAD vortex;")

    t0 = time.perf_counter()
    con.execute(
        f"""
        CREATE TEMP TABLE sorted_spans AS
        SELECT * FROM read_parquet('{glob_src}')
        ORDER BY trace_id ASC, start_time_ms ASC, span_id ASC
        """
    )
    total_rows = con.execute("SELECT count(*) FROM sorted_spans").fetchone()[0]
    sort_s = time.perf_counter() - t0

    # Write sharded sorted Parquet (small row groups = 2048 for strong min/max trace_id pruning)
    t1 = time.perf_counter()
    pq_files: list[Path] = []
    vx_files: list[Path] = []
    n_shards = max(1, (total_rows + shard_rows - 1) // shard_rows)
    for idx in range(n_shards):
        offset = idx * shard_rows
        pq_path = pq_sorted_dir / f"sorted-{idx:04d}.parquet"
        con.execute(
            f"""
            COPY (SELECT * FROM sorted_spans LIMIT {shard_rows} OFFSET {offset})
            TO '{pq_path}'
            (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 2048)
            """
        )
        pq_files.append(pq_path)
    pq_write_s = time.perf_counter() - t1

    # Write sharded sorted Vortex
    t2 = time.perf_counter()
    for idx in range(n_shards):
        offset = idx * shard_rows
        vx_path = vx_sorted_dir / f"sorted-{idx:04d}.vortex"
        con.execute(
            f"""
            COPY (SELECT * FROM sorted_spans LIMIT {shard_rows} OFFSET {offset})
            TO '{vx_path}'
            (FORMAT VORTEX)
            """
        )
        vx_files.append(vx_path)
    vx_write_s = time.perf_counter() - t2
    con.close()

    return {
        "total_rows": total_rows,
        "n_shards": n_shards,
        "sort_seconds": round(sort_s, 3),
        "parquet_sorted_write_seconds": round(pq_write_s, 3),
        "vortex_sorted_write_seconds": round(vx_write_s, 3),
        "parquet_sorted_bytes": sum(p.stat().st_size for p in pq_files),
        "vortex_sorted_bytes": sum(p.stat().st_size for p in vx_files),
        "parquet_sorted_files": [str(p) for p in pq_files],
        "vortex_sorted_files": [str(p) for p in vx_files],
    }


def prepare_sorted_parquet_windowed(
    dataset_dir: Path,
    *,
    parts_per_shard: int = 5,
) -> dict[str, Any]:
    """Build trace-sorted Zstd Parquet shards in bounded-RAM windows for 1M+ scale benchmarks.

    Each output shard merges `parts_per_shard` consecutive arrival-ordered parts (~50k spans)
    sorted by `(trace_id, start_time_ms, span_id)` with 2,048-row groups — matching Kura's
    bounded compaction batch size without requiring 25+ GB of external sort spill disk.
    """
    parts = sorted((dataset_dir / "ingest_parquet").glob("part-*.parquet"))
    pq_sorted_dir = dataset_dir / "sorted_parquet"
    pq_sorted_dir.mkdir(parents=True, exist_ok=True)
    for p in pq_sorted_dir.glob("*.parquet"):
        p.unlink()

    t0 = time.perf_counter()
    con = duckdb.connect()
    pq_files: list[Path] = []
    total_rows = 0
    for shard_idx, start in enumerate(range(0, len(parts), parts_per_shard)):
        batch_parts = parts[start : start + parts_per_shard]
        file_list = ", ".join(f"'{p}'" for p in batch_parts)
        out_path = pq_sorted_dir / f"sorted-{shard_idx:04d}.parquet"
        con.execute(
            f"""
            COPY (
                SELECT * FROM read_parquet([{file_list}])
                ORDER BY trace_id ASC, start_time_ms ASC, span_id ASC
            ) TO '{out_path}'
            (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 2048)
            """
        )
        total_rows += con.execute(f"SELECT count(*) FROM read_parquet('{out_path}')").fetchone()[0]
        pq_files.append(out_path)
    con.close()
    elapsed = time.perf_counter() - t0
    return {
        "total_rows": total_rows,
        "n_shards": len(pq_files),
        "parquet_sorted_write_seconds": round(elapsed, 3),
        "parquet_sorted_bytes": sum(p.stat().st_size for p in pq_files),
        "parquet_sorted_files": [str(p) for p in pq_files],
    }


def upload_sorted_parquet_to_s3(
    dataset_dir: Path,
    *,
    s3_endpoint: str,
    bucket: str,
    prefix: str,
) -> list[str]:
    """Upload only `sorted_parquet/*.parquet` shards to S3 and return `s3://` URLs."""
    ensure_bucket(s3_endpoint, bucket)
    clear_prefix(s3_endpoint, bucket, prefix)
    s3 = make_s3_client(s3_endpoint)
    urls: list[str] = []
    for fpath in sorted((dataset_dir / "sorted_parquet").glob("*.parquet")):
        key = f"{prefix}/parquet_sorted/{fpath.name}"
        s3.upload_file(str(fpath), bucket, key)
        urls.append(f"s3://{bucket}/{key}")
    return urls


def upload_formats_to_s3(
    dataset_dir: Path,
    *,
    s3_endpoint: str,
    bucket: str,
    prefix: str,
) -> dict[str, list[str]]:
    """Upload raw Parquet, trace-sorted Parquet, and trace-sorted Vortex shards to S3."""
    ensure_bucket(s3_endpoint, bucket)
    clear_prefix(s3_endpoint, bucket, prefix)
    s3 = make_s3_client(s3_endpoint)

    uploaded: dict[str, list[str]] = {
        "parquet_raw": [],
        "parquet_sorted": [],
        "vortex_sorted": [],
    }
    mapping = [
        ("parquet_raw", sorted((dataset_dir / "ingest_parquet").glob("part-*.parquet"))),
        ("parquet_sorted", sorted((dataset_dir / "sorted_parquet").glob("sorted-*.parquet"))),
        ("vortex_sorted", sorted((dataset_dir / "sorted_vortex").glob("sorted-*.vortex"))),
    ]
    for kind, files in mapping:
        for path in files:
            key = f"{prefix}/{kind}/{path.name}"
            s3.upload_file(str(path), bucket, key)
            uploaded[kind].append(f"s3://{bucket}/{key}")
    return uploaded


class DuckDBS3Baseline:
    """Runs Queries (a)-(d) and (f) via DuckDB against S3 through S3Proxy."""

    def __init__(
        self,
        *,
        proxy_endpoint: str,
        bucket: str,
        prefix: str,
        format_kind: str,  # "parquet_raw" | "parquet_sorted" | "vortex_sorted"
        s3_urls: list[str],
    ) -> None:
        self.proxy_endpoint = proxy_endpoint.rstrip("/")
        self.proxy_hostport = self.proxy_endpoint.replace("http://", "").replace("https://", "")
        self.bucket = bucket
        self.prefix = prefix
        self.format_kind = format_kind
        self.s3_urls = s3_urls
        self._warm_con: duckdb.DuckDBPyConnection | None = None
        self._control = httpx.Client(base_url=self.proxy_endpoint, timeout=30.0)

    @property
    def engine_name(self) -> str:
        return f"duckdb_{self.format_kind}"

    def _configure_vortex_env(self) -> None:
        os.environ["AWS_ACCESS_KEY_ID"] = S3_ACCESS_KEY
        os.environ["AWS_SECRET_ACCESS_KEY"] = S3_SECRET_KEY
        os.environ["AWS_REGION"] = S3_REGION
        os.environ["AWS_ENDPOINT_URL"] = self.proxy_endpoint
        os.environ["AWS_ALLOW_HTTP"] = "true"
        os.environ["AWS_VIRTUAL_HOSTED_STYLE_REQUEST"] = "false"

    def _new_connection(self, *, enable_file_cache: bool) -> duckdb.DuckDBPyConnection:
        self._configure_vortex_env()
        con = duckdb.connect()
        con.execute("LOAD httpfs;")
        if self.format_kind.startswith("vortex"):
            con.execute("LOAD vortex;")
        con.execute(f"SET enable_external_file_cache = {'true' if enable_file_cache else 'false'};")
        con.execute(
            f"""
            CREATE SECRET s3_bench (
                TYPE S3,
                KEY_ID '{S3_ACCESS_KEY}',
                SECRET '{S3_SECRET_KEY}',
                REGION '{S3_REGION}',
                ENDPOINT '{self.proxy_hostport}',
                URL_STYLE 'path',
                USE_SSL false
            );
            """
        )
        return con

    def _source_sql(self) -> str:
        url_list = ", ".join(f"'{u}'" for u in self.s3_urls)
        if self.format_kind.startswith("vortex"):
            return f"read_vortex([{url_list}])"
        return f"read_parquet([{url_list}])"

    def _get_con(self, warm: bool) -> tuple[duckdb.DuckDBPyConnection, bool]:
        if warm:
            if self._warm_con is None:
                self._warm_con = self._new_connection(enable_file_cache=True)
            return self._warm_con, False
        return self._new_connection(enable_file_cache=False), True

    def close(self) -> None:
        if self._warm_con is not None:
            self._warm_con.close()
            self._warm_con = None
        self._control.close()

    def _reset_proxy_stats(self, latency_ms: float) -> None:
        self._control.post("/__kura_control/reset", json={"keep_config": False}).raise_for_status()
        self._control.post(
            "/__kura_control/config",
            json={"latency_ms": latency_ms, "latency_jitter_ms": 0.0},
        ).raise_for_status()

    def _get_proxy_stats(self) -> dict[str, Any]:
        return self._control.get("/__kura_control/stats").json()["stats"]

    def _timed_run(
        self,
        *,
        query_name: str,
        variant: str,
        iteration: int,
        warm: bool,
        latency_ms: float,
        expected: list[dict[str, Any]],
        fn: Any,
    ) -> QueryMeasurement:
        proc = psutil.Process(os.getpid())
        self._reset_proxy_stats(latency_ms=latency_ms)
        con, should_close = self._get_con(warm=warm)
        error_count = 0
        actual: list[dict[str, Any]] = []
        t0 = time.perf_counter()
        try:
            actual = fn(con)
        except Exception as exc:
            error_count = 1
            actual = []
            parity_ok = False
            parity_diff = f"exception: {exc}"
        else:
            parity_ok, parity_diff = compare_exact(expected, actual)
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        if should_close:
            con.close()
        stats = self._get_proxy_stats()
        rss_mb = round(proc.memory_info().rss / (1024 * 1024), 2)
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
            rss_mb=rss_mb,
        )

    def run_trace_load(
        self,
        trace_id: str,
        expected: list[dict[str, Any]],
        *,
        warm: bool,
        latency_ms: float,
        iteration: int,
        variant: str,
    ) -> QueryMeasurement:
        src = self._source_sql()

        def _exec(con: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
            rows = con.execute(
                f"""
                SELECT span_id, parent_span_id, name, span_type, status,
                       start_time_ms, end_time_ms, prompt, completion, tool_io_text
                FROM {src}
                WHERE trace_id = ?
                ORDER BY start_time_ms ASC, span_id ASC
                """,
                [trace_id],
            ).fetchall()
            return normalize_trace_rows(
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
                    for r in rows
                ]
            )

        return self._timed_run(
            query_name="q_a_trace_load",
            variant=variant,
            iteration=iteration,
            warm=warm,
            latency_ms=latency_ms,
            expected=expected,
            fn=_exec,
        )

    def run_metadata_filter(
        self,
        filter_spec: dict[str, Any],
        expected: list[dict[str, Any]],
        *,
        warm: bool,
        latency_ms: float,
        iteration: int,
        variant: str,
    ) -> QueryMeasurement:
        src = self._source_sql()

        def _exec(con: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
            rows = con.execute(
                f"""
                SELECT trace_id, span_id, start_time_ms, name, status, agent
                FROM {src}
                WHERE agent = ?
                  AND status = ?
                  AND start_time_ms >= ?
                  AND start_time_ms <= ?
                ORDER BY start_time_ms DESC, span_id ASC
                LIMIT ?
                """,
                [
                    filter_spec["agent"],
                    filter_spec["status"],
                    filter_spec["window_start_ms"],
                    filter_spec["window_end_ms"],
                    filter_spec["top_k"],
                ],
            ).fetchall()
            return normalize_filter_rows(
                [
                    {
                        "trace_id": r[0],
                        "span_id": r[1],
                        "start_time_ms": r[2],
                        "name": r[3],
                        "status": r[4],
                        "agent": r[5],
                    }
                    for r in rows
                ]
            )

        return self._timed_run(
            query_name="q_b_metadata_filter",
            variant=variant,
            iteration=iteration,
            warm=warm,
            latency_ms=latency_ms,
            expected=expected,
            fn=_exec,
        )

    def run_fts_group_by(
        self,
        keyword: str,
        expected: list[dict[str, Any]],
        *,
        warm: bool,
        latency_ms: float,
        iteration: int,
        variant: str,
    ) -> QueryMeasurement:
        src = self._source_sql()
        needle = keyword.lower()

        def _exec(con: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
            rows = con.execute(
                f"""
                SELECT agent, count(*)::BIGINT AS match_count
                FROM {src}
                WHERE contains(lower(coalesce(prompt, '')), ?)
                   OR contains(lower(coalesce(completion, '')), ?)
                   OR contains(lower(coalesce(tool_io_text, '')), ?)
                GROUP BY agent
                ORDER BY match_count DESC, agent ASC
                """,
                [needle, needle, needle],
            ).fetchall()
            return normalize_fts_group_rows([{"agent": r[0], "match_count": r[1]} for r in rows])

        return self._timed_run(
            query_name="q_c_fts_group_by",
            variant=variant,
            iteration=iteration,
            warm=warm,
            latency_ms=latency_ms,
            expected=expected,
            fn=_exec,
        )

    def run_thread_reconstruct(
        self,
        thread_id: str,
        expected: list[dict[str, Any]],
        *,
        warm: bool,
        latency_ms: float,
        iteration: int,
        variant: str,
    ) -> QueryMeasurement:
        src = self._source_sql()

        def _exec(con: duckdb.DuckDBPyConnection) -> list[dict[str, Any]]:
            rows = con.execute(
                f"""
                SELECT trace_id, span_id, parent_span_id, turn_index, name, status,
                       start_time_ms, end_time_ms, prompt, completion, tool_io_text
                FROM {src}
                WHERE thread_id = ?
                ORDER BY turn_index ASC, start_time_ms ASC, span_id ASC
                """,
                [thread_id],
            ).fetchall()
            return normalize_thread_rows(
                [
                    {
                        "trace_id": r[0],
                        "span_id": r[1],
                        "parent_span_id": r[2],
                        "turn_index": r[3],
                        "name": r[4],
                        "status": r[5],
                        "start_time_ms": r[6],
                        "end_time_ms": r[7],
                        "prompt": r[8],
                        "completion": r[9],
                        "tool_io_text": r[10],
                    }
                    for r in rows
                ]
            )

        return self._timed_run(
            query_name="q_d_thread_reconstruct",
            variant=variant,
            iteration=iteration,
            warm=warm,
            latency_ms=latency_ms,
            expected=expected,
            fn=_exec,
        )
