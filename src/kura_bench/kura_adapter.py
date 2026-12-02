"""Phase 2 adapter for `kura-engine` (`kura` release binary) on the frozen Phase 1 harness.

Uses the exact same S3Proxy wire byte/request counters, DuckDBTruthOracle parity checks,
OTLP freshness probe (verifying BOTH OTLP/protobuf AND OTLP/JSON + tool_io_text!),
200 MB single-trace stress fixture, and S3 PUT / SIGKILL fault-injection checks.
"""

from __future__ import annotations

import json
import os
import signal
import statistics
import subprocess
import tempfile
import threading
import time
from pathlib import Path
from typing import Any

import httpx
import psutil
import pyarrow.parquet as pq
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import (
    ExportTraceServiceRequest,
    ExportTraceServiceResponse,
)
from opentelemetry.proto.common.v1.common_pb2 import AnyValue, KeyValue
from opentelemetry.proto.resource.v1.resource_pb2 import Resource
from opentelemetry.proto.trace.v1.trace_pb2 import ResourceSpans, ScopeSpans, Span, Status

from kura_bench.duckdb_baseline import (
    S3_ACCESS_KEY,
    S3_REGION,
    S3_SECRET_KEY,
    clear_prefix,
    ensure_bucket,
)
from kura_bench.generator import BASE_EPOCH_MS, encode_ulid, ulid_from_u128, ulid_to_hex
from kura_bench.oracle import (
    QueryMeasurement,
    compare_exact,
    normalize_filter_rows,
    normalize_fts_group_rows,
    normalize_thread_rows,
    normalize_trace_rows,
    payload_checksum,
)
from kura_bench.suites import _build_otlp_json_trace, _sample_pid_rss


class KuraServerProcess:
    """Manages a local `kura` release binary subprocess."""

    def __init__(
        self,
        *,
        kura_bin: Path,
        http_port: int,
        s3_endpoint: str,
        bucket: str,
        prefix: str,
        log_path: Path,
        cache_mb: int = 512,
        disk_cache_dir: Path | None = None,
        disk_cache_mb: int = 2048,
        compact_batch_max_rows: int = 55_000,
        auto_compact_wal_runs: int = 32,
        auto_compact_wal_rows: int = 48_000,
        read_only: bool = False,
        replica_poll_ms: int = 2_000,
        s3_max_retries: int = 2,
    ) -> None:
        self.kura_bin = kura_bin
        self.http_port = http_port
        self.base_url = f"http://127.0.0.1:{http_port}"
        self.s3_endpoint = s3_endpoint
        self.bucket = bucket
        self.prefix = prefix
        self.log_path = log_path
        self.cache_mb = cache_mb
        self.disk_cache_dir = disk_cache_dir
        self.disk_cache_mb = disk_cache_mb
        self.compact_batch_max_rows = compact_batch_max_rows
        self.auto_compact_wal_runs = auto_compact_wal_runs
        self.auto_compact_wal_rows = auto_compact_wal_rows
        self.read_only = read_only
        self.replica_poll_ms = replica_poll_ms
        self.s3_max_retries = s3_max_retries
        self.proc: subprocess.Popen[str] | None = None
        self._log_fh: Any = None

    def start(self, timeout_s: float = 30.0) -> None:
        if self.proc is not None and self.proc.poll() is None:
            self.stop()
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        self._log_fh = self.log_path.open("a", encoding="utf-8")
        cmd = [
            str(self.kura_bin),
            "--listen",
            f"127.0.0.1:{self.http_port}",
            "--s3-endpoint",
            self.s3_endpoint,
            "--s3-bucket",
            self.bucket,
            "--s3-region",
            S3_REGION,
            "--s3-access-key",
            S3_ACCESS_KEY,
            "--s3-secret-key",
            S3_SECRET_KEY,
            "--s3-prefix",
            self.prefix,
            "--cache-mb",
            str(self.cache_mb),
            "--disk-cache-mb",
            str(self.disk_cache_mb),
            "--compact-batch-max-rows",
            str(self.compact_batch_max_rows),
            "--auto-compact-wal-runs",
            str(self.auto_compact_wal_runs),
            "--auto-compact-wal-rows",
            str(self.auto_compact_wal_rows),
            "--replica-poll-ms",
            str(self.replica_poll_ms),
            "--s3-max-retries",
            str(self.s3_max_retries),
        ]
        if self.read_only:
            cmd.append("--read-only")
        if self.disk_cache_dir is not None:
            cmd.extend(["--disk-cache-dir", str(self.disk_cache_dir)])
        self.proc = subprocess.Popen(
            cmd,
            stdout=self._log_fh,
            stderr=subprocess.STDOUT,
            text=True,
        )
        deadline = time.perf_counter() + timeout_s
        with httpx.Client(timeout=2.0) as client:
            while time.perf_counter() < deadline:
                if self.proc.poll() is not None:
                    raise RuntimeError(
                        f"kura exited prematurely with code {self.proc.returncode}; see {self.log_path}"
                    )
                try:
                    r = client.get(f"{self.base_url}/v1/readyz")
                    if r.status_code == 200:
                        return
                except httpx.HTTPError:
                    pass
                time.sleep(0.05)
        raise TimeoutError(f"kura did not become ready within {timeout_s}s; see {self.log_path}")

    def kill_hard(self) -> None:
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


def _parse_ndjson(text: str) -> list[dict[str, Any]]:
    rows = []
    for line in text.splitlines():
        line = line.strip()
        if line:
            rows.append(json.loads(line))
    return rows


class KuraBaseline:
    """Adapter running the frozen Phase 1 queries against `kura-engine` over S3Proxy."""

    def __init__(
        self,
        *,
        kura_bin: Path,
        work_dir: Path,
        proxy_endpoint: str,
        s3_direct_endpoint: str,
        bucket: str = "kura-engine",
        prefix: str = "bench",
        http_port: int = 18095,
        cache_mb: int = 512,
        disk_cache_dir: Path | None = None,
        disk_cache_mb: int = 2048,
        compact_batch_max_rows: int = 55_000,
        auto_compact_wal_runs: int = 32,
        auto_compact_wal_rows: int = 48_000,
        read_only: bool = False,
        replica_poll_ms: int = 2_000,
        s3_max_retries: int = 2,
    ) -> None:
        self.kura_bin = kura_bin
        self.work_dir = work_dir
        self.proxy_endpoint = proxy_endpoint.rstrip("/")
        self.s3_direct_endpoint = s3_direct_endpoint.rstrip("/")
        self.bucket = bucket
        self.prefix = prefix
        self.http_port = http_port
        self.server = KuraServerProcess(
            kura_bin=kura_bin,
            http_port=http_port,
            s3_endpoint=self.proxy_endpoint,
            bucket=bucket,
            prefix=prefix,
            log_path=work_dir / "kura.log",
            cache_mb=cache_mb,
            disk_cache_dir=disk_cache_dir,
            disk_cache_mb=disk_cache_mb,
            compact_batch_max_rows=compact_batch_max_rows,
            auto_compact_wal_runs=auto_compact_wal_runs,
            auto_compact_wal_rows=auto_compact_wal_rows,
            read_only=read_only,
            replica_poll_ms=replica_poll_ms,
            s3_max_retries=s3_max_retries,
        )
        self._client = httpx.Client(base_url=self.server.base_url, timeout=600.0)
        self._control = httpx.Client(base_url=self.proxy_endpoint, timeout=30.0)

    @property
    def engine_name(self) -> str:
        return "kura_s3"

    def close(self) -> None:
        self._client.close()
        self._control.close()
        self.server.stop()

    def reset_storage_and_start(self) -> None:
        self.server.stop()
        ensure_bucket(self.s3_direct_endpoint, self.bucket)
        clear_prefix(self.s3_direct_endpoint, self.bucket, self.prefix)
        self._reset_proxy(latency_ms=0.0)
        self.server.start()

    def restart_cold(self) -> None:
        self.server.stop()
        self.server.start()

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
        batch_rows: int = 2_000,
        max_batch_bytes: int = 32 * 1024 * 1024,
        compact: bool = True,
    ) -> dict[str, Any]:
        """Stream arrival-ordered Parquet batches into Kura via /v1/ingest, then /v1/compact."""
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
                json={"batch_id": f"bulk-{total_batches:05d}", "spans": spans},
            )
            if resp.status_code >= 400:
                raise RuntimeError(f"kura ingest failed ({resp.status_code}): {resp.text}")
            data = resp.json()
            assert data["spans_accepted"] == len(spans), f"short accept: {data}"
            total_sent += len(spans)
            total_batches += 1
            peak_rss = max(peak_rss, self.server.rss_mb() or 0.0)

        pending: list[dict[str, Any]] = []
        pending_bytes = 0
        for pfile in parquet_files:
            pf = pq.ParquetFile(pfile)
            for rg_idx in range(pf.num_row_groups):
                table = pf.read_row_group(rg_idx)
                for row in table.to_pylist():
                    est_bytes = (
                        len(row["prompt"] or "")
                        + len(row["completion"] or "")
                        + len(row["tool_io_text"] or "")
                        + 512
                    )
                    if pending and (
                        len(pending) >= batch_rows or pending_bytes + est_bytes > max_batch_bytes
                    ):
                        send_batch(pending)
                        pending = []
                        pending_bytes = 0
                    pending.append(row)
                    pending_bytes += est_bytes
        send_batch(pending)
        ingest_s = time.perf_counter() - t0
        ingest_proxy = self._proxy_stats()

        compact_info: dict[str, Any] = {}
        if compact:
            t_c = time.perf_counter()
            r_c = self._client.post("/v1/compact")
            if r_c.status_code >= 400:
                raise RuntimeError(f"kura compact failed ({r_c.status_code}): {r_c.text}")
            compact_info = r_c.json()
            compact_info["wall_seconds"] = round(time.perf_counter() - t_c, 3)
            peak_rss = max(peak_rss, self.server.rss_mb() or 0.0)

        stats = self._client.get("/v1/stats").json()
        return {
            "spans_ingested": total_sent,
            "batches": total_batches,
            "ingest_seconds": round(ingest_s, 3),
            "wal_bytes_written": ingest_proxy["bytes_written"],
            "compact": compact_info,
            "stats": stats,
            "peak_rss_mb": round(peak_rss, 2),
        }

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
        def _exec() -> list[dict[str, Any]]:
            r = self._client.get(f"/v1/traces/{trace_id}")
            r.raise_for_status()
            return normalize_trace_rows(_parse_ndjson(r.text))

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
        def _exec() -> list[dict[str, Any]]:
            r = self._client.post("/v1/spans/filter", json=filter_spec)
            r.raise_for_status()
            return normalize_filter_rows(r.json())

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
        def _exec() -> list[dict[str, Any]]:
            r = self._client.get("/v1/search/count-by-agent", params={"q": keyword})
            r.raise_for_status()
            return normalize_fts_group_rows(r.json())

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
        def _exec() -> list[dict[str, Any]]:
            r = self._client.get(f"/v1/threads/{thread_id}")
            r.raise_for_status()
            return normalize_thread_rows(_parse_ndjson(r.text))

        return self._timed_run(
            query_name="q_d_thread_reconstruct",
            variant=variant,
            iteration=iteration,
            cold=cold,
            latency_ms=latency_ms,
            expected=expected,
            fn=_exec,
        )


def run_otlp_freshness_kura(
    kura: KuraBaseline,
    *,
    iterations: int = 5,
    s3_latency_ms: float = 20.0,
) -> dict[str, Any]:
    """Query (e) for Kura: tests BOTH OTLP/protobuf (with tool_io_text!) AND OTLP/JSON freshness."""
    # 1. OTLP/protobuf freshness + tool_io_text round-trip verification
    pb_latencies: list[float] = []
    pb_errors = 0
    pb_parity = True
    for i in range(iterations):
        now_ms = BASE_EPOCH_MS + 95_000_000 + i * 10_000
        trace_ulid = encode_ulid(now_ms, 0xBEEF0000 + i)
        trace_bytes = bytes.fromhex(ulid_to_hex(trace_ulid))
        root_u64 = 0x2000_0000_0000_0001 + i * 100
        root_bytes = root_u64.to_bytes(8, "big")
        pb_spans = []
        expected = []
        for j in range(5):
            sid_u64 = root_u64 + j
            sid_bytes = sid_u64.to_bytes(8, "big")
            sid_ulid = ulid_from_u128(sid_u64)
            parent_ulid = None if j == 0 else ulid_from_u128(root_u64)
            start_ms = now_ms + j * 50
            end_ms = start_ms + 120
            prompt_text = f"OTLP protobuf prompt iter={i} span={j} " + ("p" * 1024)
            tool_text = f"OTLP protobuf tool output iter={i} span={j} toolprobe{i}x"
            pb_spans.append(
                Span(
                    trace_id=trace_bytes,
                    span_id=sid_bytes,
                    parent_span_id=b"" if j == 0 else root_bytes,
                    name="agent.run" if j == 0 else f"tool.step_{j}",
                    start_time_unix_nano=start_ms * 1_000_000,
                    end_time_unix_nano=end_ms * 1_000_000,
                    status=Status(code=Status.STATUS_CODE_OK),
                    attributes=[
                        KeyValue(key="gen_ai.system", value=AnyValue(string_value="anthropic")),
                        KeyValue(key="gen_ai.request.model", value=AnyValue(string_value="claude-sonnet-4-6")),
                        KeyValue(key="gen_ai.prompt", value=AnyValue(string_value=prompt_text)),
                        KeyValue(key="tool_io_text", value=AnyValue(string_value=tool_text)),
                        KeyValue(key="user.id", value=AnyValue(string_value="code-reviewer")),
                        KeyValue(key="session.id", value=AnyValue(string_value=f"thread-pb-{i}")),
                    ],
                )
            )
            expected.append(
                {
                    "span_id": sid_ulid,
                    "parent_span_id": parent_ulid,
                    "start_time_ms": start_ms,
                    "end_time_ms": end_ms,
                    "payload_sha": payload_checksum(prompt_text, None, tool_text),
                }
            )
        req = ExportTraceServiceRequest(
            resource_spans=[
                ResourceSpans(
                    resource=Resource(
                        attributes=[KeyValue(key="service.name", value=AnyValue(string_value="kura-pb-probe"))]
                    ),
                    scope_spans=[ScopeSpans(spans=pb_spans)],
                )
            ]
        )
        wire_bytes = req.SerializeToString()
        kura._reset_proxy(latency_ms=s3_latency_ms)
        t0 = time.perf_counter()
        r = kura._client.post(
            "/v1/traces",
            content=wire_bytes,
            headers={"content-type": "application/x-protobuf"},
        )
        if r.status_code != 200 or "protobuf" not in r.headers.get("content-type", ""):
            pb_errors += 1
            pb_parity = False
            continue
        pb_resp = ExportTraceServiceResponse()
        pb_resp.ParseFromString(r.content)
        q = kura._client.get(f"/v1/traces/{trace_ulid}")
        q.raise_for_status()
        rows = _parse_ndjson(q.text)
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        actual = [
            {
                "span_id": row["span_id"],
                "parent_span_id": row.get("parent_span_id"),
                "start_time_ms": int(row["start_time_ms"]),
                "end_time_ms": int(row["end_time_ms"]),
                "payload_sha": payload_checksum(
                    row.get("prompt"), row.get("completion"), row.get("tool_io_text")
                ),
            }
            for row in rows
        ]
        actual.sort(key=lambda x: (x["start_time_ms"], x["span_id"]))
        expected.sort(key=lambda x: (x["start_time_ms"], x["span_id"]))
        ok, _ = compare_exact(expected, actual)
        if not ok:
            pb_errors += 1
            pb_parity = False
        pb_latencies.append(round(elapsed_ms, 3))

    # 2. OTLP/JSON freshness
    json_latencies: list[float] = []
    json_errors = 0
    json_parity = True
    for i in range(iterations):
        trace_ulid, _tok, payload, expected = _build_otlp_json_trace(200 + i)
        kura._reset_proxy(latency_ms=s3_latency_ms)
        t0 = time.perf_counter()
        r = kura._client.post("/v1/traces", json=payload)
        if r.status_code != 200:
            json_errors += 1
            json_parity = False
            continue
        q = kura._client.get(f"/v1/traces/{trace_ulid}")
        q.raise_for_status()
        rows = _parse_ndjson(q.text)
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        actual = [
            {
                "span_id": row["span_id"],
                "parent_span_id": row.get("parent_span_id"),
                "start_time_ms": int(row["start_time_ms"]),
                "end_time_ms": int(row["end_time_ms"]),
                "payload_sha": payload_checksum(
                    row.get("prompt"), row.get("completion"), row.get("tool_io_text")
                ),
            }
            for row in rows
        ]
        actual.sort(key=lambda x: (x["start_time_ms"], x["span_id"]))
        ok, _ = compare_exact(expected, actual)
        if not ok:
            json_errors += 1
            json_parity = False
        json_latencies.append(round(elapsed_ms, 3))

    return {
        "engine": "kura_s3",
        "s3_latency_ms": s3_latency_ms,
        "protobuf": {
            "supported": pb_errors == 0,
            "median_ms": round(statistics.median(pb_latencies), 3) if pb_latencies else None,
            "min_ms": min(pb_latencies) if pb_latencies else None,
            "max_ms": max(pb_latencies) if pb_latencies else None,
            "error_count": pb_errors,
            "parity_ok": pb_parity,
        },
        "json": {
            "median_ms": round(statistics.median(json_latencies), 3) if json_latencies else None,
            "min_ms": min(json_latencies) if json_latencies else None,
            "max_ms": max(json_latencies) if json_latencies else None,
            "error_count": json_errors,
            "parity_ok": json_parity,
        },
    }


def _make_kura_fault_batch(batch_tag: str, count: int, seed_offset: int) -> list[dict[str, Any]]:
    base_ts = BASE_EPOCH_MS + 50_000_000 + seed_offset * 100_000
    tid = encode_ulid(base_ts, 0xE00000 + seed_offset)
    root_sid = encode_ulid(base_ts, 0xE10000 + seed_offset * 1000)
    spans = []
    for i in range(count):
        sid = root_sid if i == 0 else encode_ulid(base_ts + i, 0xE10000 + seed_offset * 1000 + i)
        spans.append(
            {
                "trace_id": tid,
                "span_id": sid,
                "parent_span_id": None if i == 0 else root_sid,
                "thread_id": f"thread-fault-{batch_tag}",
                "turn_index": 0,
                "agent": "deploy-bot",
                "name": "llm.chat",
                "span_type": "llm",
                "status": "ok",
                "model": "claude-sonnet-4-6",
                "provider": "anthropic",
                "tool_name": None,
                "start_time_ms": base_ts + i * 10,
                "end_time_ms": base_ts + i * 10 + 50,
                "arrival_time_ms": base_ts + i * 10 + 60,
                "input_tokens": 100,
                "output_tokens": 20,
                "cost_usd": 0.001,
                "prompt": f"fault-test batch={batch_tag} idx={i} " + ("payload " * 256),
                "completion": f"reply-{batch_tag}-{i}",
                "tool_io_text": None,
                "attributes_json": json.dumps({"batch": batch_tag}),
            }
        )
    return spans


def run_kura_stress_and_faults(
    *,
    kura_bin: Path,
    stress_parquet: Path,
    stress_trace_id: str,
    expected_stress_rows: list[dict[str, Any]],
    proxy_endpoint: str,
    s3_direct_endpoint: str,
    s3_latency_ms: float = 20.0,
) -> dict[str, Any]:
    """Run Query (f) 200 MB trace + S3 PUT/SIGKILL fault injection on Kura."""
    control = httpx.Client(base_url=proxy_endpoint, timeout=30.0)
    out: dict[str, Any] = {}

    # 1. 200 MB single-trace stress test
    with tempfile.TemporaryDirectory() as td:
        kura = KuraBaseline(
            kura_bin=kura_bin,
            work_dir=Path(td),
            proxy_endpoint=proxy_endpoint,
            s3_direct_endpoint=s3_direct_endpoint,
            bucket="kura-stress-200mb-v2",
            prefix="stress",
            http_port=18096,
        )
        try:
            kura.reset_storage_and_start()
            assert kura.server.proc is not None
            rss_ing: dict[str, float] = {"peak_rss_mb": 0.0}
            stop_ing = threading.Event()
            t_ing = threading.Thread(
                target=_sample_pid_rss,
                args=(kura.server.proc.pid, stop_ing, rss_ing),
                daemon=True,
            )
            t_ing.start()
            ing_info = kura.ingest_parquet_dataset(
                [stress_parquet], batch_rows=50, max_batch_bytes=32 * 1024 * 1024, compact=True
            )
            stop_ing.set()
            t_ing.join(timeout=2)

            kura.restart_cold()
            assert kura.server.proc is not None
            rss_q: dict[str, float] = {"peak_rss_mb": 0.0}
            stop_q = threading.Event()
            t_q = threading.Thread(
                target=_sample_pid_rss,
                args=(kura.server.proc.pid, stop_q, rss_q),
                daemon=True,
            )
            t_q.start()
            m = kura.run_trace_load(
                stress_trace_id,
                expected_stress_rows,
                cold=False,  # freshly restarted cold above
                latency_ms=s3_latency_ms,
                iteration=0,
                variant="stress_200mb_cold",
            )
            stop_q.set()
            t_q.join(timeout=2)
            out["stress_200mb"] = {
                "latency_ms": m.latency_ms,
                "rows_matched": m.rows_matched,
                "bytes_read": m.bytes_read,
                "s3_requests": m.s3_requests,
                "ingest_compact_peak_rss_mb": rss_ing["peak_rss_mb"],
                "cold_query_peak_rss_mb": rss_q["peak_rss_mb"],
                "total_object_bytes": ing_info["stats"]["total_object_bytes"],
                "ingest_seconds": ing_info["ingest_seconds"],
                "compact_seconds": ing_info["compact"].get("wall_seconds", 0),
                "error_count": m.error_count,
                "parity_ok": m.parity_ok,
                "parity_diff": m.parity_diff,
            }
        finally:
            kura.close()

    # 2. Fault injection: S3 PUT HTTP 500, TCP reset, and writer SIGKILL + 0ms post-compact check!
    faults: dict[str, Any] = {}
    with tempfile.TemporaryDirectory() as td:
        kura = KuraBaseline(
            kura_bin=kura_bin,
            work_dir=Path(td),
            proxy_endpoint=proxy_endpoint,
            s3_direct_endpoint=s3_direct_endpoint,
            bucket="kura-fault-test-v2",
            prefix="fault",
            http_port=18097,
            s3_max_retries=2,
        )
        try:
            for mode in ("http_500", "drop_connection"):
                kura.reset_storage_and_start()
                b1 = _make_kura_fault_batch(f"{mode}_b1", 40, 1)
                b2 = _make_kura_fault_batch(f"{mode}_b2", 40, 2)
                b3 = _make_kura_fault_batch(f"{mode}_b3", 40, 3)

                r1 = kura._client.post("/v1/ingest", json={"batch_id": "b1", "spans": b1})
                assert r1.status_code == 200, r1.text

                control.post("/__kura_control/reset", json={"keep_config": False}).raise_for_status()
                control.post(
                    "/__kura_control/config",
                    json={"fail_puts_after": 0, "fail_puts_count": 1000, "fail_mode": mode},
                ).raise_for_status()

                r2_status = None
                r2_err = None
                try:
                    r2 = kura._client.post("/v1/ingest", json={"batch_id": "b2", "spans": b2})
                    r2_status = r2.status_code
                    r2_err = r2.text[:200]
                except Exception as exc:
                    r2_err = str(exc)

                proxy_after = control.get("/__kura_control/stats").json()["stats"]
                control.post("/__kura_control/reset", json={"keep_config": False}).raise_for_status()

                q1 = _parse_ndjson(kura._client.get(f"/v1/traces/{b1[0]['trace_id']}").text)
                q2 = _parse_ndjson(kura._client.get(f"/v1/traces/{b2[0]['trace_id']}").text)
                r3 = kura._client.post("/v1/ingest", json={"batch_id": "b3", "spans": b3})
                q3 = _parse_ndjson(kura._client.get(f"/v1/traces/{b3[0]['trace_id']}").text)

                kura.restart_cold()
                q1_post = _parse_ndjson(kura._client.get(f"/v1/traces/{b1[0]['trace_id']}").text)
                q2_post = _parse_ndjson(kura._client.get(f"/v1/traces/{b2[0]['trace_id']}").text)
                q3_post = _parse_ndjson(kura._client.get(f"/v1/traces/{b3[0]['trace_id']}").text)

                passed = (
                    (r2_status is None or r2_status >= 500)
                    and proxy_after["errors_injected"] >= 1
                    and len(q1) == len(b1)
                    and len(q2) == 0
                    and r3.status_code == 200
                    and len(q3) == len(b3)
                    and len(q1_post) == len(b1)
                    and len(q2_post) == 0
                    and len(q3_post) == len(b3)
                )
                faults[f"kura_dropped_put_{mode}"] = {
                    "passed": passed,
                    "fault_injected_count": proxy_after["errors_injected"],
                    "b2_http_status": r2_status,
                    "b2_error_snippet": r2_err,
                    "b1_rows_intact": len(q1),
                    "b2_ghost_rows": len(q2),
                    "b3_recovery_status": r3.status_code,
                    "post_restart_b1_rows": len(q1_post),
                    "post_restart_b2_ghost_rows": len(q2_post),
                    "post_restart_b3_rows": len(q3_post),
                }

            # Scenario 3: Writer SIGKILL mid-ingest + immediate 0ms post-compaction check!
            kura.reset_storage_and_start()
            b1 = _make_kura_fault_batch("sigkill_b1", 60, 10)
            b2 = _make_kura_fault_batch("sigkill_b2", 120, 11)
            b3 = _make_kura_fault_batch("sigkill_b3", 40, 12)
            assert kura._client.post("/v1/ingest", json={"batch_id": "s1", "spans": b1}).status_code == 200

            control.post("/__kura_control/reset", json={"keep_config": False}).raise_for_status()
            control.post("/__kura_control/config", json={"latency_ms": 150.0}).raise_for_status()

            inflight: dict[str, Any] = {"status": None, "err": None}

            def _send_b2() -> None:
                try:
                    with httpx.Client(base_url=kura.server.base_url, timeout=10.0) as c:
                        r = c.post("/v1/ingest", json={"batch_id": "s2", "spans": b2})
                        inflight["status"] = r.status_code
                except Exception as exc:
                    inflight["err"] = str(exc)

            th = threading.Thread(target=_send_b2)
            th.start()
            time.sleep(0.05)
            kura.server.kill_hard()
            th.join(timeout=5)

            control.post("/__kura_control/reset", json={"keep_config": False}).raise_for_status()
            kura.server.start()

            q1_after = _parse_ndjson(kura._client.get(f"/v1/traces/{b1[0]['trace_id']}").text)
            q2_after = _parse_ndjson(kura._client.get(f"/v1/traces/{b2[0]['trace_id']}").text)
            r3 = kura._client.post("/v1/ingest", json={"batch_id": "s3", "spans": b3})
            q3_after = _parse_ndjson(kura._client.get(f"/v1/traces/{b3[0]['trace_id']}").text)

            # Compact and IMMEDIATELY query at 0ms (no sleep!) — proves zero Zenith visibility gap!
            r_comp = kura._client.post("/v1/compact")
            q1_imm = _parse_ndjson(kura._client.get(f"/v1/traces/{b1[0]['trace_id']}").text)
            q3_imm = _parse_ndjson(kura._client.get(f"/v1/traces/{b3[0]['trace_id']}").text)

            b2_atomic = len(q2_after) in (0, len(b2))
            passed = (
                len(q1_after) == len(b1)
                and b2_atomic
                and r3.status_code == 200
                and len(q3_after) == len(b3)
                and r_comp.status_code == 200
                and len(q1_imm) == len(b1)
                and len(q3_imm) == len(b3)
            )
            faults["kura_writer_sigkill"] = {
                "passed": passed,
                "post_compact_visibility_gap": len(q1_imm) != len(b1) or len(q3_imm) != len(b3),
                "inflight_b2_response": inflight,
                "b1_committed_survived": len(q1_after),
                "b2_inflight_rows_after_restart": len(q2_after),
                "b2_atomic": b2_atomic,
                "b3_post_restart_rows": len(q3_after),
                "post_crash_compact_status": r_comp.status_code,
                "b1_immediate_0ms_post_compact": len(q1_imm),
                "b3_immediate_0ms_post_compact": len(q3_imm),
            }
        finally:
            kura.close()

    control.close()
    out["fault_injection"] = faults
    return out
