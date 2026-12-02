"""Specialized Phase 1 test suites:
- Query (e): OTLP ingest-to-query freshness (OTLP/JSON + OTLP/protobuf probe).
- Query (f): 200 MB single-trace memory ceiling test (with 20ms RSS sampling).
- Fault injection: dropped S3 PUT (HTTP 500 + TCP reset) and writer SIGKILL crash recovery.
"""

from __future__ import annotations

import json
import os
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any

import duckdb
import httpx
import psutil
import pyarrow as pa
import pyarrow.parquet as pq
from opentelemetry.proto.collector.trace.v1.trace_service_pb2 import ExportTraceServiceRequest
from opentelemetry.proto.trace.v1.trace_pb2 import ResourceSpans, ScopeSpans, Span

from kura_bench.duckdb_baseline import (
    S3_ACCESS_KEY,
    S3_REGION,
    S3_SECRET_KEY,
    clear_prefix,
    ensure_bucket,
    make_s3_client,
)
from kura_bench.generator import (
    BASE_EPOCH_MS,
    SPAN_ARROW_SCHEMA,
    encode_ulid,
    generate_stress_200mb_trace,
    ulid_from_u128,
    ulid_to_hex,
)
from kura_bench.oracle import (
    compare_exact,
    normalize_trace_rows,
    payload_checksum,
)
from kura_bench.zenith_baseline import ZenithBaseline


def _build_otlp_json_trace(iter_idx: int) -> tuple[str, str, dict[str, Any], list[dict[str, Any]]]:
    """Build a 5-span OTLP/JSON ExportTraceServiceRequest and its canonical expected spans.

    Note: Zenith's OTLP parser left-pads 8-byte OTLP spanIds with 8 zero bytes into a 16-byte
    ULID, so we compute both the OTLP hex IDs and the exact expected ULIDs deterministically.
    """
    now_ms = BASE_EPOCH_MS + 90_000_000 + iter_idx * 10_000
    trace_ulid = encode_ulid(now_ms, 0xABCD0000 + iter_idx)
    trace_hex = ulid_to_hex(trace_ulid)
    token = f"freshotlp{iter_idx}tok"

    otlp_spans: list[dict[str, Any]] = []
    expected_rows: list[dict[str, Any]] = []
    root_span_u64 = 0x1000_0000_0000_0001 + iter_idx * 100
    root_hex = f"{root_span_u64:016x}"
    root_ulid = ulid_from_u128(root_span_u64)

    for i in range(5):
        sid_u64 = root_span_u64 + i
        sid_hex = f"{sid_u64:016x}"
        sid_ulid = ulid_from_u128(sid_u64)
        parent_hex = "" if i == 0 else root_hex
        parent_ulid = None if i == 0 else root_ulid
        start_ms = now_ms + i * 50
        end_ms = start_ms + 120
        prompt_text = f"Fresh OTLP prompt iter={iter_idx} span={i} marker={token} " + ("x" * 2048)
        comp_text = f"Fresh completion {i}"
        otlp_spans.append(
            {
                "traceId": trace_hex,
                "spanId": sid_hex,
                "parentSpanId": parent_hex,
                "name": "agent.run" if i == 0 else f"llm.step_{i}",
                "startTimeUnixNano": str(start_ms * 1_000_000),
                "endTimeUnixNano": str(end_ms * 1_000_000),
                "status": {"code": 1, "message": ""},
                "attributes": [
                    {"key": "gen_ai.system", "value": {"stringValue": "anthropic"}},
                    {"key": "gen_ai.request.model", "value": {"stringValue": "claude-sonnet-4-6"}},
                    {"key": "gen_ai.prompt", "value": {"stringValue": prompt_text}},
                    {"key": "gen_ai.completion", "value": {"stringValue": comp_text}},
                    {"key": "user.id", "value": {"stringValue": "code-reviewer"}},
                    {"key": "session.id", "value": {"stringValue": f"thread-otlp-{iter_idx}"}},
                ],
            }
        )
        expected_rows.append(
            {
                "span_id": sid_ulid,
                "parent_span_id": parent_ulid,
                "start_time_ms": start_ms,
                "end_time_ms": end_ms,
                "payload_sha": payload_checksum(prompt_text, comp_text, None),
            }
        )

    payload = {
        "resourceSpans": [
            {
                "resource": {
                    "attributes": [
                        {"key": "service.name", "value": {"stringValue": "kura-otlp-probe"}}
                    ]
                },
                "scopeSpans": [{"spans": otlp_spans}],
            }
        ]
    }
    expected_rows.sort(key=lambda r: (r["start_time_ms"], r["span_id"]))
    return trace_ulid, token, payload, expected_rows


def run_otlp_freshness_zenith(
    zen: ZenithBaseline,
    *,
    iterations: int = 5,
    s3_latency_ms: float = 20.0,
) -> dict[str, Any]:
    """Query (e) for Zenith: OTLP/JSON ingest-to-query freshness + OTLP/protobuf probe."""
    # Probe standard OTLP/protobuf support first (most real OTel SDKs default to protobuf!)
    pb_req = ExportTraceServiceRequest(
        resource_spans=[
            ResourceSpans(
                scope_spans=[
                    ScopeSpans(
                        spans=[
                            Span(
                                trace_id=bytes.fromhex("01" * 16),
                                span_id=bytes.fromhex("02" * 8),
                                name="otlp.protobuf.probe",
                                start_time_unix_nano=BASE_EPOCH_MS * 1_000_000,
                                end_time_unix_nano=(BASE_EPOCH_MS + 10) * 1_000_000,
                            )
                        ]
                    )
                ]
            )
        ]
    )
    pb_resp = zen._client.post(
        "/v1/traces",
        content=pb_req.SerializeToString(),
        headers={"content-type": "application/x-protobuf"},
    )
    protobuf_support = {
        "status_code": pb_resp.status_code,
        "supported": pb_resp.status_code == 200,
        "response_snippet": pb_resp.text[:200],
    }

    # Timed OTLP/JSON ingest-to-query freshness runs
    zen._reset_proxy(latency_ms=s3_latency_ms)
    latencies_ms: list[float] = []
    bytes_written_list: list[int] = []
    bytes_read_list: list[int] = []
    errors = 0
    all_parity = True

    for i in range(iterations):
        trace_ulid, _token, payload, expected = _build_otlp_json_trace(i)
        zen._reset_proxy(latency_ms=s3_latency_ms)
        t0 = time.perf_counter()
        r = zen._client.post("/v1/traces", json=payload)
        if r.status_code != 200:
            errors += 1
            all_parity = False
            continue
        # Poll until query returns all 5 spans
        matched = False
        actual: list[dict[str, Any]] = []
        deadline = time.perf_counter() + 10.0
        while time.perf_counter() < deadline:
            res = zen.execute_sql(
                "SELECT span_id, parent_span_id, start_time_ms, end_time_ms, prompt, completion, tool_io_text "
                f"FROM spans WHERE trace_id = '{trace_ulid}'"
            )
            if len(res["rows"]) == len(expected):
                actual = []
                for row in res["rows"]:
                    f = row["fields"]
                    pid = f.get("parent_span_id")
                    actual.append(
                        {
                            "span_id": str(f.get("span_id")),
                            "parent_span_id": None if pid in (None, "", "00000000000000000000000000") else str(pid),
                            "start_time_ms": int(f.get("start_time_ms")),
                            "end_time_ms": int(f.get("end_time_ms")),
                            "payload_sha": payload_checksum(f.get("prompt"), f.get("completion"), f.get("tool_io_text")),
                        }
                    )
                actual.sort(key=lambda x: (x["start_time_ms"], x["span_id"]))
                matched = True
                break
            time.sleep(0.005)
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        ok, _diff = compare_exact(expected, actual)
        if not matched or not ok:
            all_parity = False
            errors += 1
        stats = zen._proxy_stats()
        latencies_ms.append(round(elapsed_ms, 3))
        bytes_written_list.append(int(stats["bytes_written"]))
        bytes_read_list.append(int(stats["bytes_read"]))

    return {
        "engine": "zenith_s3",
        "s3_latency_ms": s3_latency_ms,
        "otlp_protobuf_probe": protobuf_support,
        "iterations": iterations,
        "latencies_ms": latencies_ms,
        "median_ms": round(statistics.median(latencies_ms), 3) if latencies_ms else None,
        "min_ms": min(latencies_ms) if latencies_ms else None,
        "max_ms": max(latencies_ms) if latencies_ms else None,
        "median_bytes_written": int(statistics.median(bytes_written_list)) if bytes_written_list else 0,
        "median_bytes_read": int(statistics.median(bytes_read_list)) if bytes_read_list else 0,
        "error_count": errors,
        "parity_ok": all_parity,
    }


def run_otlp_freshness_duckdb_s3(
    *,
    proxy_endpoint: str,
    s3_direct_endpoint: str,
    bucket: str = "kura-otlp-fresh",
    iterations: int = 5,
    s3_latency_ms: float = 20.0,
) -> dict[str, Any]:
    """Query (e) for DuckDB over S3: OTLP/JSON -> Parquet micro-batch S3 PUT -> DuckDB S3 query."""
    ensure_bucket(s3_direct_endpoint, bucket)
    clear_prefix(s3_direct_endpoint, bucket, "")
    proxy_hostport = proxy_endpoint.replace("http://", "").replace("https://", "")
    control = httpx.Client(base_url=proxy_endpoint, timeout=30.0)
    s3 = make_s3_client(proxy_endpoint)

    latencies_ms: list[float] = []
    bytes_written_list: list[int] = []
    bytes_read_list: list[int] = []
    errors = 0
    all_parity = True

    try:
        for i in range(iterations):
            trace_ulid, _token, payload, expected = _build_otlp_json_trace(100 + i)
            control.post("/__kura_control/reset", json={"keep_config": False}).raise_for_status()
            control.post("/__kura_control/config", json={"latency_ms": s3_latency_ms}).raise_for_status()

            t0 = time.perf_counter()
            # Parse OTLP/JSON into Arrow table and PUT Parquet micro-batch to S3
            rows_dict: dict[str, list[Any]] = {f.name: [] for f in SPAN_ARROW_SCHEMA}
            for rs in payload["resourceSpans"]:
                for ss in rs["scopeSpans"]:
                    for sp in ss["spans"]:
                        attrs = {kv["key"]: kv["value"].get("stringValue") for kv in sp["attributes"]}
                        sid_ulid = ulid_from_u128(int(sp["spanId"], 16))
                        pid_ulid = ulid_from_u128(int(sp["parentSpanId"], 16)) if sp["parentSpanId"] else None
                        start_ms = int(sp["startTimeUnixNano"]) // 1_000_000
                        end_ms = int(sp["endTimeUnixNano"]) // 1_000_000
                        rows_dict["trace_id"].append(trace_ulid)
                        rows_dict["span_id"].append(sid_ulid)
                        rows_dict["parent_span_id"].append(pid_ulid)
                        rows_dict["thread_id"].append(attrs.get("session.id", ""))
                        rows_dict["turn_index"].append(0)
                        rows_dict["agent"].append(attrs.get("user.id", ""))
                        rows_dict["name"].append(sp["name"])
                        rows_dict["span_type"].append("llm")
                        rows_dict["status"].append("ok")
                        rows_dict["model"].append(attrs.get("gen_ai.request.model"))
                        rows_dict["provider"].append(attrs.get("gen_ai.system"))
                        rows_dict["tool_name"].append(None)
                        rows_dict["start_time_ms"].append(start_ms)
                        rows_dict["end_time_ms"].append(end_ms)
                        rows_dict["arrival_time_ms"].append(end_ms)
                        rows_dict["input_tokens"].append(512)
                        rows_dict["output_tokens"].append(32)
                        rows_dict["cost_usd"].append(0.001)
                        rows_dict["prompt"].append(attrs.get("gen_ai.prompt"))
                        rows_dict["completion"].append(attrs.get("gen_ai.completion"))
                        rows_dict["tool_io_text"].append(None)
                        rows_dict["attributes_json"].append(json.dumps(attrs))

            buf = pa.BufferOutputStream()
            pq.write_table(pa.table(rows_dict, schema=SPAN_ARROW_SCHEMA), buf, compression="zstd")
            key = f"microbatch-{i:04d}.parquet"
            s3.put_object(Bucket=bucket, Key=key, Body=buf.getvalue().to_pybytes())

            # Immediately query from fresh DuckDB over S3
            con = duckdb.connect()
            con.execute("LOAD httpfs;")
            con.execute(
                f"""
                CREATE SECRET s3_fresh (
                    TYPE S3, KEY_ID '{S3_ACCESS_KEY}', SECRET '{S3_SECRET_KEY}',
                    REGION '{S3_REGION}', ENDPOINT '{proxy_hostport}',
                    URL_STYLE 'path', USE_SSL false
                );
                """
            )
            qrows = con.execute(
                f"""
                SELECT span_id, parent_span_id, start_time_ms, end_time_ms,
                       prompt, completion, tool_io_text
                FROM read_parquet('s3://{bucket}/*.parquet')
                WHERE trace_id = ?
                ORDER BY start_time_ms ASC, span_id ASC
                """,
                [trace_ulid],
            ).fetchall()
            con.close()
            elapsed_ms = (time.perf_counter() - t0) * 1000.0

            actual = [
                {
                    "span_id": r[0],
                    "parent_span_id": r[1],
                    "start_time_ms": int(r[2]),
                    "end_time_ms": int(r[3]),
                    "payload_sha": payload_checksum(r[4], r[5], r[6]),
                }
                for r in qrows
            ]
            ok, _diff = compare_exact(expected, actual)
            if not ok:
                all_parity = False
                errors += 1
            stats = control.get("/__kura_control/stats").json()["stats"]
            latencies_ms.append(round(elapsed_ms, 3))
            bytes_written_list.append(int(stats["bytes_written"]))
            bytes_read_list.append(int(stats["bytes_read"]))
    finally:
        control.close()

    return {
        "engine": "duckdb_parquet_microbatch_s3",
        "s3_latency_ms": s3_latency_ms,
        "iterations": iterations,
        "latencies_ms": latencies_ms,
        "median_ms": round(statistics.median(latencies_ms), 3) if latencies_ms else None,
        "min_ms": min(latencies_ms) if latencies_ms else None,
        "max_ms": max(latencies_ms) if latencies_ms else None,
        "median_bytes_written": int(statistics.median(bytes_written_list)) if bytes_written_list else 0,
        "median_bytes_read": int(statistics.median(bytes_read_list)) if bytes_read_list else 0,
        "error_count": errors,
        "parity_ok": all_parity,
    }


def _sample_pid_rss(pid: int, stop_ev: threading.Event, out: dict[str, float]) -> None:
    peak = 0.0
    try:
        proc = psutil.Process(pid)
    except psutil.Error:
        return
    while not stop_ev.is_set():
        try:
            rss = proc.memory_info().rss / (1024 * 1024)
            if rss > peak:
                peak = rss
        except psutil.Error:
            break
        time.sleep(0.02)
    out["peak_rss_mb"] = round(peak, 2)


def run_stress_200mb_suite(
    *,
    stress_dir: Path,
    zen_bin: Path,
    proxy_endpoint: str,
    s3_direct_endpoint: str,
    target_bytes: int = 200 * 1024 * 1024,
    s3_latency_ms: float = 20.0,
) -> dict[str, Any]:
    """Query (f): 200 MB single-trace memory ceiling test on Zenith + DuckDB (Parquet & Vortex)."""
    stress_meta = generate_stress_200mb_trace(stress_dir, target_bytes=target_bytes, seed=20261299)
    pq_path = Path(stress_meta["parquet_path"])
    trace_id = stress_meta["trace_id"]

    # Compute exact oracle expectation for the 200 MB trace
    con_oracle = duckdb.connect()
    oracle_rows = con_oracle.execute(
        f"""
        SELECT span_id, parent_span_id, name, span_type, status,
               start_time_ms, end_time_ms, prompt, completion, tool_io_text
        FROM read_parquet('{pq_path}')
        WHERE trace_id = ?
        ORDER BY start_time_ms ASC, span_id ASC
        """,
        [trace_id],
    ).fetchall()
    expected = normalize_trace_rows(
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
            for r in oracle_rows
        ]
    )
    # Also write Vortex copy of the 200 MB trace
    vx_path = stress_dir / "stress_200mb.vortex"
    con_oracle.execute("LOAD vortex;")
    con_oracle.execute(f"COPY (SELECT * FROM read_parquet('{pq_path}')) TO '{vx_path}' (FORMAT VORTEX)")
    con_oracle.close()
    stress_meta["vortex_bytes"] = vx_path.stat().st_size

    # Upload both Parquet and Vortex copies to S3
    bucket = "kura-stress-200mb"
    ensure_bucket(s3_direct_endpoint, bucket)
    clear_prefix(s3_direct_endpoint, bucket, "")
    s3 = make_s3_client(s3_direct_endpoint)
    s3.upload_file(str(pq_path), bucket, "stress_200mb.parquet")
    s3.upload_file(str(vx_path), bucket, "stress_200mb.vortex")

    results: dict[str, Any] = {"fixture": stress_meta, "engines": {}}

    # 1. DuckDB Parquet & Vortex in isolated child processes for clean peak RSS measurement
    control = httpx.Client(base_url=proxy_endpoint, timeout=30.0)
    proxy_hostport = proxy_endpoint.replace("http://", "").replace("https://", "")
    expected_digest = payload_checksum(
        json.dumps([r["payload_sha"] for r in expected]),
        str(len(expected)),
        trace_id,
    )

    for fmt, key in (("duckdb_parquet", "stress_200mb.parquet"), ("duckdb_vortex", "stress_200mb.vortex")):
        control.post("/__kura_control/reset", json={"keep_config": False}).raise_for_status()
        control.post("/__kura_control/config", json={"latency_ms": s3_latency_ms}).raise_for_status()

        child_code = f"""
import json, os, time, duckdb
from kura_bench.oracle import normalize_trace_rows, payload_checksum
os.environ["AWS_ACCESS_KEY_ID"] = "{S3_ACCESS_KEY}"
os.environ["AWS_SECRET_ACCESS_KEY"] = "{S3_SECRET_KEY}"
os.environ["AWS_REGION"] = "{S3_REGION}"
os.environ["AWS_ENDPOINT_URL"] = "{proxy_endpoint}"
os.environ["AWS_ALLOW_HTTP"] = "true"
os.environ["AWS_VIRTUAL_HOSTED_STYLE_REQUEST"] = "false"
t0 = time.perf_counter()
con = duckdb.connect()
con.execute("LOAD httpfs;")
{"con.execute('LOAD vortex;')" if fmt == "duckdb_vortex" else ""}
con.execute("CREATE SECRET s (TYPE S3, KEY_ID '{S3_ACCESS_KEY}', SECRET '{S3_SECRET_KEY}', REGION '{S3_REGION}', ENDPOINT '{proxy_hostport}', URL_STYLE 'path', USE_SSL false);")
fn = "read_vortex" if "{fmt}" == "duckdb_vortex" else "read_parquet"
rows = con.execute(f"SELECT span_id, parent_span_id, name, span_type, status, start_time_ms, end_time_ms, prompt, completion, tool_io_text FROM {{fn}}('s3://{bucket}/{key}') WHERE trace_id = ? ORDER BY start_time_ms ASC, span_id ASC", ["{trace_id}"]).fetchall()
norm = normalize_trace_rows([{{"span_id": r[0], "parent_span_id": r[1], "name": r[2], "span_type": r[3], "status": r[4], "start_time_ms": r[5], "end_time_ms": r[6], "prompt": r[7], "completion": r[8], "tool_io_text": r[9]}} for r in rows])
digest = payload_checksum(json.dumps([r["payload_sha"] for r in norm]), str(len(norm)), "{trace_id}")
elapsed_ms = (time.perf_counter() - t0) * 1000.0
print(json.dumps({{"rows": len(norm), "digest": digest, "elapsed_ms": round(elapsed_ms, 2)}}))
"""
        proc = subprocess.Popen(
            [sys.executable, "-c", child_code],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        rss_out: dict[str, float] = {"peak_rss_mb": 0.0}
        stop_ev = threading.Event()
        sampler = threading.Thread(target=_sample_pid_rss, args=(proc.pid, stop_ev, rss_out), daemon=True)
        sampler.start()
        stdout, stderr = proc.communicate(timeout=180)
        stop_ev.set()
        sampler.join(timeout=2)
        stats = control.get("/__kura_control/stats").json()["stats"]
        if proc.returncode != 0:
            results["engines"][fmt] = {
                "error_count": 1,
                "parity_ok": False,
                "error": stderr[-500:],
                "peak_rss_mb": rss_out["peak_rss_mb"],
            }
        else:
            parsed = json.loads(stdout.strip().splitlines()[-1])
            results["engines"][fmt] = {
                "latency_ms": parsed["elapsed_ms"],
                "rows_matched": parsed["rows"],
                "bytes_read": int(stats["bytes_read"]),
                "s3_requests": dict(stats["requests_by_method"]),
                "peak_rss_mb": rss_out["peak_rss_mb"],
                "error_count": 0,
                "parity_ok": parsed["digest"] == expected_digest,
            }

    # 2. Zenith 200 MB single-trace stress test (ingest + compact + cold query)
    with tempfile.TemporaryDirectory() as ztd:
        zen = ZenithBaseline(
            zen_bin=zen_bin,
            work_dir=Path(ztd),
            proxy_endpoint=proxy_endpoint,
            s3_direct_endpoint=s3_direct_endpoint,
            bucket="zenith-stress-200mb",
            http_port=18089,
            grpc_port=15059,
        )
        try:
            zen.reset_storage_and_start()
            assert zen.server.proc is not None
            rss_ingest: dict[str, float] = {"peak_rss_mb": 0.0}
            stop_ing = threading.Event()
            t_ing = threading.Thread(
                target=_sample_pid_rss,
                args=(zen.server.proc.pid, stop_ing, rss_ingest),
                daemon=True,
            )
            t_ing.start()
            ing_err = None
            ing_info: dict[str, Any] = {}
            try:
                ing_info = zen.ingest_parquet_dataset(
                    [pq_path], batch_rows=50, max_batch_bytes=32 * 1024 * 1024, compact=True
                )
            except Exception as exc:
                ing_err = str(exc)
            stop_ing.set()
            t_ing.join(timeout=2)

            if ing_err is not None:
                results["engines"]["zenith_s3"] = {
                    "error_count": 1,
                    "parity_ok": False,
                    "error": ing_err,
                    "ingest_compact_peak_rss_mb": rss_ingest["peak_rss_mb"],
                }
            else:
                zen.restart_cold()
                assert zen.server.proc is not None
                rss_q: dict[str, float] = {"peak_rss_mb": 0.0}
                stop_q = threading.Event()
                t_q = threading.Thread(
                    target=_sample_pid_rss,
                    args=(zen.server.proc.pid, stop_q, rss_q),
                    daemon=True,
                )
                t_q.start()
                m = zen.run_trace_load(
                    trace_id,
                    expected,
                    cold=False,  # already freshly restarted cold above so sampler tracks the same PID
                    latency_ms=s3_latency_ms,
                    iteration=0,
                    variant="stress_200mb_cold",
                )
                stop_q.set()
                t_q.join(timeout=2)
                results["engines"]["zenith_s3"] = {
                    "latency_ms": m.latency_ms,
                    "rows_matched": m.rows_matched,
                    "bytes_read": m.bytes_read,
                    "s3_requests": m.s3_requests,
                    "ingest_compact_peak_rss_mb": rss_ingest["peak_rss_mb"],
                    "cold_query_peak_rss_mb": rss_q["peak_rss_mb"],
                    "segment_bytes": ing_info.get("segments_bytes", 0),
                    "ingest_seconds": ing_info.get("ingest_seconds", 0),
                    "compact_seconds": ing_info.get("compact", {}).get("wall_seconds", 0),
                    "error_count": m.error_count,
                    "parity_ok": m.parity_ok,
                    "parity_diff": m.parity_diff,
                }
        finally:
            zen.close()
    control.close()
    return results


def _make_fault_batch(batch_tag: str, count: int, seed_offset: int) -> list[dict[str, Any]]:
    base_ts = BASE_EPOCH_MS + 50_000_000 + seed_offset * 100_000
    tid = encode_ulid(base_ts, 0xF00000 + seed_offset)
    spans = []
    root_sid = encode_ulid(base_ts, 0xF10000 + seed_offset * 1000)
    for i in range(count):
        sid = root_sid if i == 0 else encode_ulid(base_ts + i, 0xF10000 + seed_offset * 1000 + i)
        spans.append(
            {
                "trace_id": tid,
                "span_id": sid,
                "parent_span_id": None if i == 0 else root_sid,
                "start_time_ms": base_ts + i * 10,
                "end_time_ms": base_ts + i * 10 + 50,
                "span_type": "llm",
                "status": "ok",
                "provider": "anthropic",
                "model": "claude-sonnet-4-6",
                "prompt": f"fault-test batch={batch_tag} idx={i} " + ("payload " * 256),
                "completion": f"reply-{batch_tag}-{i}",
                "tool_io_text": None,
                "user_id": "deploy-bot",
                "session_id": f"thread-fault-{batch_tag}",
                "request_id": "llm.chat",
                "metadata": {"batch": batch_tag, "turn_index": 0},
            }
        )
    return spans


def run_fault_injection_suite(
    *,
    zen_bin: Path,
    proxy_endpoint: str,
    s3_direct_endpoint: str,
) -> dict[str, Any]:
    """Run dropped S3 PUT (HTTP 500 + TCP reset) and writer SIGKILL crash checks on Zenith."""
    control = httpx.Client(base_url=proxy_endpoint, timeout=30.0)
    report: dict[str, Any] = {}

    with tempfile.TemporaryDirectory() as ztd:
        zen = ZenithBaseline(
            zen_bin=zen_bin,
            work_dir=Path(ztd),
            proxy_endpoint=proxy_endpoint,
            s3_direct_endpoint=s3_direct_endpoint,
            bucket="zenith-fault-test",
            http_port=18088,
            grpc_port=15058,
        )
        try:
            # --- Scenario 1 & 2: Dropped S3 PUT (HTTP 500 and TCP drop_connection) ---
            for mode in ("http_500", "drop_connection"):
                zen.reset_storage_and_start()
                b1 = _make_fault_batch(f"{mode}_b1", 40, 1)
                b2 = _make_fault_batch(f"{mode}_b2_dropped", 40, 2)
                b3 = _make_fault_batch(f"{mode}_b3_recovery", 40, 3)

                r1 = zen._client.post("/v1/ingest", json={"tenant_id": 0, "spans": b1})
                assert r1.status_code == 200, f"b1 failed: {r1.text}"

                # Arm proxy to fail all S3 PUTs (exceeds object_store's 10 built-in retries)
                control.post("/__kura_control/reset", json={"keep_config": False}).raise_for_status()
                control.post(
                    "/__kura_control/config",
                    json={"fail_puts_after": 0, "fail_puts_count": 1000, "fail_mode": mode},
                ).raise_for_status()

                r2_status = None
                r2_error = None
                try:
                    r2 = zen._client.post("/v1/ingest", json={"tenant_id": 0, "spans": b2})
                    r2_status = r2.status_code
                    r2_error = r2.text[:200]
                except Exception as exc:
                    r2_error = str(exc)

                proxy_after_fault = control.get("/__kura_control/stats").json()["stats"]
                # Disarm fault
                control.post("/__kura_control/reset", json={"keep_config": False}).raise_for_status()

                # Check b1 intact, b2 NOT falsely committed, and b3 recovers cleanly!
                q1 = zen.execute_sql(f"SELECT span_id FROM spans WHERE trace_id = '{b1[0]['trace_id']}'")
                q2 = zen.execute_sql(f"SELECT span_id FROM spans WHERE trace_id = '{b2[0]['trace_id']}'")

                r3 = zen._client.post("/v1/ingest", json={"tenant_id": 0, "spans": b3})
                q3 = (
                    zen.execute_sql(f"SELECT span_id FROM spans WHERE trace_id = '{b3[0]['trace_id']}'")
                    if r3.status_code == 200
                    else {"rows": []}
                )
                # Also verify restart durability after recovery
                zen.restart_cold()
                q1_post = zen.execute_sql(f"SELECT span_id FROM spans WHERE trace_id = '{b1[0]['trace_id']}'")
                q3_post = zen.execute_sql(f"SELECT span_id FROM spans WHERE trace_id = '{b3[0]['trace_id']}'")

                rejected_properly = r2_status is None or r2_status >= 500
                passed = (
                    rejected_properly
                    and proxy_after_fault["errors_injected"] >= 1
                    and len(q1["rows"]) == len(b1)
                    and len(q2["rows"]) == 0
                    and r3.status_code == 200
                    and len(q3["rows"]) == len(b3)
                    and len(q1_post["rows"]) == len(b1)
                    and len(q3_post["rows"]) == len(b3)
                )
                report[f"zenith_dropped_put_{mode}"] = {
                    "passed": passed,
                    "fault_injected_count": proxy_after_fault["errors_injected"],
                    "b2_http_status": r2_status,
                    "b2_error_snippet": r2_error,
                    "b1_rows_intact": len(q1["rows"]),
                    "b2_ghost_rows": len(q2["rows"]),
                    "b3_recovery_status": r3.status_code,
                    "b3_rows_recovered": len(q3["rows"]),
                    "post_restart_b1_rows": len(q1_post["rows"]),
                    "post_restart_b3_rows": len(q3_post["rows"]),
                }

            # --- Scenario 3: Writer SIGKILL mid-ingest crash recovery ---
            zen.reset_storage_and_start()
            b1 = _make_fault_batch("sigkill_b1_committed", 60, 10)
            b2 = _make_fault_batch("sigkill_b2_inflight", 120, 11)
            b3 = _make_fault_batch("sigkill_b3_post_restart", 40, 12)

            r1 = zen._client.post("/v1/ingest", json={"tenant_id": 0, "spans": b1})
            assert r1.status_code == 200

            # Add 150ms S3 PUT latency so SIGKILL lands right while WAL PUT is in flight!
            control.post("/__kura_control/reset", json={"keep_config": False}).raise_for_status()
            control.post("/__kura_control/config", json={"latency_ms": 150.0}).raise_for_status()

            inflight_result: dict[str, Any] = {"status": None, "err": None}

            def send_b2() -> None:
                try:
                    with httpx.Client(base_url=zen.server.base_url, timeout=10.0) as c:
                        r = c.post("/v1/ingest", json={"tenant_id": 0, "spans": b2})
                        inflight_result["status"] = r.status_code
                except Exception as exc:
                    inflight_result["err"] = str(exc)

            th = threading.Thread(target=send_b2)
            th.start()
            time.sleep(0.05)  # Kill server mid-WAL-PUT
            zen.server.kill_hard()
            th.join(timeout=5)

            control.post("/__kura_control/reset", json={"keep_config": False}).raise_for_status()
            # Restart server cold against the same Postgres + S3
            zen.server.start(clear_cache=True)

            q1_after = zen.execute_sql(f"SELECT span_id FROM spans WHERE trace_id = '{b1[0]['trace_id']}'")
            q2_after = zen.execute_sql(f"SELECT span_id FROM spans WHERE trace_id = '{b2[0]['trace_id']}'")
            r3 = zen._client.post("/v1/ingest", json={"tenant_id": 0, "spans": b3})
            q3_after = (
                zen.execute_sql(f"SELECT span_id FROM spans WHERE trace_id = '{b3[0]['trace_id']}'")
                if r3.status_code == 200
                else {"rows": []}
            )
            # Also verify compaction still works cleanly after crash (checking both immediate
            # visibility — which exposes Zenith's 1s SegmentListCache stale-read bug — and durable survival!)
            r_comp = zen._client.post("/v1/compact-full", json={"tenant_id": 0})
            q1_comp_immediate = zen.execute_sql(f"SELECT span_id FROM spans WHERE trace_id = '{b1[0]['trace_id']}'")
            time.sleep(1.3)
            q1_comp_after_ttl = zen.execute_sql(f"SELECT span_id FROM spans WHERE trace_id = '{b1[0]['trace_id']}'")

            # Inflight batch must be atomic: either 0 rows (not registered) or all 120 rows (completed before SIGKILL)
            b2_atomic = len(q2_after["rows"]) in (0, len(b2))
            durable_passed = (
                len(q1_after["rows"]) == len(b1)
                and b2_atomic
                and r3.status_code == 200
                and len(q3_after["rows"]) == len(b3)
                and r_comp.status_code == 200
                and len(q1_comp_after_ttl["rows"]) == len(b1)
            )
            no_visibility_gap = len(q1_comp_immediate["rows"]) == len(b1)
            report["zenith_writer_sigkill"] = {
                "passed": durable_passed and no_visibility_gap,
                "durable_passed": durable_passed,
                "post_compact_visibility_gap": not no_visibility_gap,
                "inflight_b2_response": inflight_result,
                "b1_committed_survived": len(q1_after["rows"]),
                "b2_inflight_rows_after_restart": len(q2_after["rows"]),
                "b2_atomic": b2_atomic,
                "b3_post_restart_status": r3.status_code,
                "b3_post_restart_rows": len(q3_after["rows"]),
                "post_crash_compact_status": r_comp.status_code,
                "b1_immediate_post_compact": len(q1_comp_immediate["rows"]),
                "b1_after_ttl_post_compact": len(q1_comp_after_ttl["rows"]),
            }
        finally:
            zen.close()
    control.close()
    return report
