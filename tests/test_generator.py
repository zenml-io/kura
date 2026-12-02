"""Tests verifying deterministic agent trace generation and structural realism."""

from __future__ import annotations

import json
from pathlib import Path

import duckdb

from kura_bench.generator import HOUR_MS, generate_dataset, generate_stress_200mb_trace


def test_generator_is_deterministic_and_agent_shaped(tmp_path: Path) -> None:
    d1 = tmp_path / "run1"
    d2 = tmp_path / "run2"
    m1 = generate_dataset(d1, preset="dev", target_spans=1_500, seed=12345, batch_size=300)
    m2 = generate_dataset(d2, preset="dev", target_spans=1_500, seed=12345, batch_size=300)

    assert m1.total_spans == m2.total_spans
    assert m1.total_traces == m2.total_traces
    assert m1.sample_trace_ids == m2.sample_trace_ids
    assert m1.late_trace_ids == m2.late_trace_ids
    assert m1.sample_thread_ids == m2.sample_thread_ids
    assert m1.raw_payload_bytes == m2.raw_payload_bytes

    con = duckdb.connect()
    glob_path = str(d1 / "ingest_parquet" / "part-*.parquet")

    # 1. Verify deep multi-turn threads (threads spanning 3+ traces)
    max_traces_per_thread = con.execute(
        f"SELECT max(c) FROM (SELECT thread_id, count(DISTINCT trace_id) AS c FROM read_parquet('{glob_path}') GROUP BY thread_id)"
    ).fetchone()[0]
    assert max_traces_per_thread >= 3

    # 2. Verify late-arriving spans are genuinely 4+ simulated hours apart within the same trace
    max_trace_arrival_spread = con.execute(
        f"SELECT max(max(arrival_time_ms) - min(arrival_time_ms)) OVER () FROM read_parquet('{glob_path}') GROUP BY trace_id LIMIT 1"
    ).fetchone()[0]
    assert max_trace_arrival_spread >= 4 * HOUR_MS

    # 3. Verify large 50 KB+ payloads exist alongside small metadata columns
    max_payload = con.execute(
        f"SELECT max(greatest(coalesce(length(prompt), 0), coalesce(length(tool_io_text), 0))) FROM read_parquet('{glob_path}')"
    ).fetchone()[0]
    assert max_payload >= 50_000

    # 4. Verify valid nested JSON in attributes_json
    sample_attrs = con.execute(
        f"SELECT attributes_json FROM read_parquet('{glob_path}') LIMIT 25"
    ).fetchall()
    for (raw,) in sample_attrs:
        parsed = json.loads(raw)
        assert "agent" in parsed and "thread_id" in parsed and "service" in parsed


def test_stress_fixture_builder_hits_target_bytes(tmp_path: Path) -> None:
    # Fast unit check at 10 MB; real Phase 1 uses 200 MB
    meta = generate_stress_200mb_trace(tmp_path, target_bytes=10 * 1024 * 1024, seed=99)
    assert meta["raw_payload_bytes"] >= 10 * 1024 * 1024
    assert meta["span_count"] >= 4
    con = duckdb.connect()
    n_traces, n_spans = con.execute(
        f"SELECT count(DISTINCT trace_id), count(*) FROM read_parquet('{meta['parquet_path']}')"
    ).fetchone()
    assert n_traces == 1
    assert n_spans == meta["span_count"]
