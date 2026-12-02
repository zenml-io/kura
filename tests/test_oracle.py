"""Tests for DuckDBTruthOracle and exact parity comparison."""

from __future__ import annotations

from pathlib import Path

from kura_bench.generator import generate_dataset
from kura_bench.oracle import DuckDBTruthOracle, compare_exact


def test_oracle_computes_nonempty_canonical_truth_and_catches_silent_skips(tmp_path: Path) -> None:
    ds = tmp_path / "ds"
    manifest = generate_dataset(ds, preset="dev", target_spans=2_000, seed=777, batch_size=500)
    oracle = DuckDBTruthOracle(ds)
    try:
        truth = oracle.compute_all_truth()
    finally:
        oracle.close()

    assert len(truth["traces"]) == len(manifest.sample_trace_ids)
    for tid in manifest.sample_trace_ids:
        assert len(truth["traces"][tid]) >= 4

    assert len(truth["metadata_filter_topk"]) >= 1
    assert len(truth["fts_group_by"]["medium"]) >= 1
    assert len(truth["fts_group_by"]["common"]) >= 1
    assert len(truth["threads"]) >= 1

    # Verify compare_exact fails immediately on silent row skip or payload tamper
    sample_tid = manifest.sample_trace_ids[0]
    expected = truth["traces"][sample_tid]
    assert compare_exact(expected, expected) == (True, None)

    ok_skip, msg_skip = compare_exact(expected, expected[:-1])
    assert not ok_skip and "row count mismatch" in (msg_skip or "")

    tampered = [dict(r) for r in expected]
    tampered[0]["payload_sha"] = "000000000000"
    ok_tamp, msg_tamp = compare_exact(expected, tampered)
    assert not ok_tamp and "first diff at row 0" in (msg_tamp or "")
