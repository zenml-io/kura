"""Unit tests for the A/B regression gate thresholds (`scripts/bench_regression.py`)."""

from __future__ import annotations

import importlib.util
from pathlib import Path

_spec = importlib.util.spec_from_file_location(
    "bench_regression", Path(__file__).resolve().parent.parent / "scripts" / "bench_regression.py"
)
assert _spec and _spec.loader
br = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(br)


def regressed(base: dict[str, float], new: dict[str, float]) -> set[str]:
    return {r["metric"] for r in br.compare(base, new, 5.0, 15.0, 2.0) if r["regressed"]}


def test_storage_threshold_is_five_percent() -> None:
    assert regressed({"storage_bytes/x": 100.0}, {"storage_bytes/x": 105.0}) == set()
    assert regressed({"storage_bytes/x": 100.0}, {"storage_bytes/x": 105.1}) == {"storage_bytes/x"}
    assert regressed({"storage_bytes/x": 100.0}, {"storage_bytes/x": 50.0}) == set()


def test_latency_needs_both_percent_and_absolute_floor() -> None:
    # +50% but only +0.5 ms: jitter on a sub-millisecond query, not a regression.
    assert regressed({"ms/a": 1.0}, {"ms/a": 1.5}) == set()
    # +3 ms but only +10%.
    assert regressed({"ms/a": 30.0}, {"ms/a": 33.0}) == set()
    assert regressed({"ms/a": 20.0}, {"ms/a": 24.0}) == {"ms/a"}
    assert regressed({"ms/a": 20.0}, {"ms/a": 5.0}) == set()


def test_missing_metric_fails_and_best_takes_minimum() -> None:
    assert regressed({"ms/a": 1.0, "ms/b": 1.0}, {"ms/a": 1.0}) == {"ms/b"}
    assert br.best([{"ms/a": 9.0}, {"ms/a": 4.0}, {"ms/a": 6.0}]) == {"ms/a": 4.0}


def test_flatten_and_render() -> None:
    v2 = {"storage": {"total_object_bytes": 2_000_000}, "queries": [{"label": "q", "kura_count_ms": 1, "kura_top20_ms": 2}]}
    p1 = {"total_mb": 1.0, "queries": [{"keyword": "rare", "count_ms": 3, "count_top20_ms": 4}]}
    m = br.flatten(v2, p1)
    assert m["storage_bytes/phase1"] == 1024 * 1024 and m["ms/phase1/top20/rare"] == 4.0
    rows = br.compare(m, {**m, "ms/bench_v2/top20/q": 20.0}, 5.0, 15.0, 2.0)
    assert "REGRESSION" in br.render(rows)


def test_phase1_parity_catches_count_and_id_mismatches() -> None:
    base = br.phase1_answers({"queries": [{"keyword": "rare", "matches": 94, "newest_hit_ids": ["a", "b"]}]})
    same = br.phase1_answers({"queries": [{"keyword": "rare", "matches": 94, "newest_hit_ids": ["a", "b"]}]})
    diff_cnt = br.phase1_answers({"queries": [{"keyword": "rare", "matches": 93, "newest_hit_ids": ["a", "b"]}]})
    diff_ids = br.phase1_answers({"queries": [{"keyword": "rare", "matches": 94, "newest_hit_ids": ["b", "a"]}]})
    assert br.check_phase1_parity(base, same) == []
    assert br.check_phase1_parity(base, diff_cnt)
    assert br.check_phase1_parity(base, diff_ids)
