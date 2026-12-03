"""Tests for the 1000-line file length check in `scripts/check_file_length.py`."""

from __future__ import annotations

import importlib.util
from pathlib import Path

_SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "check_file_length.py"
_spec = importlib.util.spec_from_file_location("check_file_length", _SCRIPT)
assert _spec and _spec.loader
cfl = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(cfl)


def test_count_lines_matches_wc() -> None:
    assert cfl.count_lines(b"") == 0
    assert cfl.count_lines(b"a\nb\n") == 2
    assert cfl.count_lines(b"a\nb") == 2


def test_files_at_or_under_limit_pass() -> None:
    assert cfl.find_problems({"a.rs": 1000, "b.py": 3}, {}) == []


def test_new_file_over_limit_fails() -> None:
    problems = cfl.find_problems({"a.rs": 1001}, {})
    assert len(problems) == 1 and "a.rs: 1001 lines" in problems[0]


def test_baselined_file_may_shrink_but_not_grow() -> None:
    assert cfl.find_problems({"big.rs": 2000}, {"big.rs": 2000}) == []
    assert cfl.find_problems({"big.rs": 1500}, {"big.rs": 2000}) == []
    problems = cfl.find_problems({"big.rs": 2001}, {"big.rs": 2000})
    assert len(problems) == 1 and "may shrink but not grow" in problems[0]


def test_baseline_entry_must_be_removed_once_file_is_fixed_or_deleted() -> None:
    assert len(cfl.find_problems({"big.rs": 1000}, {"big.rs": 2000})) == 1
    assert len(cfl.find_problems({}, {"gone.rs": 2000})) == 1


def test_repo_passes_with_current_baseline() -> None:
    assert cfl.main() == 0
