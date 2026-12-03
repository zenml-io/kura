"""Tests for the 1000-line file length check in `scripts/check_file_length.py`."""

from __future__ import annotations

import importlib.util
import subprocess
from pathlib import Path

import pytest

_SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "check_file_length.py"
_spec = importlib.util.spec_from_file_location("check_file_length", _SCRIPT)
assert _spec and _spec.loader
cfl = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(cfl)

# Frozen snapshot from when the 1000-line limit landed. Never add keys or raise values.
_INITIAL_BASELINE: dict[str, int] = {
    "kura-engine/src/engine.rs": 6462,
    "kura-engine/src/run.rs": 2329,
    "kura-engine/src/catalog.rs": 2282,
    "kura-engine/src/aggregate.rs": 1664,
    "kura-engine/src/search.rs": 1640,
    "kura-engine/src/trajectory.rs": 1364,
    "kura-engine/src/query.rs": 1312,
    "kura-engine/src/dst.rs": 1226,
    "kura-engine/src/index.rs": 1147,
    "src/kura_bench/generator.py": 1049,
    "src/kura_bench/cli.py": 1034,
    "kura-engine/src/server.rs": 1006,
    "kura-engine/src/fuzz_tests.rs": 1001,
}


def test_count_lines() -> None:
    assert cfl.count_lines(b"") == 0
    assert cfl.count_lines(b"a\nb\n") == 2
    assert cfl.count_lines(b"a\nb") == 2
    assert cfl.count_lines(b"a\r\nb\r\n") == 2
    assert cfl.count_lines(b"a\rb\rc") == 3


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
    shrunk = cfl.find_problems({"big.rs": 1000}, {"big.rs": 2000})
    assert len(shrunk) == 1 and "is now 1000 lines" in shrunk[0]

    gone = cfl.find_problems({}, {"gone.rs": 2000})
    assert len(gone) == 1 and "no longer exists (deleted or renamed)" in gone[0]


def test_baseline_is_frozen_ceiling() -> None:
    added = set(cfl.BASELINE) - set(_INITIAL_BASELINE)
    assert not added, f"Do not add entries to BASELINE: {sorted(added)}"
    raised = {p: (n, _INITIAL_BASELINE[p]) for p, n in cfl.BASELINE.items() if n > _INITIAL_BASELINE[p]}
    assert not raised, f"Do not raise BASELINE caps: {raised}"
    non_oversized = {p: n for p, n in cfl.BASELINE.items() if n <= cfl.MAX_LINES}
    assert not non_oversized, f"BASELINE entries must exceed MAX_LINES: {non_oversized}"


def test_source_files_ignores_non_utf8_out_of_scope_paths(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    (tmp_path / "ok.py").write_text("x = 1\n")

    def fake_run(*_args: object, **_kwargs: object) -> subprocess.CompletedProcess[bytes]:
        return subprocess.CompletedProcess([], 0, stdout=b"notes\xff.txt\0ok.py\0", stderr=b"")

    monkeypatch.setattr(cfl.subprocess, "run", fake_run)
    assert cfl.source_files(tmp_path) == ["ok.py"]


def test_main_end_to_end_in_git_repo(tmp_path: Path) -> None:
    repo = tmp_path / "repo"
    outside = tmp_path / "outside"
    repo.mkdir()
    outside.mkdir()
    (outside / "nested.py").write_text("x = 1\n" * 1500)

    subprocess.run(["git", "init", "-q"], cwd=repo, check=True)
    (repo / ".gitignore").write_text("ignored.py\n")
    (repo / "tracked.rs").write_text("fn a() {}\n" * 10)
    (repo / "untracked.py").write_text("x = 1\n" * 10)
    (repo / "ignored.py").write_text("x = 1\n" * 1500)
    (repo / "stub.pyi").write_text("x: int\n" * 1500)
    (repo / "big.txt").write_text("hi\n" * 1500)
    (repo / "link.py").symlink_to(repo / "big.txt")
    (repo / "sub").mkdir()
    (repo / "sub" / "nested.py").write_text("x = 1\n")
    subprocess.run(
        ["git", "add", ".gitignore", "tracked.rs", "stub.pyi", "big.txt", "link.py", "sub/nested.py"],
        cwd=repo,
        check=True,
    )
    (repo / "sub" / "nested.py").unlink()
    (repo / "sub").rmdir()
    (repo / "sub").symlink_to(outside)

    assert cfl.source_files(repo) == ["tracked.rs", "untracked.py"]
    assert cfl.main(repo, baseline={}) == 0

    (repo / "untracked.py").write_text("x = 1\n" * 1001)
    assert cfl.main(repo, baseline={}) == 1


def test_main_outside_git_repo_returns_error_code(tmp_path: Path) -> None:
    assert cfl.main(tmp_path, baseline={}) == 2
