"""Tests for the TLA+ model drift guard in `scripts/check_manifest_sync.py`."""

from __future__ import annotations

import importlib.util
import os
import subprocess
from pathlib import Path

import pytest

_SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "check_manifest_sync.py"
_spec = importlib.util.spec_from_file_location("check_manifest_sync", _SCRIPT)
assert _spec and _spec.loader
cms = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(cms)

_GIT_ENV = {
    "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@example.com",
    "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@example.com",
    "GIT_CONFIG_GLOBAL": os.devnull, "GIT_CONFIG_NOSYSTEM": "1",
}


def _git(root: Path, *args: str) -> str:
    env = {**os.environ, **_GIT_ENV}
    return subprocess.run(["git", *args], cwd=root, env=env, check=True, capture_output=True, text=True).stdout.strip()


def _write(root: Path, rel: str, text: str) -> None:
    (root / rel).parent.mkdir(parents=True, exist_ok=True)
    (root / rel).write_text(text)


def _set_sync(root: Path, skill_sha: str, spec_sha: str | None = None) -> None:
    _write(root, cms.SKILL, f"# Skill\n\n- **Last confirmed sync commit:** `{skill_sha}` (`{skill_sha[:7]}`)\n")
    _write(root, cms.SPEC, f"---- MODULE M ----\n\\* Synced to commit: {spec_sha or skill_sha}\n====\n")


def _commit(root: Path, msg: str) -> str:
    _git(root, "add", "-A")
    _git(root, "commit", "-q", "-m", msg)
    return _git(root, "rev-parse", "HEAD")


@pytest.fixture
def repo(tmp_path: Path) -> tuple[Path, str]:
    """Repo on `main` whose model is synced to the commit that added the covered files."""
    _git(tmp_path, "init", "-q", "-b", "main")
    for path in cms.COVERED:
        _write(tmp_path, path, f"// {path}\n")
    code = _commit(tmp_path, "code")
    _set_sync(tmp_path, code)
    _commit(tmp_path, "sync model")
    return tmp_path, code


def test_resolve_base() -> None:
    assert cms.resolve_base("origin/dev", {"GITHUB_BASE_REF": "main"}) == "origin/dev"
    assert cms.resolve_base(None, {"GITHUB_BASE_REF": "main"}) == "origin/main"
    assert cms.resolve_base(None, {"GITHUB_BASE_REF": ""}) is None
    assert cms.resolve_base(None, {}) is None


def test_synced_repo_passes(repo: tuple[Path, str]) -> None:
    root, _ = repo
    assert cms.find_problems(root, None) == []
    assert cms.main([], root=root, env={}) == 0


def test_skill_and_spec_must_agree(repo: tuple[Path, str]) -> None:
    root, code = repo
    _set_sync(root, code, spec_sha=_git(root, "rev-parse", "HEAD"))
    _commit(root, "disagree")
    [msg] = cms.find_problems(root, None)
    assert "must match" in msg


def test_missing_sync_line_is_reported(repo: tuple[Path, str]) -> None:
    root, _ = repo
    _write(root, cms.SPEC, "---- MODULE M ----\n====\n")
    _commit(root, "drop header")
    [msg] = cms.find_problems(root, None)
    assert cms.SPEC in msg and "no sync commit" in msg


def test_short_or_unknown_sha_fails(repo: tuple[Path, str]) -> None:
    root, code = repo
    _set_sync(root, code[:7])
    _commit(root, "short sha")
    assert "full 40-character" in cms.find_problems(root, None)[0]
    _set_sync(root, "0" * 40)
    _commit(root, "unknown sha")
    assert "does not exist" in cms.find_problems(root, None)[0]


def test_covered_change_without_bump_fails(repo: tuple[Path, str]) -> None:
    root, _ = repo
    _write(root, "kura-engine/src/catalog.rs", "// changed fencing\n")
    _commit(root, "change catalog")
    [msg] = cms.find_problems(root, None)
    assert "kura-engine/src/catalog.rs" in msg
    assert cms.main([], root=root, env={}) == 1


def test_uncovered_change_passes(repo: tuple[Path, str]) -> None:
    root, _ = repo
    _write(root, "kura-engine/src/run.rs", "// unrelated\n")
    _commit(root, "unrelated")
    assert cms.find_problems(root, None) == []


def _branch(root: Path) -> None:
    _git(root, "checkout", "-q", "-b", "pr")


def test_pr_without_covered_changes_passes(repo: tuple[Path, str]) -> None:
    root, _ = repo
    _branch(root)
    _write(root, "docs.md", "docs\n")
    _commit(root, "docs only")
    assert cms.find_problems(root, "main") == []


def test_pr_changing_covered_and_resyncing_passes(repo: tuple[Path, str]) -> None:
    root, _ = repo
    _branch(root)
    _write(root, "kura-engine/src/engine.rs", "// new GC path\n")
    change = _commit(root, "change engine")
    _set_sync(root, change)
    _commit(root, "re-verify model")
    assert cms.find_problems(root, "main") == []


def test_pr_changing_covered_must_update_both_files(repo: tuple[Path, str]) -> None:
    root, _ = repo
    _branch(root)
    _write(root, "kura-engine/src/store.rs", "// new CAS\n")
    _commit(root, "change store")
    _write(root, cms.SKILL, (root / cms.SKILL).read_text() + "Reviewed the new CAS.\n")
    _commit(root, "edit skill only")
    problems = cms.find_problems(root, "main")
    assert any(f"does not update {cms.SPEC}" in p for p in problems)
    assert not any(f"does not update {cms.SKILL}" in p for p in problems)


def test_pr_changing_covered_keeping_old_sync_fails(repo: tuple[Path, str]) -> None:
    root, code = repo
    _branch(root)
    _write(root, "kura-engine/src/local_store.rs", "// new lock\n")
    _commit(root, "change local store")
    _set_sync(root, code)
    _write(root, cms.SPEC, (root / cms.SPEC).read_text() + "\\* note\n")
    _write(root, cms.SKILL, (root / cms.SKILL).read_text() + "note\n")
    _commit(root, "touch docs, same sync")
    problems = cms.find_problems(root, "main")
    assert any("keeps the base's sync commit" in p for p in problems)
    assert any("changed since sync commit" in p for p in problems)


def test_pr_sync_must_be_newer_than_base(repo: tuple[Path, str]) -> None:
    root, _ = repo
    # An unrelated commit on a side branch that happens to have identical covered files.
    _git(root, "checkout", "-q", "--orphan", "side")
    _git(root, "rm", "-rq", "--cached", ".")
    side = _commit(root, "side root")
    _git(root, "checkout", "-q", "-f", "main")
    _branch(root)
    _write(root, "kura-engine/src/catalog.rs", "// change\n")
    _commit(root, "change catalog")
    _set_sync(root, side)
    _commit(root, "point at side")
    assert any("not newer than the base" in p for p in cms.find_problems(root, "main"))


def test_git_failure_returns_2(repo: tuple[Path, str]) -> None:
    root, _ = repo
    assert cms.main(["--base", "no-such-ref"], root=root, env={}) == 2
