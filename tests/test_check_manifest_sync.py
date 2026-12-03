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


def _record(root: Path, sha: str, digest: str | None = None, spec_digest: str | None = None) -> None:
    """Write SKILL.md and the .tla header with a provenance commit and a digest (default: current)."""
    digest = digest or cms.covered_digest(root)
    _write(root, cms.SKILL, f"# Skill\n\n- **Last confirmed sync commit:** `{sha}` (`{sha[:7]}`)\n"
                            f"- **Covered-files digest (SHA-256):** `{digest}`\n")
    _write(root, cms.SPEC, f"---- MODULE M ----\n\\* Synced to commit: {sha}\n"
                           f"\\* Covered-files digest (SHA-256): {spec_digest or digest}\n====\n")


def _commit(root: Path, msg: str) -> str:
    _git(root, "add", "-A")
    _git(root, "commit", "-q", "-m", msg)
    return _git(root, "rev-parse", "HEAD")


@pytest.fixture
def repo(tmp_path: Path) -> tuple[Path, str]:
    """Repo on `main` whose model records the digest of the commit that added the covered files."""
    _git(tmp_path, "init", "-q", "-b", "main")
    for path in cms.COVERED:
        _write(tmp_path, path, f"// {path}\n")
    code = _commit(tmp_path, "code")
    _record(tmp_path, code)
    _commit(tmp_path, "record model digest")
    return tmp_path, code


def test_digest_is_deterministic_and_covers_every_file(repo: tuple[Path, str]) -> None:
    root, _ = repo
    first = cms.covered_digest(root)
    assert first == cms.covered_digest(root) and len(first) == 64
    for path in cms.COVERED:
        original = (root / path).read_text()
        _write(root, path, original + " ")
        assert cms.covered_digest(root) != first, path
        _write(root, path, original)
    assert cms.covered_digest(root) == first


def test_clean_repo_passes(repo: tuple[Path, str], capsys: pytest.CaptureFixture[str]) -> None:
    root, _ = repo
    assert cms.find_problems(root)[0] == []
    assert cms.main([], root=root) == 0
    assert cms.main(["--rev", "HEAD"], root=root) == 0
    assert "OK" in capsys.readouterr().out


def test_print_digest(repo: tuple[Path, str], capsys: pytest.CaptureFixture[str]) -> None:
    root, _ = repo
    assert cms.main(["--print-digest"], root=root) == 0
    assert capsys.readouterr().out.strip() == cms.covered_digest(root)


def test_skill_and_spec_digest_must_agree(repo: tuple[Path, str]) -> None:
    root, code = repo
    _record(root, code, spec_digest="a" * 64)
    _commit(root, "spec digest differs")
    problems, _ = cms.find_problems(root)
    assert any("They must match" in p and "digest" in p for p in problems)
    assert any("covered files changed" in p for p in problems)


def test_skill_and_spec_commit_must_agree(repo: tuple[Path, str]) -> None:
    root, code = repo
    _record(root, code)
    _write(root, cms.SPEC, (root / cms.SPEC).read_text().replace(code, "b" * 40))
    _commit(root, "spec commit differs")
    [msg] = cms.find_problems(root)[0]
    assert "sync commit" in msg and "They must match" in msg


def test_missing_and_malformed_fields_are_reported(repo: tuple[Path, str]) -> None:
    root, code = repo
    _write(root, cms.SPEC, "---- MODULE M ----\n====\n")
    problems, _ = cms.find_problems(root)
    assert {p.split(":")[0] for p in problems} == {cms.SPEC}
    assert len(problems) == 2
    _record(root, code[:7], digest="abc")
    problems, _ = cms.find_problems(root)
    assert any("exactly 40 hex" in p for p in problems)
    assert any("exactly 64 hex" in p for p in problems)


def test_covered_change_without_updating_digest_fails(repo: tuple[Path, str], capsys: pytest.CaptureFixture[str]) -> None:
    root, _ = repo
    _write(root, "kura-engine/src/catalog.rs", "// changed fencing\n")
    _commit(root, "change catalog")
    [msg] = cms.find_problems(root)[0]
    assert "kura-engine/src/catalog.rs" in msg
    assert cms.main([], root=root) == 1
    out = capsys.readouterr().out
    assert cms.covered_digest(root) in out and "everystate" in out


def test_uncommitted_covered_change_fails_working_tree_but_not_head(repo: tuple[Path, str]) -> None:
    root, _ = repo
    _write(root, "kura-engine/src/store.rs", "// uncommitted CAS change\n")
    assert cms.main([], root=root) == 1
    assert cms.main(["--rev", "HEAD"], root=root) == 0


def test_covered_change_and_digest_update_in_one_commit_passes(repo: tuple[Path, str]) -> None:
    root, code = repo
    _write(root, "kura-engine/src/engine.rs", "// new GC path\n")
    _record(root, code)  # provenance may name the parent commit: only the digest is machine-checked
    _commit(root, "change engine and re-verify model in one commit")
    assert cms.find_problems(root)[0] == []


def test_squash_merge_deleting_pr_commit_passes(repo: tuple[Path, str]) -> None:
    root, _ = repo
    _git(root, "checkout", "-q", "-b", "pr")
    _write(root, "kura-engine/src/local_store.rs", "// new lock\n")
    pr_change = _commit(root, "change local store")
    _record(root, pr_change)
    _commit(root, "re-verify model")
    _git(root, "checkout", "-q", "main")
    _write(root, "README.md", "unrelated main commit\n")
    _commit(root, "unrelated change on main")
    _git(root, "merge", "-q", "--squash", "pr")
    _commit(root, "squash-merge pr")
    _git(root, "branch", "-q", "-D", "pr")
    _git(root, "reflog", "expire", "--expire=now", "--all")
    _git(root, "gc", "-q", "--prune=now")
    assert subprocess.run(["git", "cat-file", "-e", f"{pr_change}^{{commit}}"], cwd=root).returncode != 0
    assert cms.find_problems(root)[0] == []
    assert cms.main(["--rev", "HEAD"], root=root) == 0


def test_unrelated_change_passes(repo: tuple[Path, str]) -> None:
    root, _ = repo
    _write(root, "kura-engine/src/run.rs", "// unrelated\n")
    _write(root, "docs/notes.md", "docs\n")
    _commit(root, "unrelated")
    assert cms.find_problems(root)[0] == []


def test_read_failure_returns_2(repo: tuple[Path, str]) -> None:
    root, _ = repo
    assert cms.main(["--rev", "no-such-ref"], root=root) == 2
    (root / "kura-engine/src/engine.rs").unlink()
    assert cms.main([], root=root) == 2
