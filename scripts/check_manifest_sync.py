#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.12"
# ///
"""Fail if the TLA+ manifest model may be out of date with the Rust code it describes.

`formal/KuraManifestProtocol.tla` (header line `\\* Synced to commit: <sha>`) and
`.agents/skills/verify-kura-manifest-protocol/SKILL.md` (`**Last confirmed sync commit:** `<sha>``)
both record the commit whose manifest code the model was last checked against. This script
reads both from HEAD and checks:

1. Both files name the same full 40-character commit SHA, and that commit exists in git
   (if it is missing locally, one `git fetch origin <sha>` is tried, which recovers a PR
   commit after a squash merge as long as GitHub still has it).
2. None of the covered files (`kura-engine/src/{catalog,engine,store,local_store}.rs`) differ
   between the sync commit and HEAD. Any difference means someone changed manifest code
   without re-running the model checker and bumping the sync commit.
3. Pull request mode (`--base <ref>`, or automatically `origin/$GITHUB_BASE_REF` in GitHub
   Actions pull_request runs): if the PR itself changes a covered file, it must also change
   BOTH SKILL.md and the .tla file, and the sync commit must differ from the base's and be newer
   than it (a descendant of the base's sync commit, or of the merge base). A PR that does not
   touch covered files only needs check 2.

Only committed state (HEAD) is checked; uncommitted edits are ignored.
Usage: `uv run scripts/check_manifest_sync.py [--base origin/main]`.
"""

from __future__ import annotations

import argparse
import os
import re
import subprocess
import sys
from collections.abc import Mapping
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
COVERED = (
    "kura-engine/src/catalog.rs",
    "kura-engine/src/engine.rs",
    "kura-engine/src/store.rs",
    "kura-engine/src/local_store.rs",
)
SKILL = ".agents/skills/verify-kura-manifest-protocol/SKILL.md"
SPEC = "formal/KuraManifestProtocol.tla"
SKILL_RE = re.compile(r"\*\*Last confirmed sync commit:\*\*\s*`([0-9a-fA-F]+)`")
SPEC_RE = re.compile(r"^\\\* Synced to commit:\s*([0-9a-fA-F]+)\s*$", re.M)
FULL_SHA = re.compile(r"^[0-9a-f]{40}$")


class GitError(Exception):
    pass


def git(root: Path, *args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    proc = subprocess.run(["git", *args], cwd=root, capture_output=True, text=True)
    if check and proc.returncode != 0:
        raise GitError(f"git {' '.join(args)} failed: {proc.stderr.strip()}")
    return proc


def show(root: Path, rev: str, path: str) -> str | None:
    """File contents at `rev`, or None when the file does not exist there."""
    proc = git(root, "show", f"{rev}:{path}", check=False)
    return proc.stdout if proc.returncode == 0 else None


def parse_sync(text: str | None, regex: re.Pattern[str]) -> str | None:
    m = regex.search(text or "")
    return m.group(1).lower() if m else None


def changed(root: Path, old: str, new: str, paths: tuple[str, ...]) -> list[str]:
    out = git(root, "diff", "--name-only", old, new, "--", *paths).stdout
    return sorted(line for line in out.splitlines() if line)


def commit_exists(root: Path, sha: str) -> bool:
    if git(root, "cat-file", "-e", f"{sha}^{{commit}}", check=False).returncode == 0:
        return True
    if git(root, "remote", "get-url", "origin", check=False).returncode != 0:
        return False
    git(root, "fetch", "--no-tags", "--quiet", "origin", sha, check=False)
    return git(root, "cat-file", "-e", f"{sha}^{{commit}}", check=False).returncode == 0


def is_ancestor(root: Path, old: str, new: str) -> bool:
    return git(root, "merge-base", "--is-ancestor", old, new, check=False).returncode == 0


def resolve_base(base: str | None, env: Mapping[str, str]) -> str | None:
    if base:
        return base
    ref = env.get("GITHUB_BASE_REF", "").strip()
    return f"origin/{ref}" if ref else None


def find_problems(root: Path, base: str | None) -> list[str]:
    """Return one human-readable message per failed check (empty list means pass)."""
    skill_sync = parse_sync(show(root, "HEAD", SKILL), SKILL_RE)
    spec_sync = parse_sync(show(root, "HEAD", SPEC), SPEC_RE)
    problems = [
        f"{path}: no sync commit found (expected {what})."
        for path, sync, what in [
            (SKILL, skill_sync, "**Last confirmed sync commit:** `<40-char sha>`"),
            (SPEC, spec_sync, "a header line `\\* Synced to commit: <40-char sha>`"),
        ]
        if sync is None
    ]
    if problems:
        return problems
    if skill_sync != spec_sync:
        return [f"{SKILL} says sync commit {skill_sync} but {SPEC} says {spec_sync}. They must match."]
    sync = skill_sync
    assert sync is not None
    if not FULL_SHA.match(sync):
        return [f"sync commit {sync} must be a full 40-character SHA."]
    if not commit_exists(root, sync):
        return [f"sync commit {sync} does not exist in this repository (fetch full history, or point it at a commit on main)."]

    drift = changed(root, sync, "HEAD", COVERED)
    if drift:
        problems.append(
            f"covered files changed since sync commit {sync[:7]} without re-verifying the model: "
            f"{', '.join(drift)}. Follow {SKILL}, re-run everystate, then update the sync commit in both files."
        )

    if base:
        merge_base = git(root, "merge-base", base, "HEAD").stdout.strip()
        if pr_covered := changed(root, merge_base, "HEAD", COVERED):
            touched = set(changed(root, merge_base, "HEAD", (SKILL, SPEC)))
            problems += [
                f"this PR changes {', '.join(pr_covered)} but does not update {path}."
                for path in (SKILL, SPEC)
                if path not in touched
            ]
            old_sync = parse_sync(show(root, merge_base, SKILL), SKILL_RE)
            if old_sync == sync:
                problems.append(f"this PR changes {', '.join(pr_covered)} but keeps the base's sync commit {sync[:7]}.")
            elif not (is_ancestor(root, merge_base, sync) or (old_sync and is_ancestor(root, old_sync, sync))):
                problems.append(
                    f"sync commit {sync[:7]} is not newer than the base: it must descend from the base's sync "
                    f"commit {(old_sync or '?')[:7]} or from the merge base {merge_base[:7]}."
                )
    return problems


def main(argv: list[str] | None = None, root: Path = REPO_ROOT, env: Mapping[str, str] = os.environ) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--base", help="base ref of a pull request (default: origin/$GITHUB_BASE_REF if set)")
    args = parser.parse_args(argv)
    base = resolve_base(args.base, env)
    try:
        problems = find_problems(root, base)
    except (GitError, FileNotFoundError) as err:
        print(f"ERROR {err}", file=sys.stderr)
        return 2
    for msg in problems:
        print(f"ERROR {msg}")
    mode = f"pull request against {base}" if base else "branch"
    print(f"Manifest model sync check ({mode}): " + ("FAILED" if problems else "OK"))
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
