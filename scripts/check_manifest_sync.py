#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.12"
# ///
"""Fail if the TLA+ manifest model may be out of date with the Rust code it describes.

The model is tied to the code by a content digest, not by git history. A SHA-256 digest over the
four covered files (`kura-engine/src/{catalog,engine,local_store,store}.rs`, sorted by path) is
recorded in two places:

- `formal/KuraManifestProtocol.tla`, header line `\\* Covered-files digest (SHA-256): <64 hex>`
- `.agents/skills/verify-kura-manifest-protocol/SKILL.md`,
  `**Covered-files digest (SHA-256):** `<64 hex>``

Both files also record the commit the model was last checked against, as human provenance
(`\\* Synced to commit: <40 hex>` and `**Last confirmed sync commit:** `<40 hex>``).

The check passes when:
1. both files record the same 64-character digest, and it equals the digest of the covered files
   as they are now (in the working tree, or at `--rev`);
2. both files record the same full 40-character provenance commit SHA.

The provenance commit is not looked up in git, so the check works in fresh clones, forks and
shallow CI checkouts, and after a squash merge deletes the original PR commit. Any change to a
covered file, in any commit or merge, changes the digest and fails the check until someone
re-runs the model checker and records the new digest in BOTH files.

Usage:
  uv run scripts/check_manifest_sync.py                 # check the working tree
  uv run scripts/check_manifest_sync.py --rev HEAD      # check committed state only
  uv run scripts/check_manifest_sync.py --print-digest  # print the current digest and exit
"""

from __future__ import annotations

import argparse
import hashlib
import re
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
COVERED = tuple(
    sorted(
        (
            "kura-engine/src/catalog.rs",
            "kura-engine/src/engine.rs",
            "kura-engine/src/store.rs",
            "kura-engine/src/local_store.rs",
        )
    )
)
SKILL = ".agents/skills/verify-kura-manifest-protocol/SKILL.md"
SPEC = "formal/KuraManifestProtocol.tla"
SKILL_DIGEST_RE = re.compile(r"\*\*Covered-files digest \(SHA-256\):\*\*\s*`([0-9a-fA-F]+)`")
SPEC_DIGEST_RE = re.compile(r"^\\\* Covered-files digest \(SHA-256\):\s*([0-9a-fA-F]+)\s*$", re.M)
SKILL_SYNC_RE = re.compile(r"\*\*Last confirmed sync commit:\*\*\s*`([0-9a-fA-F]+)`")
SPEC_SYNC_RE = re.compile(r"^\\\* Synced to commit:\s*([0-9a-fA-F]+)\s*$", re.M)
FULL_DIGEST = re.compile(r"^[0-9a-f]{64}$")
FULL_SHA = re.compile(r"^[0-9a-f]{40}$")


class ReadError(Exception):
    pass


def read_file(root: Path, path: str, rev: str | None) -> bytes:
    """Raw bytes of `path` in the working tree, or at git revision `rev`."""
    if rev is None:
        try:
            return (root / path).read_bytes()
        except FileNotFoundError as err:
            raise ReadError(f"{path} not found") from err
    proc = subprocess.run(["git", "show", f"{rev}:{path}"], cwd=root, capture_output=True)
    if proc.returncode != 0:
        raise ReadError(f"git show {rev}:{path} failed: {proc.stderr.decode(errors='replace').strip()}")
    return proc.stdout


def covered_digest(root: Path, rev: str | None = None) -> str:
    """SHA-256 over `path NUL length NUL bytes` for each covered file, in sorted path order."""
    h = hashlib.sha256()
    for path in COVERED:
        data = read_file(root, path, rev)
        h.update(f"{path}\0{len(data)}\0".encode())
        h.update(data)
    return h.hexdigest()


def parse(text: str, regex: re.Pattern[str]) -> str | None:
    m = regex.search(text)
    return m.group(1).lower() if m else None


def find_problems(root: Path, rev: str | None = None) -> tuple[list[str], str]:
    """Return (one message per failed check, current digest). An empty list means pass."""
    digest = covered_digest(root, rev)
    skill = read_file(root, SKILL, rev).decode()
    spec = read_file(root, SPEC, rev).decode()
    fields = {
        (SKILL, "digest"): (parse(skill, SKILL_DIGEST_RE), "**Covered-files digest (SHA-256):** `<64 hex>`"),
        (SPEC, "digest"): (parse(spec, SPEC_DIGEST_RE), "a header line `\\* Covered-files digest (SHA-256): <64 hex>`"),
        (SKILL, "commit"): (parse(skill, SKILL_SYNC_RE), "**Last confirmed sync commit:** `<40 hex>`"),
        (SPEC, "commit"): (parse(spec, SPEC_SYNC_RE), "a header line `\\* Synced to commit: <40 hex>`"),
    }
    problems = [f"{path}: no {kind} found (expected {what})." for (path, kind), (val, what) in fields.items() if val is None]
    for (path, kind), (val, _) in fields.items():
        pattern, size = (FULL_DIGEST, 64) if kind == "digest" else (FULL_SHA, 40)
        if val is not None and not pattern.match(val):
            problems.append(f"{path}: {kind} {val} must be exactly {size} hex characters.")
    if problems:
        return problems, digest

    skill_digest, spec_digest = fields[(SKILL, "digest")][0], fields[(SPEC, "digest")][0]
    skill_sync, spec_sync = fields[(SKILL, "commit")][0], fields[(SPEC, "commit")][0]
    if skill_digest != spec_digest:
        problems.append(f"{SKILL} records digest {skill_digest} but {SPEC} records {spec_digest}. They must match.")
    if skill_sync != spec_sync:
        problems.append(f"{SKILL} records sync commit {skill_sync} but {SPEC} records {spec_sync}. They must match.")
    stale = sorted({d for d in (skill_digest, spec_digest) if d != digest})
    if stale:
        problems.append(
            f"covered files changed since the model was last verified: recorded digest {', '.join(stale)} "
            f"but {', '.join(COVERED)} now hash to {digest}."
        )
    return problems, digest


def main(argv: list[str] | None = None, root: Path = REPO_ROOT) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--rev", help="check the files at this git revision instead of the working tree")
    parser.add_argument("--print-digest", action="store_true", help="print the covered-files digest and exit")
    args = parser.parse_args(argv)
    try:
        if args.print_digest:
            print(covered_digest(root, args.rev))
            return 0
        problems, digest = find_problems(root, args.rev)
    except ReadError as err:
        print(f"ERROR {err}", file=sys.stderr)
        return 2
    for msg in problems:
        print(f"ERROR {msg}")
    where = f"at {args.rev}" if args.rev else "in the working tree"
    if problems:
        print(
            f"\nCurrent covered-files digest {where}: {digest}\n"
            f"To fix: follow {SKILL}. Update {SPEC} to match the changed code, run `everystate` on every\n"
            "config and `everystate conform` on both DST traces, then record this digest (and the commit\n"
            f"you verified) in BOTH {SKILL} and the {SPEC} header."
        )
    print(f"Manifest model sync check ({where}): " + ("FAILED" if problems else "OK"))
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
