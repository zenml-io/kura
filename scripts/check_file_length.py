#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.12"
# ///
"""Fail if a hand-written source file is longer than MAX_LINES lines.

Checks every non-ignored `.rs` and `.py` regular file in the repo (both tracked and
untracked, skipping gitignored paths and symlinks), so lockfiles, JSON, SVG charts and
generated/ignored outputs are never counted. Lines are physical lines (LF, CRLF, or CR),
including a final line that has no trailing newline.

Files that were already too long when the rule was introduced are listed in BASELINE
with the line count they had at that point. Those files may shrink but not grow. When
one drops to MAX_LINES or below (or is deleted/renamed), its BASELINE entry must be
removed, so the list only ever gets shorter.
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
MAX_LINES = 1000
CHECKED_SUFFIXES = (b".rs", b".py")

# path -> line count when the rule was introduced. Never add entries or raise numbers:
# split the file instead. Delete an entry once its file is at or under MAX_LINES.
BASELINE: dict[str, int] = {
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


def count_lines(data: bytes) -> int:
    """Physical lines (LF, CRLF, or CR), counting a final line without a trailing newline."""
    return len(data.splitlines())


def _is_repo_regular_file(root: Path, rel_path: str) -> bool:
    cur = root
    for part in Path(rel_path).parts:
        cur = cur / part
        if cur.is_symlink():
            return False
    return cur.is_file()


def source_files(root: Path) -> list[str]:
    out = subprocess.run(
        ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard"],
        cwd=root,
        check=True,
        capture_output=True,
    ).stdout
    paths = {os.fsdecode(p) for p in out.split(b"\0") if p.endswith(CHECKED_SUFFIXES)}
    return sorted(p for p in paths if _is_repo_regular_file(root, p))


def find_problems(counts: dict[str, int], baseline: dict[str, int], max_lines: int = MAX_LINES) -> list[str]:
    """Return one human-readable message per rule violation (empty list means pass)."""
    too_long = [
        f"{path}: {n} lines, limit is {max_lines}. Split it into smaller files."
        for path, n in counts.items()
        if n > max_lines and path not in baseline
    ]
    grew = [
        f"{path}: {n} lines, but it was {baseline[path]} when the limit was introduced. "
        "Already-oversized files may shrink but not grow."
        for path, n in counts.items()
        if path in baseline and n > baseline[path]
    ]
    stale = [
        (
            f"{path}: listed in BASELINE but no longer exists (deleted or renamed). "
            "Delete its BASELINE entry in scripts/check_file_length.py."
            if path not in counts
            else f"{path}: listed in BASELINE but is now {counts[path]} lines (limit {max_lines}). "
            "Delete its BASELINE entry in scripts/check_file_length.py."
        )
        for path in baseline
        if counts.get(path, 0) <= max_lines
    ]
    return too_long + grew + stale


def main(root: Path = REPO_ROOT, baseline: dict[str, int] = BASELINE) -> int:
    try:
        files = source_files(root)
    except (subprocess.CalledProcessError, FileNotFoundError) as err:
        detail = err.stderr.decode(errors="replace").strip() if isinstance(err, subprocess.CalledProcessError) else str(err)
        print(f"ERROR failed to list git files in {root}: {detail}", file=sys.stderr)
        return 2
    counts = {p: count_lines((root / p).read_bytes()) for p in files}
    problems = find_problems(counts, baseline)
    for msg in problems:
        print(f"ERROR {msg}")
    remaining = sorted(((counts[p], p) for p in baseline if counts.get(p, 0) > MAX_LINES), reverse=True)
    if remaining:
        print(f"{len(remaining)} file(s) still over {MAX_LINES} lines and waiting to be split:")
        for n, path in remaining:
            print(f"  {n:>5}  {path}")
    print(f"Checked {len(counts)} files: " + ("FAILED" if problems else "OK"))
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
