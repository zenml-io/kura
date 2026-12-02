"""Append-only TSV experiment and decision log following show-me-your-work."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path

HEADER = "ts\tphase\tdecision\twhy\tevidence\tresult\n"


def _sanitize_cell(value: str) -> str:
    cleaned = value.replace("\t", " ").replace("\r", " ").replace("\n", " ").strip()
    if cleaned and cleaned[0] in ("=", "+", "-", "@"):
        cleaned = "'" + cleaned
    return cleaned


def append_log(
    log_path: Path,
    phase: str,
    decision: str,
    why: str,
    evidence: str,
    result: str,
) -> None:
    """Append a single sanitized decision/measurement row to the TSV log."""
    if not log_path.exists() or log_path.stat().st_size == 0:
        log_path.write_text(HEADER, encoding="utf-8")
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    row = "\t".join(
        _sanitize_cell(cell) for cell in (ts, phase, decision, why, evidence, result)
    )
    with log_path.open("a", encoding="utf-8") as fh:
        fh.write(row + "\n")
