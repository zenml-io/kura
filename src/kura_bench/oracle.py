"""DuckDB ground-truth oracle and exact result-parity checker.

Loads the exact generated Parquet dataset into an authoritative DuckDB table and computes
canonical reference answers for Queries (a)-(d). Every benchmark adapter must match these
answers exactly (zero silent skips, zero truncation, zero dropped late-arriving spans).
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

import duckdb


def payload_checksum(prompt: str | None, completion: str | None, tool_io: str | None) -> str:
    """Short deterministic SHA-256 digest proving full wide payloads were read intact."""
    h = hashlib.sha256()
    h.update((prompt or "").encode("utf-8"))
    h.update(b"\x00")
    h.update((completion or "").encode("utf-8"))
    h.update(b"\x00")
    h.update((tool_io or "").encode("utf-8"))
    return h.hexdigest()[:12]


@dataclass
class QueryMeasurement:
    engine: str
    query_name: str
    variant: str
    iteration: int
    latency_ms: float
    rows_matched: int
    bytes_read: int
    s3_requests: dict[str, int]
    error_count: int
    parity_ok: bool
    parity_diff: str | None = None
    rss_mb: float | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def normalize_trace_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Canonical ordering and shape for Query (a): full trace load."""
    out = [
        {
            "span_id": str(r["span_id"]),
            "parent_span_id": None if r.get("parent_span_id") in (None, "") else str(r["parent_span_id"]),
            "name": str(r["name"]),
            "span_type": str(r["span_type"]),
            "status": str(r["status"]),
            "start_time_ms": int(r["start_time_ms"]),
            "end_time_ms": int(r["end_time_ms"]),
            "payload_sha": r["payload_sha"]
            if "payload_sha" in r
            else payload_checksum(r.get("prompt"), r.get("completion"), r.get("tool_io_text")),
        }
        for r in rows
    ]
    out.sort(key=lambda r: (r["start_time_ms"], r["span_id"]))
    return out


def normalize_filter_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Canonical ordering and shape for Query (b): filtered top-K newest runs."""
    out = [
        {
            "trace_id": str(r["trace_id"]),
            "span_id": str(r["span_id"]),
            "start_time_ms": int(r["start_time_ms"]),
            "name": str(r["name"]),
            "status": str(r["status"]),
            "agent": str(r["agent"]),
        }
        for r in rows
    ]
    out.sort(key=lambda r: (-r["start_time_ms"], r["span_id"]))
    return out


def normalize_fts_group_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Canonical ordering and shape for Query (c): FTS + GROUP BY agent."""
    out = [
        {"agent": str(r["agent"]), "match_count": int(r["match_count"])}
        for r in rows
        if int(r["match_count"]) > 0
    ]
    out.sort(key=lambda r: (-r["match_count"], r["agent"]))
    return out


def normalize_thread_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Canonical ordering and shape for Query (d): multi-turn thread reconstruction."""
    out = [
        {
            "trace_id": str(r["trace_id"]),
            "span_id": str(r["span_id"]),
            "parent_span_id": None if r.get("parent_span_id") in (None, "") else str(r["parent_span_id"]),
            "turn_index": int(r["turn_index"]),
            "name": str(r["name"]),
            "status": str(r["status"]),
            "start_time_ms": int(r["start_time_ms"]),
            "end_time_ms": int(r["end_time_ms"]),
            "payload_sha": r["payload_sha"]
            if "payload_sha" in r
            else payload_checksum(r.get("prompt"), r.get("completion"), r.get("tool_io_text")),
        }
        for r in rows
    ]
    out.sort(key=lambda r: (r["turn_index"], r["start_time_ms"], r["span_id"]))
    return out


def compare_exact(expected: list[dict[str, Any]], actual: list[dict[str, Any]]) -> tuple[bool, str | None]:
    """Compare normalized query outputs strictly; return (ok, human_diff_or_none)."""
    if expected == actual:
        return True, None
    if len(expected) != len(actual):
        return False, f"row count mismatch: expected {len(expected)}, got {len(actual)}"
    for i, (e, a) in enumerate(zip(expected, actual, strict=True)):
        if e != a:
            return False, f"first diff at row {i}: expected={e} actual={a}"
    return False, "unknown mismatch"


class DuckDBTruthOracle:
    """Slow, authoritative local DuckDB oracle over the exact generated Parquet dataset."""

    def __init__(self, dataset_dir: Path) -> None:
        self.dataset_dir = dataset_dir
        self.manifest = json.loads((dataset_dir / "manifest.json").read_text(encoding="utf-8"))
        self.con = duckdb.connect()
        glob_path = str(dataset_dir / "ingest_parquet" / "part-*.parquet")
        self.con.execute(f"CREATE VIEW spans AS SELECT * FROM read_parquet('{glob_path}')")

    def close(self) -> None:
        self.con.close()

    def query_trace(self, trace_id: str) -> list[dict[str, Any]]:
        rows = self.con.execute(
            """
            SELECT span_id, parent_span_id, name, span_type, status,
                   start_time_ms, end_time_ms, prompt, completion, tool_io_text
            FROM spans
            WHERE trace_id = ?
            ORDER BY start_time_ms ASC, span_id ASC
            """,
            [trace_id],
        ).fetchall()
        dicts = [
            {
                "span_id": r[0],
                "parent_span_id": r[1],
                "name": r[2],
                "span_type": r[3],
                "status": r[4],
                "start_time_ms": r[5],
                "end_time_ms": r[6],
                "prompt": r[7],
                "completion": r[8],
                "tool_io_text": r[9],
            }
            for r in rows
        ]
        return normalize_trace_rows(dicts)

    def query_metadata_filter_topk(
        self,
        agent: str,
        status: str,
        window_start_ms: int,
        window_end_ms: int,
        top_k: int,
    ) -> list[dict[str, Any]]:
        rows = self.con.execute(
            """
            SELECT trace_id, span_id, start_time_ms, name, status, agent
            FROM spans
            WHERE agent = ?
              AND status = ?
              AND start_time_ms >= ?
              AND start_time_ms <= ?
            ORDER BY start_time_ms DESC, span_id ASC
            LIMIT ?
            """,
            [agent, status, window_start_ms, window_end_ms, top_k],
        ).fetchall()
        dicts = [
            {
                "trace_id": r[0],
                "span_id": r[1],
                "start_time_ms": r[2],
                "name": r[3],
                "status": r[4],
                "agent": r[5],
            }
            for r in rows
        ]
        return normalize_filter_rows(dicts)

    def query_fts_group_by_agent(self, keyword: str) -> list[dict[str, Any]]:
        needle = keyword.lower()
        rows = self.con.execute(
            """
            SELECT agent, count(*)::BIGINT AS match_count
            FROM spans
            WHERE contains(lower(coalesce(prompt, '')), ?)
               OR contains(lower(coalesce(completion, '')), ?)
               OR contains(lower(coalesce(tool_io_text, '')), ?)
            GROUP BY agent
            ORDER BY match_count DESC, agent ASC
            """,
            [needle, needle, needle],
        ).fetchall()
        return normalize_fts_group_rows([{"agent": r[0], "match_count": r[1]} for r in rows])

    def query_thread(self, thread_id: str) -> list[dict[str, Any]]:
        rows = self.con.execute(
            """
            SELECT trace_id, span_id, parent_span_id, turn_index, name, status,
                   start_time_ms, end_time_ms, prompt, completion, tool_io_text
            FROM spans
            WHERE thread_id = ?
            ORDER BY turn_index ASC, start_time_ms ASC, span_id ASC
            """,
            [thread_id],
        ).fetchall()
        dicts = [
            {
                "trace_id": r[0],
                "span_id": r[1],
                "parent_span_id": r[2],
                "turn_index": r[3],
                "name": r[4],
                "status": r[5],
                "start_time_ms": r[6],
                "end_time_ms": r[7],
                "prompt": r[8],
                "completion": r[9],
                "tool_io_text": r[10],
            }
            for r in rows
        ]
        return normalize_thread_rows(dicts)

    def compute_all_truth(self) -> dict[str, Any]:
        """Compute and return all canonical reference answers for the dataset manifest."""
        f = self.manifest["filter_spec"]
        truth: dict[str, Any] = {
            "traces": {tid: self.query_trace(tid) for tid in self.manifest["sample_trace_ids"]},
            "metadata_filter_topk": self.query_metadata_filter_topk(
                agent=f["agent"],
                status=f["status"],
                window_start_ms=f["window_start_ms"],
                window_end_ms=f["window_end_ms"],
                top_k=f["top_k"],
            ),
            "fts_group_by": {
                level: self.query_fts_group_by_agent(kw)
                for level, kw in self.manifest["fts_keywords"].items()
            },
            "threads": {
                thid: self.query_thread(thid) for thid in self.manifest["sample_thread_ids"]
            },
        }
        return truth
