# /// script
# requires-python = ">=3.11"
# dependencies = ["kitaru>=0.27.0"]
# ///
"""Kitaru importer for Kura traces: Kura JSONL exports and a running Kura server.

Register it as a self-contained script (it needs only what a Kitaru worker
already has: `kitaru`, `pydantic` and `httpx`):

    kitaru importer register kura --provider kura \
        --script examples/kura_kitaru_importer.py --entrypoint importer

`importer` is a `FetchingImporter`: `parse` reads Kura's span JSONL
(`POST /v1/export`, `GET /v1/traces/{id}?detail=true`, `GET /v1/changes` rows)
and `fetch` reads a running Kura over HTTP. `parse` alone is an upload-only
entrypoint. Every mapping decision is written down in
`docs/kitaru-importer.md`.

Local dry run (prints one line per session, no Kitaru server involved):

    uv run --with kitaru examples/kura_kitaru_importer.py export.jsonl
"""

import argparse
import asyncio
import hashlib
import json
import logging
import math
import os
import re
import sys
from collections import defaultdict
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Iterator, Sequence
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, Literal, TypeVar
from urllib.parse import quote

import httpx
from pydantic import ConfigDict, Field, model_validator
from pydantic_core import PydanticSerializationError

from kitaru.api_models.v1.imports import ImportFailure, ImportQuery
from kitaru.api_models.v1.session import SessionStatus, TokenUsage
from kitaru.api_models.v1.session_node import NodeStatus, NodeType
from kitaru.task.importer import ImportedNode, ImportedSession, SessionImportError, flatten_nodes

DESCRIPTION = "Import Kura traces (JSONL export or a live Kura server) as Kitaru sessions."
PROVIDER = "kura"
IMPORTER_VERSION = "0.1.0"

BASE_URL_ENV = "KURA_URL"
TOKEN_ENV = "KURA_READ_TOKEN"
DEFAULT_BASE_URL = "http://127.0.0.1:18095"

GROUP_BY_VALUES = ("thread", "trace")
EXTERNAL_ID_MODES = ("stable", "snapshot")
PARAM_KEYS = frozenset({"group_by", "external_id_mode"})

# Kura's own definition of an error span (retention `--retention-keep-errors`).
FAILED_STATUSES = frozenset({"error", "timeout"})
# `unset` is OpenTelemetry's "no status recorded", which ends normally.
COMPLETED_STATUSES = frozenset({"ok", "unset"})
NODE_TYPES = {"llm": NodeType.LLM_CALL, "tool": NodeType.TOOL_CALL}
KNOWN_SPAN_TYPES = frozenset({"llm", "tool", "agent"})

EXPORT_IDS_PER_REQUEST = 500
CHANGES_PAGE_LIMIT = 1000
MAX_RATE_LIMIT_RETRIES = 10
REQUEST_TIMEOUT_SECONDS = 120.0
ERROR_BODY_CHARS = 300
# Strictly after this position = every row stamped at or after `feed_ms + 1`.
MAX_ULID = "7ZZZZZZZZZZZZZZZZZZZZZZZZZ"

_REQUIRED_STR = ("trace_id", "span_id", "thread_id")
_OPTIONAL_STR = ("parent_span_id", "model", "provider", "tool_name", "prompt", "completion",
                 "tool_io_text")
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
_CONTROL_CHARS = re.compile(r"[\x00-\x1f\x7f-\x9f\u2028\u2029]+")
_BEARER = re.compile(r"(?i)bearer\s+\S+")
_LOG = logging.getLogger("kura_kitaru_importer")
T = TypeVar("T")


class InvalidKuraRow(ValueError):
    """One JSONL line is not a Kura span row."""


# --------------------------------------------------------------------------- rows


def _ms_to_datetime(value: int) -> datetime:
    """Convert epoch milliseconds to an aware UTC datetime without float rounding."""
    return _EPOCH + timedelta(milliseconds=value)


def _check_row(raw: Any) -> dict[str, Any]:
    """Validate one Kura span row and fill Kura's own defaults for optional columns.

    Raises:
        InvalidKuraRow: A required column is missing or has the wrong type.
    """
    if not isinstance(raw, dict):
        raise InvalidKuraRow("line is not a JSON object")
    row = dict(raw)
    for key in _REQUIRED_STR:
        if not isinstance(row.get(key), str) or not row[key]:
            raise InvalidKuraRow(f"'{key}' must be a non-empty string")
    for key in ("name", "span_type", "status"):
        if not isinstance(row.get(key), str):
            raise InvalidKuraRow(f"'{key}' must be a string")
    for key in (*_OPTIONAL_STR, "agent"):
        if row.get(key) is not None and not isinstance(row[key], str):
            raise InvalidKuraRow(f"'{key}' must be a string or null")
    row["agent"] = row.get("agent") or ""
    for key, default in (("start_time_ms", None), ("end_time_ms", None), ("turn_index", 0),
                         ("arrival_time_ms", 0), ("input_tokens", 0), ("output_tokens", 0)):
        value = row.get(key, default)
        if value is None and default is None:
            raise InvalidKuraRow(f"'{key}' is required")
        if isinstance(value, bool) or not isinstance(value, int):
            raise InvalidKuraRow(f"'{key}' must be an integer")
        row[key] = value
    for key in ("start_time_ms", "end_time_ms"):
        try:
            _ms_to_datetime(row[key])
        except OverflowError as exc:
            raise InvalidKuraRow(f"'{key}' is out of range") from exc
    cost = row.get("cost_usd", 0)
    if isinstance(cost, bool) or not isinstance(cost, int | float) or not math.isfinite(cost):
        raise InvalidKuraRow("'cost_usd' must be a finite number")
    row["cost_usd"] = cost
    attributes = row.get("attributes_json", "{}")
    if not isinstance(attributes, str):
        raise InvalidKuraRow("'attributes_json' must be a string")
    row["attributes_json"] = attributes
    row.setdefault("parent_span_id", None)
    return row


def _jsonl_lines(text: str) -> Iterator[tuple[int, str]]:
    """Yield `(line_number, line)` for every non-blank JSONL line.

    Splits on `\\n` only (dropping a trailing `\\r`). `str.splitlines()` would also
    split on U+2028/U+2029, which Kura writes unescaped inside JSON strings, and
    cut one record in two.
    """
    for number, line in enumerate(text.split("\n"), start=1):
        line = line.removesuffix("\r")
        if line.strip():
            yield number, line


def _read_payload(payload: bytes) -> Iterator[tuple[int, Any]]:
    """Yield `(line_number, decoded JSON or exception)` for every non-blank line.

    Raises:
        ValueError: The payload is not UTF-8 or holds no lines at all.
    """
    try:
        text = payload.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ValueError("Kura export must be UTF-8 JSONL") from exc
    if not text.strip():
        raise ValueError("Kura export contains no rows")
    for number, line in _jsonl_lines(text):
        try:
            yield number, json.loads(line)
        except ValueError as exc:
            yield number, InvalidKuraRow(f"invalid JSON: {exc}")


def _dedupe(rows: list[tuple[int, dict[str, Any]]]) -> tuple[list[dict[str, Any]], dict[tuple[str, str], int]]:
    """Keep one copy per `(trace_id, span_id)` with Kura's winner rule.

    The winner has the largest `arrival_time_ms`, then the largest `end_time_ms`,
    then appears last in the file (Kura's "later commit" tie-break, as far as a
    file can express it).

    Returns:
        Winning rows in file order, and the number of dropped copies per identity.
    """
    winners: dict[tuple[str, str], tuple[tuple[int, int, int], dict[str, Any]]] = {}
    dropped: dict[tuple[str, str], int] = defaultdict(int)
    for line, row in rows:
        identity = (row["trace_id"], row["span_id"])
        rank = (row["arrival_time_ms"], row["end_time_ms"], line)
        current = winners.get(identity)
        if current is not None:
            dropped[identity] += 1
            if rank < current[0]:
                continue
        winners[identity] = (rank, row)
    ordered = sorted(winners.values(), key=lambda item: item[0][2])
    return [row for _, row in ordered], dict(dropped)


# ------------------------------------------------------------------ field mapping


def _parse_attributes(raw: str) -> tuple[Any, bool]:
    """Return the decoded `attributes_json` and whether it decoded."""
    try:
        return json.loads(raw), True
    except ValueError:
        return raw, False


def _exception_message(attributes: Any) -> str | None:
    """Return the first recorded exception message from Kura's preserved `_events`."""
    events = attributes.get("_events") if isinstance(attributes, dict) else None
    for event in events if isinstance(events, list) else []:
        if not isinstance(event, dict) or event.get("name") != "exception":
            continue
        attrs = event.get("attributes")
        if isinstance(attrs, dict) and isinstance(attrs.get("exception.message"), str):
            kind = attrs.get("exception.type")
            message = attrs["exception.message"]
            return f"{kind}: {message}" if isinstance(kind, str) and kind else message
    return None


def _node_status(status: str) -> tuple[NodeStatus, bool]:
    """Map Kura's free-text status; return the status and whether it was recognised."""
    lowered = status.strip().lower()
    if lowered in FAILED_STATUSES:
        return NodeStatus.FAILED, True
    return NodeStatus.COMPLETED, lowered in COMPLETED_STATUSES


def _io(row: dict[str, Any]) -> tuple[Any, str | None, Any, str | None]:
    """Build inputs/outputs keyed by the Kura column each value came from.

    `tool_io_text` is never split: Kura stores tool arguments, tool output and
    exception text in that one column, and the raw attributes it came from are
    not kept, so any split would be a guess. It goes to `outputs` whole.
    """
    inputs = {"prompt": row["prompt"]} if row.get("prompt") else None
    outputs: dict[str, str] = {}
    if row.get("completion"):
        outputs["completion"] = row["completion"]
    if row.get("tool_io_text"):
        outputs["tool_io_text"] = row["tool_io_text"]
    output_selector = next((f"/{key}" for key in ("completion", "tool_io_text") if key in outputs), None)
    return inputs, "/prompt" if inputs else None, outputs or None, output_selector


def _tokens_and_cost(row: dict[str, Any]) -> tuple[TokenUsage | None, Decimal | None]:
    """Map usage; Kura stores "not reported" as 0, so zeros are left unset."""
    tokens = None
    if row["input_tokens"] > 0 or row["output_tokens"] > 0:
        tokens = TokenUsage(input_tokens=max(row["input_tokens"], 0), output_tokens=max(row["output_tokens"], 0))
    cost = Decimal(repr(float(row["cost_usd"]))) if row["cost_usd"] > 0 else None
    return tokens, cost


def _node_type(row: dict[str, Any], parent: dict[str, Any] | None) -> tuple[NodeType, str | None]:
    """Map `span_type`; return the node type and the sub-agent id for a handoff.

    Kura labels every span without a model or tool `agent` by default, so an
    `agent` span counts as a sub-agent call only when its `agent` name differs
    from its parent's: a hand-off to another named agent.
    """
    span_type = row["span_type"].strip().lower()
    if span_type in NODE_TYPES:
        return NODE_TYPES[span_type], None
    if span_type == "agent" and parent is not None and row["agent"] \
            and row["agent"].lower() != str(parent.get("agent", "")).lower():
        return NodeType.SUBAGENT_CALL, row["agent"]
    return NodeType.SPAN, None


def _build_node(row: dict[str, Any], external_id: str, parent_external_id: str | None,
                parent: dict[str, Any] | None, flags: dict[str, Any]) -> ImportedNode:
    """Convert one Kura span row into a Kitaru node."""
    attributes, attributes_ok = _parse_attributes(row["attributes_json"])
    status, status_known = _node_status(row["status"])
    node_type, subagent_id = _node_type(row, parent)
    inputs, input_selector, outputs, output_selector = _io(row)
    tokens, cost = _tokens_and_cost(row)
    error = None
    if status is NodeStatus.FAILED:
        error = _exception_message(attributes) or f"Kura span status: {row['status']}"
    metadata: dict[str, Any] = {
        "kura.span_id": row["span_id"],
        "kura.thread_id": row["thread_id"],
        "kura.turn_index": row["turn_index"],
        "kura.agent": row.get("agent"),
        "kura.span_type": row["span_type"],
        "kura.status": row["status"],
        "kura.arrival_time_ms": row["arrival_time_ms"],
        **flags,
    }
    if row["span_type"].strip().lower() not in KNOWN_SPAN_TYPES:
        metadata["kura.span_type_unrecognized"] = True
    if not status_known and status is NodeStatus.COMPLETED:
        metadata["kura.status_unrecognized"] = True
    if row.get("tool_io_text"):
        metadata["kura.tool_io_combined"] = True
    if not attributes_ok:
        metadata["kura.attributes_not_json"] = True
    return ImportedNode(
        external_id=external_id,
        parent_external_id=parent_external_id,
        trace_id=row["trace_id"],
        node_type=node_type,
        name=row["name"] or row["span_type"] or "span",
        status=status,
        error=error,
        started_at=_ms_to_datetime(row["start_time_ms"]),
        ended_at=_ms_to_datetime(row["end_time_ms"]),
        input_text_selector=input_selector,
        output_text_selector=output_selector,
        inputs=inputs,
        outputs=outputs,
        model=row.get("model"),
        model_provider=row.get("provider"),
        tokens=tokens,
        cost=cost,
        tool_name=row.get("tool_name"),
        subagent_id=subagent_id,
        attributes=attributes,
        metadata=metadata,
    )


# ---------------------------------------------------------------- session building


def _trace_order(trace_rows: list[dict[str, Any]]) -> tuple[int, int, str]:
    """Order traces as Kura orders turns: `turn_index`, then start time, then id."""
    return (min(r["turn_index"] for r in trace_rows), min(r["start_time_ms"] for r in trace_rows),
            trace_rows[0]["trace_id"])


def _span_order(row: dict[str, Any]) -> tuple[int, str]:
    return row["start_time_ms"], row["span_id"]


def _trace_nodes(trace_rows: list[dict[str, Any]], dropped: dict[tuple[str, str], int],
                 external_id: Callable[[dict[str, Any]], str], counters: dict[str, int],
                 ) -> tuple[list[ImportedNode], list[dict[str, Any]]]:
    """Build one trace's nodes depth first (parent before child, siblings by start time).

    Returns:
        Nodes, and the rows that are roots in Kura (no `parent_span_id`).
    """
    by_id = {row["span_id"]: row for row in trace_rows}
    children: dict[str, list[dict[str, Any]]] = defaultdict(list)
    starts: list[tuple[dict[str, Any], dict[str, Any]]] = []
    roots: list[dict[str, Any]] = []
    for row in sorted(trace_rows, key=_span_order):
        parent_id = row["parent_span_id"]
        if parent_id is not None and parent_id in by_id and parent_id != row["span_id"]:
            children[parent_id].append(row)
        elif parent_id is not None:
            # The parent is not in the export: keep the span as a root, remember the source id.
            counters["missing_parent"] += 1
            starts.append((row, {"kura.missing_parent_span_id": parent_id}))
        else:
            roots.append(row)
            starts.append((row, {}))
    nodes: list[ImportedNode] = []
    visited: set[str] = set()

    def visit(start: dict[str, Any], start_flags: dict[str, Any]) -> None:
        stack: list[tuple[dict[str, Any], dict[str, Any] | None, dict[str, Any]]] = [(start, None, start_flags)]
        while stack:
            row, parent, flags = stack.pop()
            if row["span_id"] in visited:
                continue
            visited.add(row["span_id"])
            if dropped.get((row["trace_id"], row["span_id"])):
                flags = {**flags, "kura.duplicate_copies_dropped": dropped[(row["trace_id"], row["span_id"])]}
            parent_eid = external_id(parent) if parent else None
            nodes.append(_build_node(row, external_id(row), parent_eid, parent, flags))
            stack.extend((child, row, {}) for child in reversed(children[row["span_id"]]))

    for row, flags in starts:
        visit(row, flags)
    # Spans whose parents form a loop are unreachable from any root: cut the loop.
    for row in sorted(trace_rows, key=_span_order):
        if row["span_id"] not in visited:
            counters["parent_cycle"] += 1
            visit(row, {"kura.parent_cycle": True, "kura.source_parent_span_id": row["parent_span_id"]})
    return nodes, roots


def _session_nodes(traces: list[list[dict[str, Any]]], dropped: dict[tuple[str, str], int],
                   ) -> tuple[list[ImportedNode], list[dict[str, Any]], dict[str, int]]:
    """Build every trace's nodes, turn by turn.

    Returns:
        Nodes, the rows that are trace roots in Kura (no parent), and counters.
    """
    span_counts: dict[str, int] = defaultdict(int)
    for trace_rows in traces:
        for row in trace_rows:
            span_counts[row["span_id"]] += 1

    def external_id(row: dict[str, Any]) -> str:
        # Span ids are only unique per trace; qualify the rare collisions.
        sid = row["span_id"]
        return sid if span_counts[sid] == 1 else f"{row['trace_id']}/{sid}"

    nodes: list[ImportedNode] = []
    roots: list[dict[str, Any]] = []
    counters = {"missing_parent": 0, "parent_cycle": 0}
    for trace_rows in traces:
        trace_nodes, trace_roots = _trace_nodes(trace_rows, dropped, external_id, counters)
        nodes += trace_nodes
        roots += trace_roots
    return nodes, roots, counters


def _canonical_threads(rows: Iterable[dict[str, Any]]) -> dict[str, str]:
    """Pick one thread per trace, so a trace whose spans carry different `thread_id`s stays whole.

    Kura gives a span without a conversation id the thread `thread-<trace_id>`, so a
    root span with `gen_ai.conversation.id` and children without it land in two
    threads. Grouping by raw `thread_id` would split the trace and cut every
    child-to-root link. The trace goes to its root span's thread instead; among
    non-root spans a real conversation id wins over that fallback.

    Returns:
        `trace_id -> thread_id` for every trace in `rows`.
    """
    best: dict[str, tuple[tuple[bool, bool, int, str], str]] = {}
    for row in rows:
        trace_id, thread_id = row["trace_id"], row["thread_id"]
        rank = (row.get("parent_span_id") is not None, thread_id == f"thread-{trace_id}",
                row.get("start_time_ms", 0), thread_id)
        if trace_id not in best or rank < best[trace_id][0]:
            best[trace_id] = (rank, thread_id)
    return {trace_id: thread_id for trace_id, (_, thread_id) in best.items()}


def _text_field(value: Any, key: str) -> str | None:
    """`value[key]` when `value` is a JSON object and that field is a non-empty string."""
    found = value.get(key) if isinstance(value, dict) else None
    return found if isinstance(found, str) and found else None


def _snapshot_digest(rows: list[dict[str, Any]]) -> str:
    identities = sorted(f"{r['trace_id']}/{r['span_id']}" for r in rows)
    return hashlib.sha256("\n".join(identities).encode("utf-8")).hexdigest()[:16]


def _build_session(key: str, rows: list[dict[str, Any]], dropped: dict[tuple[str, str], int],
                   annotations: list[dict[str, Any]], group_by: str, external_id_mode: str) -> ImportedSession:
    """Build one Kitaru session from the deduplicated rows of a thread or a trace."""
    by_trace: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        by_trace[row["trace_id"]].append(row)
    traces = sorted(by_trace.values(), key=_trace_order)
    nodes, roots, counters = _session_nodes(traces, dropped)
    roots_by_trace: dict[str, list[ImportedNode]] = defaultdict(list)
    node_by_span = {n.metadata["kura.span_id"] + "@" + str(n.trace_id): n for n in nodes}
    for row in roots:
        roots_by_trace[row["trace_id"]].append(node_by_span[row["span_id"] + "@" + row["trace_id"]])
    # A trace with no true root (only re-rooted orphans) is judged by its top-level nodes.
    top = [n for n in nodes if n.parent_external_id is None]
    judged = [n for t in traces for n in (roots_by_trace.get(t[0]["trace_id"]) or
                                          [m for m in top if m.trace_id == t[0]["trace_id"]])]
    failed = next((n for n in judged if n.status is NodeStatus.FAILED), None)
    first_input = next((r for t in traces for r in sorted(t, key=_span_order)
                        if r["parent_span_id"] is None and r.get("prompt")), None)
    last_output = next((r for t in reversed(traces) for r in sorted(t, key=_span_order, reverse=True)
                        if r["parent_span_id"] is None and r.get("completion")), None)
    session_dropped = sum(count for (trace_id, _), count in dropped.items() if trace_id in by_trace)
    external_id = key if external_id_mode == "stable" else f"{key}@{_snapshot_digest(rows)}"
    thread_ids = sorted({r["thread_id"] for r in rows})
    name_row = roots[0] if group_by == "trace" and len(roots) == 1 else None
    metadata: dict[str, Any] = {
        "kura.grouping": group_by,
        "kura.external_id_mode": external_id_mode,
        "kura.thread_id": thread_ids[0] if len(thread_ids) == 1 else thread_ids,
        "kura.trace_ids": [t[0]["trace_id"] for t in traces],
        "kura.agents": sorted({r["agent"] for r in rows if r.get("agent")}),
        "kura.span_count": len(rows),
        "kura.duplicate_spans_dropped": session_dropped,
        "kura.missing_parent_spans": counters["missing_parent"],
        "kura.importer_version": IMPORTER_VERSION,
    }
    if counters["parent_cycle"]:
        metadata["kura.parent_cycle_spans"] = counters["parent_cycle"]
    if annotations:
        metadata["kura.annotations"] = sorted(annotations, key=lambda a: str(a.get("id", "")))
    return ImportedSession(
        status=SessionStatus.FAILED if failed else SessionStatus.COMPLETED,
        name=name_row["name"] if name_row and name_row["name"] else key,
        input_text_selector="/prompt" if first_input else None,
        output_text_selector="/completion" if last_output else None,
        inputs={"prompt": first_input["prompt"]} if first_input else None,
        outputs={"completion": last_output["completion"]} if last_output else None,
        error=f"trace {failed.trace_id}: {failed.error}" if failed else None,
        started_at=_ms_to_datetime(min(r["start_time_ms"] for r in rows)),
        ended_at=_ms_to_datetime(max(r["end_time_ms"] for r in rows)),
        external_id=external_id,
        metadata=metadata,
        framework=None,
        nodes=nodes,
    )


def _check_params(params: dict[str, Any]) -> tuple[str, str]:
    """Validate parser parameters.

    Raises:
        ValueError: An unknown key or an unsupported value.
    """
    unknown = sorted(set(params) - PARAM_KEYS)
    if unknown:
        raise ValueError(f"unknown Kura importer params {unknown}; allowed: {sorted(PARAM_KEYS)}")
    group_by = params.get("group_by", "thread")
    mode = params.get("external_id_mode", "stable")
    if group_by not in GROUP_BY_VALUES:
        raise ValueError(f"group_by must be one of {GROUP_BY_VALUES}, got {group_by!r}")
    if mode not in EXTERNAL_ID_MODES:
        raise ValueError(f"external_id_mode must be one of {EXTERNAL_ID_MODES}, got {mode!r}")
    return group_by, mode


def _annotation_keys(annotation: dict[str, Any], rows_by_key: dict[str, list[dict[str, Any]]]) -> list[str]:
    """Sessions an annotation belongs to: its trace's session, or every session of its thread."""
    trace_id, thread_id = annotation.get("trace_id"), annotation.get("thread_id")
    keys = []
    for key, rows in rows_by_key.items():
        if (trace_id and any(r["trace_id"] == trace_id for r in rows)) or \
                (not trace_id and thread_id and any(r["thread_id"] == thread_id for r in rows)):
            keys.append(key)
    return keys


def parse(payload: bytes, params: dict[str, Any]) -> Iterator[ImportedSession | ImportFailure]:
    """Parse Kura span JSONL into one Kitaru session per thread (or per trace).

    Lines of the form `{"kura_annotation": {...}}` (written by `fetch` with
    `include_annotations`) attach Kura annotations to session metadata.

    Args:
        payload: UTF-8 JSONL, one `SpanDetailWireOut` row per line.
        params: `group_by` (`"thread"` default, or `"trace"`) and
            `external_id_mode` (`"stable"` default, or `"snapshot"`).

    Raises:
        ValueError: Bad params, a non-UTF-8 payload, or an empty payload.

    Yields:
        Sessions, oldest first, and failures for bad lines or sessions.
    """
    group_by, external_id_mode = _check_params(params)
    valid: list[tuple[int, dict[str, Any]]] = []
    poisoned: dict[str, int] = {}
    poisoned_traces: dict[str, int] = {}
    unplaced_line = False
    annotations: list[dict[str, Any]] = []
    for line, value in _read_payload(payload):
        if isinstance(value, dict) and "kura_annotation" in value:
            if isinstance(value["kura_annotation"], dict):
                annotations.append(value["kura_annotation"])
            else:
                yield ImportFailure(line=line, external_id=None, error="kura_annotation must be an object")
            continue
        try:
            if isinstance(value, Exception):
                raise value
            row = _check_row(value)
        except InvalidKuraRow as exc:
            key = _text_field(value, f"{group_by}_id")
            if key is None:
                unplaced_line = True
                yield ImportFailure(line=line, external_id=None, error=(
                    f"Invalid Kura span row: {exc}; its {group_by}_id is unknown, so no session "
                    "from this payload is imported"))
                continue
            poisoned.setdefault(key, line)
            if (trace_id := _text_field(value, "trace_id")) is not None:
                poisoned_traces.setdefault(trace_id, line)
            yield ImportFailure(line=line, external_id=key, error=f"Invalid Kura span row: {exc}")
            continue
        valid.append((line, row))
    if unplaced_line:
        # Any session could be missing that line (a truncated export, say). Importing the
        # rest would store sessions with holes, and Kitaru skips an existing external id
        # on re-import, so the corrected export could never fill them in.
        return

    canonical = _canonical_threads(row for _, row in valid)
    if group_by == "thread":
        for trace_id, line in poisoned_traces.items():
            if trace_id in canonical:
                poisoned.setdefault(canonical[trace_id], line)
    rows_by_key: dict[str, list[tuple[int, dict[str, Any]]]] = defaultdict(list)
    for line, row in valid:
        key = canonical[row["trace_id"]] if group_by == "thread" else row["trace_id"]
        rows_by_key[key].append((line, row))

    deduped: dict[str, tuple[list[dict[str, Any]], dict[tuple[str, str], int]]] = {
        key: _dedupe(rows) for key, rows in rows_by_key.items()
    }
    plain_rows = {key: rows for key, (rows, _) in deduped.items()}
    session_annotations: dict[str, list[dict[str, Any]]] = defaultdict(list)
    seen_annotations: set[str] = set()
    for annotation in annotations:
        marker = json.dumps(annotation, sort_keys=True)
        if marker in seen_annotations:
            continue
        seen_annotations.add(marker)
        for key in _annotation_keys(annotation, plain_rows):
            session_annotations[key].append(annotation)

    order = sorted(deduped, key=lambda k: (min(r["start_time_ms"] for r in deduped[k][0]), k))
    for key in order:
        rows, dropped = deduped[key]
        first_line = min(line for line, _ in rows_by_key[key])
        if key in poisoned:
            yield ImportFailure(line=poisoned[key], external_id=key,
                                error=f"session skipped: line {poisoned[key]} of this {group_by} is invalid")
            continue
        try:
            session = _build_session(key, rows, dropped, session_annotations.get(key, []),
                                     group_by, external_id_mode)
            flatten_nodes(session.nodes)
            session.model_dump_json()
        except (ValueError, RecursionError, SessionImportError, PydanticSerializationError) as exc:
            yield ImportFailure(line=first_line, external_id=key, error=f"Invalid Kura session: {exc}")
            continue
        yield session


# ------------------------------------------------------------------- live fetching


class KuraImportQuery(ImportQuery):
    """What `fetch` reads from Kura, on top of Kitaru's `trace_ids` / `since` / `until`.

    `mode="export"` selects traces with `POST /v1/export`: the `trace_ids`, or
    traces with a span matching `q` that started inside `[since, until)`.
    `mode="changes"` walks `GET /v1/changes` from `after` (or from the first
    span Kura stamped at or after `since`) and exports every trace it touched.
    """

    model_config = ConfigDict(extra="forbid")

    mode: Literal["export", "changes"] = "export"
    q: str | None = Field(default=None, description="Kura search query selecting traces.")
    after: str | None = Field(default=None, description="Change-feed position to resume after.")
    settled_for_ms: int = Field(default=60_000, ge=0,
                                description="Change feed: skip traces that got spans this recently.")
    expand_threads: bool = Field(default=False, description="Also fetch every other trace of each thread.")
    include_annotations: bool = Field(default=False, description="Attach Kura annotations as metadata.")
    page_limit: int = Field(default=500, ge=1, le=2000, description="Traces per export page.")
    # No Kura URL field on purpose: `KURA_READ_TOKEN` goes to whatever URL `fetch` calls,
    # so the URL comes only from the connection or worker environment (`KURA_URL`), never
    # from a per-import query; `extra="forbid"` rejects a `base_url` key.

    @model_validator(mode="after")
    def _check_mode(self) -> "KuraImportQuery":
        if self.mode == "changes" and self.trace_ids is not None:
            raise ValueError("trace_ids cannot be combined with mode='changes'")
        if self.mode == "export" and self.after is not None:
            raise ValueError("after only applies to mode='changes'")
        if self.trace_ids is not None and self.q:
            raise ValueError("q cannot be combined with trace_ids")
        return self


class KuraHTTPError(RuntimeError):
    """Kura answered with an error status."""


def _resolve_base_url() -> str:
    """Kura's URL from `KURA_URL` (connection or worker environment), else the local default."""
    return (os.environ.get(BASE_URL_ENV, "").strip() or DEFAULT_BASE_URL).rstrip("/")


def _token() -> str:
    return os.environ.get(TOKEN_ENV, "").strip()


def _auth_headers() -> dict[str, str]:
    """Send `KURA_READ_TOKEN` as a bearer token when the worker environment has one."""
    return {"Authorization": f"Bearer {_token()}"} if _token() else {}


def _sanitize(text: str) -> str:
    """Make an upstream response body safe to put in an error Kitaru stores and shows.

    Redacts the read token (a misbehaving proxy may echo the `Authorization`
    header) and any `Bearer ...` value, replaces control characters, and cuts the
    text to `ERROR_BODY_CHARS`.
    """
    token = _token()

    def redact(value: str) -> str:
        value = value.replace(token, "[redacted]") if token else value
        return _BEARER.sub("Bearer [redacted]", value)

    text = redact(_CONTROL_CHARS.sub(" ", redact(text))).strip()
    return text if len(text) <= ERROR_BODY_CHARS else text[:ERROR_BODY_CHARS] + "... (truncated)"


def _retry_after(response: httpx.Response) -> float:
    """Seconds to wait from `Retry-After`: 1 when missing, unparsable or not finite; at most 60."""
    try:
        delay = float(response.headers.get("retry-after", "1"))
    except ValueError:
        delay = 1.0
    return min(max(delay, 0.0), 60.0) if math.isfinite(delay) else 1.0


async def _request(client: httpx.AsyncClient, method: str, path: str, **kwargs: Any) -> httpx.Response:
    """Send one request, waiting out `429 Retry-After` from Kura's query limiter.

    Raises:
        KuraHTTPError: Any status outside 2xx, redirects included (a redirect is not
            followed, so it would otherwise read as an empty result).
    """
    for attempt in range(MAX_RATE_LIMIT_RETRIES + 1):
        response = await client.request(method, path, **kwargs)
        if response.status_code != 429 or attempt == MAX_RATE_LIMIT_RETRIES:
            break
        await asyncio.sleep(_retry_after(response))
    status = response.status_code
    if status in (401, 403):
        raise KuraHTTPError(f"Kura refused {method} {path} ({status}); set {TOKEN_ENV} to a token with the read role")
    if not 200 <= status < 300:
        raise KuraHTTPError(f"Kura {method} {path} failed ({status}): {_sanitize(response.text)}")
    return response


def _jsonl_rows(response: httpx.Response) -> list[dict[str, Any]]:
    return [json.loads(line) for _, line in _jsonl_lines(response.content.decode("utf-8"))]


async def _export(client: httpx.AsyncClient, body: dict[str, Any]) -> list[dict[str, Any]]:
    """Read every page of one paged `POST /v1/export`."""
    body = {**body, "format": "jsonl", "cursor": ""}
    rows: list[dict[str, Any]] = []
    seen: set[str] = set()
    while True:
        response = await _request(client, "POST", "/v1/export", json=body)
        rows.extend(_jsonl_rows(response))
        cursor = response.headers.get("x-kura-next-cursor")
        if not cursor:
            return rows
        if cursor in seen:
            raise KuraHTTPError("Kura returned the same export cursor twice")
        seen.add(cursor)
        body["cursor"] = cursor


async def _export_trace_ids(client: httpx.AsyncClient, trace_ids: list[str], page_limit: int) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for start in range(0, len(trace_ids), EXPORT_IDS_PER_REQUEST):
        chunk = trace_ids[start:start + EXPORT_IDS_PER_REQUEST]
        rows.extend(await _export(client, {"trace_ids": chunk, "limit": page_limit}))
    return rows


def _window_query(query: KuraImportQuery) -> str:
    """Combine `q` with the `[since, until)` start-time window in Kura's grammar."""
    since, until = query.get_window()
    parts = [f"({query.q})"] if query.q and query.q.strip() else []
    parts += [f"start:>={math.floor(since.timestamp() * 1000)}", f"start:<{math.floor(until.timestamp() * 1000)}"]
    return " AND ".join(parts)


def _position_before(moment: datetime) -> str:
    """A change-feed position just before every span stamped at or after `moment`."""
    return f"p1.{math.floor(moment.timestamp() * 1000) - 1}.{MAX_ULID}.{MAX_ULID}"


async def _changed_trace_ids(client: httpx.AsyncClient, query: KuraImportQuery) -> list[str]:
    """Walk `GET /v1/changes` and return the touched trace ids in feed order."""
    assert query.since is not None or query.after is not None
    after = query.after or _position_before(query.since)  # type: ignore[arg-type]
    until_ms = math.floor(query.until.timestamp() * 1000) if query.until else None
    trace_ids: dict[str, None] = {}
    # Every position already asked for: a page with `has_more` must move past all of them.
    seen = {after}
    while True:
        params: dict[str, Any] = {"after": after, "limit": CHANGES_PAGE_LIMIT,
                                  "settled_for_ms": query.settled_for_ms}
        if query.q and query.q.strip():
            params["q"] = query.q
        page = (await _request(client, "GET", "/v1/changes", params=params)).json()
        for change in page["changes"]:
            if until_ms is not None and int(change["position"].split(".")[1]) >= until_ms:
                _LOG.info("Kura change feed: stopped at until; resume after %s", after)
                return list(trace_ids)
            trace_ids.setdefault(change["trace_id"])
            after = change["position"]
        next_position = page.get("next_position")
        if not page.get("has_more"):
            after = next_position or after
            if page.get("held_back_traces"):
                _LOG.info("Kura change feed: %s active traces held back", page["held_back_traces"])
            _LOG.info("Kura change feed: resume after %s", after)
            return list(trace_ids)
        if not isinstance(next_position, str) or not next_position or next_position in seen:
            raise KuraHTTPError("Kura change feed said has_more but returned a missing, unchanged or "
                                "already seen next_position; stopping instead of looping")
        seen.add(next_position)
        after = next_position


async def _bounded(awaitables: Sequence[Awaitable[T]], concurrency: int) -> list[T]:
    """Await all, at most `concurrency` at a time, results in input order."""
    semaphore = asyncio.Semaphore(concurrency)

    async def run(awaitable: Awaitable[T]) -> T:
        async with semaphore:
            return await awaitable

    return list(await asyncio.gather(*(run(a) for a in awaitables)))


async def _thread_rows(client: httpx.AsyncClient, thread_id: str) -> list[dict[str, Any]]:
    path = f"/v1/threads/{quote(thread_id, safe='')}"
    return _jsonl_rows(await _request(client, "GET", path, params={"detail": "true"}))


async def _annotations(client: httpx.AsyncClient, params: dict[str, str]) -> list[dict[str, Any]]:
    return list((await _request(client, "GET", "/v1/annotations", params=params)).json())


async def _select_rows(client: httpx.AsyncClient, query: KuraImportQuery) -> list[dict[str, Any]]:
    if query.mode == "changes":
        return await _export_trace_ids(client, await _changed_trace_ids(client, query), query.page_limit)
    if query.trace_ids is not None:
        return await _export_trace_ids(client, list(dict.fromkeys(query.trace_ids)), query.page_limit)
    return await _export(client, {"q": _window_query(query), "limit": query.page_limit})


async def fetch(query: dict[str, Any]) -> AsyncIterator[bytes]:
    """Fetch whole Kura traces and yield one JSONL payload per thread, oldest first.

    Every trace of a thread goes into the same payload, so `parse` sees the
    whole selection for a session at once with either `group_by`. A trace whose
    spans carry different `thread_id`s goes whole into one thread, chosen the
    same way `parse` chooses it (`_canonical_threads`).

    Args:
        query: Kitaru's import query plus the `KuraImportQuery` fields.

    Yields:
        Kura span JSONL (plus `kura_annotation` lines when requested).
    """
    parsed = KuraImportQuery.model_validate(query)
    async with httpx.AsyncClient(base_url=_resolve_base_url(), headers=_auth_headers(),
                                 timeout=REQUEST_TIMEOUT_SECONDS, follow_redirects=False) as client:
        rows = await _select_rows(client, parsed)
        if parsed.expand_threads and rows:
            ids = list(dict.fromkeys(row["thread_id"] for row in rows))
            full = await _bounded([_thread_rows(client, t) for t in ids], parsed.concurrency)
            # The thread reads (in Kura's thread order) overlap the selection; keep one copy of
            # each identical row.
            merged = [*(row for thread_rows in full for row in thread_rows), *rows]
            rows = list({json.dumps(row, sort_keys=True): row for row in merged}.values())
        canonical = _canonical_threads(rows)
        threads: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for row in rows:
            threads[canonical[row["trace_id"]]].append(row)
        extra: dict[str, list[dict[str, Any]]] = {}
        if parsed.include_annotations and threads:
            # Thread-targeted annotations per thread id seen, trace/span-targeted ones per trace.
            targets = [(t, {"thread_id": th}) for t in threads for th in dict.fromkeys(r["thread_id"] for r in threads[t])]
            targets += [(t, {"trace_id": tr}) for t in threads
                        for tr in dict.fromkeys(r["trace_id"] for r in threads[t])]
            found = await _bounded([_annotations(client, params) for _, params in targets], parsed.concurrency)
            for (t, _), anns in zip(targets, found, strict=True):
                extra.setdefault(t, []).extend(anns)
        order = sorted(threads, key=lambda t: (min(r["start_time_ms"] for r in threads[t]), t))
        for thread_id in order:
            lines = [json.dumps(row, ensure_ascii=False) for row in threads[thread_id]]
            lines += [json.dumps({"kura_annotation": a}, ensure_ascii=False) for a in extra.get(thread_id, [])]
            yield ("\n".join(lines) + "\n").encode("utf-8")


class KuraImporter:
    """Kitaru `FetchingImporter`: `parse` for uploads, `fetch` for API imports."""

    def parse(self, payload: bytes, params: dict[str, Any]) -> Iterator[ImportedSession | ImportFailure]:
        return parse(payload, params)

    def fetch(self, query: dict[str, Any]) -> AsyncIterator[bytes]:
        return fetch(query)


importer = KuraImporter()


def main(argv: list[str] | None = None) -> int:
    """Dry-run `parse` on a local Kura export and print one JSON line per session."""
    cli = argparse.ArgumentParser(description="Dry-run the Kura importer on a Kura JSONL export.")
    cli.add_argument("path", help="Kura JSONL export (POST /v1/export)")
    cli.add_argument("--group-by", choices=GROUP_BY_VALUES, default="thread")
    cli.add_argument("--external-id-mode", choices=EXTERNAL_ID_MODES, default="stable")
    args = cli.parse_args(argv)
    with open(args.path, "rb") as handle:
        payload = handle.read()
    failures = 0
    for item in parse(payload, {"group_by": args.group_by, "external_id_mode": args.external_id_mode}):
        if isinstance(item, ImportFailure):
            failures += 1
            print(json.dumps({"failure": item.model_dump(mode="json")}))
        else:
            print(json.dumps({"external_id": item.external_id, "status": item.status.value,
                              "nodes": len(item.nodes), "traces": len(item.metadata["kura.trace_ids"])}))
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
