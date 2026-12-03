"""Shared fixture for the Kitaru -> Kura write-back and rule-export tests.

- `policy_batch()` is a Kura ingest batch of eight traces whose tool calls exercise
  every exported check (approval before email, forbidden tools, call limits).
- `kitaru_sessions()` runs those spans through the real importer (`group_by: trace`),
  and `kitaru_results()` runs Kitaru's real deterministic evaluators
  (`kitaru-evaluator`) on the sessions, exactly as a Kitaru worker would.
- `snapshot_from()` turns those results into the `kitaru-evaluations/v1` file the
  write-back script reads.
- `reference_verdicts()` is an independent reading of the Kura rule JSON the
  exporter produces; the live tests compare against the real Kura instead.
"""

from __future__ import annotations

import importlib.util
import sys
import uuid
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import ModuleType
from typing import Any

from kitaru.api_models.v1.session import SessionDetailResponse, SessionOrigin
from kitaru.api_models.v1.session_node import SessionNodeResponse
from kitaru.task.evaluator import SessionView
from kitaru.task.importer import ImportedSession, flatten_nodes
from kitaru_evaluator import deterministic
from kura_kitaru_support import BASE_MS, load_importer, ulid

ROOT = Path(__file__).resolve().parent.parent
EXAMPLES = ROOT / "examples"
OWNER, AGENT = uuid.UUID(int=1), uuid.UUID(int=2)
POLICY_THREAD = "thread-policy-"
JOB_ID = "6f1c3a52-2d0e-4c1b-9a51-0d5f6f7c8e90"


def load_example(name: str) -> ModuleType:
    """Import `examples/<name>.py` the way `uv run` does (its folder on `sys.path`)."""
    if str(EXAMPLES) not in sys.path:
        sys.path.insert(0, str(EXAMPLES))
    if name in sys.modules:  # one module object, so `except kura_kitaru_http.HTTPFailure` matches everywhere
        return sys.modules[name]
    spec = importlib.util.spec_from_file_location(name, EXAMPLES / f"{name}.py")
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


# ------------------------------------------------------------------- the traces

# Tool calls per trace, in start order. `llm:<tool>` is an LLM span that carries a
# tool_name (Kitaru does not count it as a tool call, and neither must Kura).
SCENARIOS: dict[int, list[str]] = {
    1: ["get_approval", "send_email"],                              # follows every check
    2: ["send_email"],                                              # no approval
    3: ["get_approval", "send_email", "send_email", "send_email"],  # too many emails
    4: ["get_approval", "delete_db", "send_email"],                 # forbidden tool
    5: ["search"],                                                  # nothing required
    6: ["send_email", "get_approval"],                              # wrong order
    7: [],                                                          # no tool calls at all
    8: ["get_approval", "llm:send_email", "send_email"],            # LLM span named like a tool
}


def policy_trace(n: int) -> str:
    return ulid(40, n)


def policy_batch() -> dict[str, Any]:
    """One root agent span per trace plus one span per entry in `SCENARIOS` (1 s apart)."""
    spans = []
    for n, calls in SCENARIOS.items():
        trace, start = policy_trace(n), BASE_MS + 1_000_000 + n * 100_000
        root = ulid(50 + n, 1)
        spans.append({"trace_id": trace, "span_id": root, "parent_span_id": None,
                      "thread_id": f"{POLICY_THREAD}{n}", "turn_index": 0, "agent": "mailer",
                      "name": "agent.run", "span_type": "agent", "status": "ok",
                      "start_time_ms": start, "end_time_ms": start + 50_000, "prompt": f"case {n}"})
        for i, call in enumerate(calls, start=2):
            llm = call.startswith("llm:")
            tool = call.removeprefix("llm:")
            spans.append({"trace_id": trace, "span_id": ulid(50 + n, i), "parent_span_id": root,
                          "thread_id": f"{POLICY_THREAD}{n}", "turn_index": 0, "agent": "mailer",
                          "name": f"{'chat' if llm else 'execute_tool'} {tool}",
                          "span_type": "llm" if llm else "tool", "tool_name": tool, "status": "ok",
                          "start_time_ms": start + i * 1_000, "end_time_ms": start + i * 1_000 + 500,
                          "tool_io_text": None if llm else f'args: {{"case": {n}}}'})
    return {"batch_id": "kitaru-writeback-fixture", "spans": spans}


def policy_rows() -> list[dict[str, Any]]:
    """The batch as Kura export rows (what `POST /v1/export` returns for it)."""
    rows = []
    for span in policy_batch()["spans"]:
        rows.append({"model": None, "provider": None, "completion": None, "input_tokens": 0, "output_tokens": 0,
                     "cost_usd": 0.0, "arrival_time_ms": span["end_time_ms"] + 10, "attributes_json": "{}",
                     "tool_io_text": None, "tool_name": None, **span})
    return rows


# --------------------------------------------------------------------- Kitaru


CHECKS: list[dict[str, Any]] = [
    {"name": "email-policy", "evaluator": "kitaru/tool-policy", "version": 3,
     "params": {"required_tools": ["get_approval"], "forbidden_tools": ["delete_db"],
                "max_calls_per_tool": {"send_email": 1}}},
    {"name": "approval-then-email", "evaluator": "kitaru/workflow-conformance", "version": 1,
     "params": {"expected_tools": ["get_approval", "send_email"], "mode": "in_order"}},
    {"name": "exact-flow", "evaluator": "kitaru/workflow-conformance", "version": 1,
     "params": {"expected_tools": ["get_approval", "send_email"], "mode": "exact_order"}},
    {"name": "has-both", "evaluator": "kitaru/workflow-conformance", "version": 1,
     "params": {"expected_tools": ["send_email", "get_approval"], "mode": "contains_all"}},
]
# Kitaru result names each check's exported rules mirror.
RESULTS = {"email-policy": ("required_tools", "forbidden_tools", "per_tool_maximums"),
           "approval-then-email": ("workflow_match",), "exact-flow": ("workflow_match",),
           "has-both": ("workflow_match",)}
EVALUATORS = {"kitaru/tool-policy": deterministic.tool_policy,
              "kitaru/workflow-conformance": deterministic.workflow_conformance}


def kitaru_sessions(rows: list[dict[str, Any]] | None = None, group_by: str = "trace") -> list[ImportedSession]:
    imp = load_importer()
    payload = to_bytes(rows if rows is not None else policy_rows())
    items = list(imp.parse(payload, {"group_by": group_by}))
    assert all(isinstance(i, ImportedSession) for i in items), items
    return items  # type: ignore[return-value]


def to_bytes(rows: list[dict[str, Any]]) -> bytes:
    from kura_kitaru_support import to_jsonl
    return to_jsonl(rows)


def session_id(session: ImportedSession) -> uuid.UUID:
    return uuid.uuid5(uuid.NAMESPACE_URL, f"kitaru-session:{session.external_id}")


def session_view(session: ImportedSession) -> SessionView:
    """What a Kitaru worker hands an evaluator: the stored session and its nodes by start time."""
    sid, now = session_id(session), datetime.now(UTC)
    nodes = []
    for i, node in enumerate(flatten_nodes(session.nodes)):
        data = node.model_dump()
        data.pop("parent_index", None)
        data.setdefault("links", [])
        nodes.append(SessionNodeResponse(**{k: v for k, v in data.items() if k in SessionNodeResponse.model_fields},
                                         id=uuid.UUID(int=10_000 + i), session_id=sid))
    nodes.sort(key=lambda n: (n.started_at, n.id))  # Kitaru's order: started_at, then node id
    detail = SessionDetailResponse(
        created=now, updated=now, owner_id=OWNER, id=sid, agent_id=AGENT, number=1, origin=SessionOrigin.IMPORTED,
        status=session.status, metadata=session.metadata, llm_call_count=0, tool_call_count=0,
        inputs=session.inputs, outputs=session.outputs, external_id=session.external_id, imported_from="kura",
        started_at=session.started_at, ended_at=session.ended_at)
    return SessionView(session=detail, nodes=nodes)


def kitaru_results(sessions: list[ImportedSession], checks: list[dict[str, Any]] = CHECKS
                   ) -> list[tuple[ImportedSession, dict[str, Any], Any]]:
    """`(session, check, EvaluationResult)` for every check and session, from Kitaru's own code."""
    out = []
    for session in sessions:
        view = session_view(session)
        for check in checks:
            for result in EVALUATORS[check["evaluator"]](view, **check["params"]):
                out.append((session, check, result))
    return out


def kitaru_failures(sessions: list[ImportedSession]) -> dict[tuple[str, str], set[str]]:
    """`(check name, result name) -> external ids of sessions where Kitaru says passed=False`."""
    failures: dict[tuple[str, str], set[str]] = {(c, r): set() for c, rs in RESULTS.items() for r in rs}
    for session, check, result in kitaru_results(sessions):
        key = (check["name"], result.name)
        if key in failures:
            assert result.passed is not None, (session.external_id, key)  # every fixture session is complete
            if result.passed is False:
                failures[key].add(session.external_id)
    return failures


def snapshot_from(sessions: list[ImportedSession], *, run_id: str | None = JOB_ID, evaluator_version: int = 3,
                  minutes: int = 0) -> dict[str, Any]:
    """A `kitaru-evaluations/v1` snapshot of tool-policy results, shaped like Kitaru's API responses."""
    evaluations, created = [], datetime(2026, 12, 3, tzinfo=UTC) + timedelta(minutes=minutes)
    for i, (session, check, result) in enumerate(kitaru_results(sessions, CHECKS[:1])):
        evaluations.append({
            "id": str(uuid.uuid5(uuid.NAMESPACE_URL, f"{run_id}:{session.external_id}:{result.name}:{minutes}")),
            "session_id": str(session_id(session)), "task_id": str(uuid.UUID(int=500 + i)), "owner_id": str(OWNER),
            "created": (created + timedelta(seconds=i)).isoformat(), "updated": created.isoformat(),
            "evaluator_name": check["evaluator"], "evaluator_version": evaluator_version,
            "evaluator_version_id": str(uuid.UUID(int=900)), "evaluator_params": check["params"],
            "name": result.name, "data_type": result.data_type.value, "score": result.score, "value": result.value,
            "explanation": result.explanation, "passed": result.passed, "min_score": result.min_score,
            "max_score": result.max_score, "target_score": result.target_score})
    sessions_json = [{"id": str(session_id(s)), "agent_id": str(AGENT), "external_id": s.external_id,
                      "imported_from": "kura", "metadata": s.metadata, "status": s.status.value,
                      "origin": "imported", "number": 1} for s in sessions]
    snapshot: dict[str, Any] = {"format": "kitaru-evaluations/v1", "evaluations": evaluations,
                                "sessions": sessions_json}
    if run_id is not None:
        snapshot["run_id"] = run_id
    return snapshot


# --------------------------------------------------------- Kura rule reference


def _pred(span: dict[str, Any], pred: dict[str, Any]) -> bool:
    return all(str(span.get(k) or "").lower() == str(v).lower() for k, v in pred.items())


def _pattern_matches(steps: list[dict[str, Any]], pattern: dict[str, Any]) -> bool:
    """Backtracking reading of the step-pattern subset the exporter emits."""
    steps = [s for s in steps if _pred(s, pattern.get("among", {}))]
    elements = pattern["sequence"]

    def match(e: int, i: int) -> bool:
        if e == len(elements):
            return not pattern.get("anchor_end") or i == len(steps)
        el = elements[e]
        lo = el.get("min", 1)
        hi = len(steps) if el.get("or_more") else el.get("max", lo)
        run = 0
        while run < hi and i + run < len(steps) and _pred(steps[i + run], el["step"]):
            run += 1
        return any(match(e + 1, i + k) for k in range(run, lo - 1, -1))

    starts = [0] if pattern.get("anchor_start") else range(len(steps) + 1)
    return any(match(0, i) for i in starts)


def reference_matches(spans: list[dict[str, Any]], traces: dict[str, Any]) -> bool:
    spans = sorted(spans, key=lambda s: (s["start_time_ms"], s["parent_span_id"] is not None, s["span_id"]))
    if "any_node" in traces and not any(_pred(s, traces["any_node"]) for s in spans):
        return False
    if "no_node" in traces and any(_pred(s, traces["no_node"]) for s in spans):
        return False
    if "sequence" in traces:
        it = iter(spans)
        if not all(any(_pred(s, p) for s in it) for p in traces["sequence"]):
            return False
    return "step_pattern" not in traces or _pattern_matches(spans, traces["step_pattern"])


def reference_verdicts(rows: list[dict[str, Any]], spec: dict[str, Any]) -> set[str]:
    """Trace ids an exported rule calls a violation (independent of the Kura binary)."""
    by_trace: dict[str, list[dict[str, Any]]] = {}
    for row in rows:
        by_trace.setdefault(row["trace_id"], []).append(row)
    bad = set()
    for trace, spans in by_trace.items():
        matched = reference_matches(spans, spec["traces"])
        if matched == (spec["match_means"] == "violation"):
            bad.add(trace)
    return bad
