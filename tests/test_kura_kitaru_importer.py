"""File-mode tests for `examples/kura_kitaru_importer.py` (`parse` over Kura JSONL exports).

`tests/fixtures/kura_export.jsonl` is a real `POST /v1/export` from the Kura binary
(regenerate with `uv run --extra dev python tests/kura_kitaru_support.py`).
"""

from __future__ import annotations

import asyncio
import copy
import json
import random
import uuid

import pytest
from kitaru.api_models.v1.session import SessionOrigin
from kitaru.api_models.v1.session_node import NodeStatus, NodeType
from kitaru.task.importer import (
    FetchingImporter,
    ImportFailure,
    ImportedSession,
    call_parser,
    flatten_nodes,
    session_request,
)
from kitaru.task.plugins import load_plugin_entrypoint
from kura_kitaru_support import (
    MISSING_PARENT,
    SCRIPT,
    T1,
    T3,
    THREAD_A,
    THREAD_B,
    fixture_bytes,
    fixture_rows,
    load_importer,
    to_jsonl,
    ulid,
)

imp = load_importer()

WIRE_KEYS = {
    "trace_id", "span_id", "parent_span_id", "thread_id", "turn_index", "agent", "name", "span_type",
    "status", "model", "provider", "tool_name", "start_time_ms", "end_time_ms", "arrival_time_ms",
    "input_tokens", "output_tokens", "cost_usd", "prompt", "completion", "tool_io_text", "attributes_json",
}


def parse(payload: bytes, **params: str) -> tuple[list[ImportedSession], list[ImportFailure]]:
    items = list(imp.parse(payload, params))
    return ([i for i in items if isinstance(i, ImportedSession)], [i for i in items if isinstance(i, ImportFailure)])


def by_id(sessions: list[ImportedSession]) -> dict[str, ImportedSession]:
    return {s.external_id: s for s in sessions}


def a(n: int) -> str:
    """Span `n` of trace T1 (thread A, turn 0)."""
    return ulid(21, n)


def b(n: int) -> str:
    """Span `n` of trace T3 (thread B)."""
    return ulid(23, n)


def node(session: ImportedSession, span_id: str):
    return next(n for n in session.nodes if n.metadata["kura.span_id"] == span_id)


def test_fixture_is_a_real_kura_export() -> None:
    rows = fixture_rows()
    assert len(rows) == 10
    assert all(set(r) == WIRE_KEYS for r in rows)
    assert {r["thread_id"] for r in rows} == {THREAD_A, THREAD_B}


def test_entrypoints_match_kitaru_loading() -> None:
    # The worker loads a registered script exactly like this.
    loaded = load_plugin_entrypoint(SCRIPT, "importer", "Importer")
    assert isinstance(loaded, FetchingImporter)
    assert callable(load_plugin_entrypoint(SCRIPT, "parse", "Importer"))


def test_one_session_per_thread_with_each_trace_as_a_turn() -> None:
    sessions, failures = parse(fixture_bytes())
    assert failures == []
    assert [s.external_id for s in sessions] == [THREAD_A, THREAD_B]  # oldest first
    trip = by_id(sessions)[THREAD_A]
    traces = trip.metadata["kura.trace_ids"]
    assert len(traces) == 2 and traces[0] == T1  # turn 0 before turn 1
    assert [n.trace_id for n in trip.nodes][:5] == [T1] * 5
    assert {n.trace_id for n in trip.nodes[5:]} == {traces[1]}
    assert [n.metadata["kura.turn_index"] for n in trip.nodes] == [0] * 5 + [1] * 2
    assert trip.name == THREAD_A
    assert trip.inputs == {"prompt": "Plan a 3-day trip to Delft."} and trip.input_text_selector == "/prompt"
    assert trip.outputs == {"completion": "Sorry, booking failed."} and trip.output_text_selector == "/completion"
    assert trip.started_at.timestamp() * 1000 == min(r["start_time_ms"] for r in fixture_rows()
                                                     if r["thread_id"] == THREAD_A)
    assert trip.metadata["kura.grouping"] == "thread"
    assert trip.metadata["kura.agents"] == ["planner", "researcher"]
    assert trip.framework is None


def test_group_by_trace_gives_one_session_per_trace() -> None:
    sessions, _ = parse(fixture_bytes(), group_by="trace")
    assert len(sessions) == 3
    first = by_id(sessions)[T1]
    assert first.name == "agent.run" and first.metadata["kura.thread_id"] == THREAD_A
    assert {n.trace_id for n in first.nodes} == {T1}


def test_field_mapping_for_llm_nodes() -> None:
    trip = by_id(parse(fixture_bytes())[0])[THREAD_A]
    llm = node(trip, a(2))
    assert llm.node_type is NodeType.LLM_CALL and llm.status is NodeStatus.COMPLETED
    assert llm.model == "example-model-1" and llm.model_provider == "example-provider"
    assert llm.requested_model is None  # Kura keeps one model column; request vs response is unknown
    assert llm.tokens is not None and (llm.tokens.input_tokens, llm.tokens.output_tokens) == (1200, 300)
    assert str(llm.cost) == "0.0042"
    assert llm.inputs == {"prompt": "system: You plan trips.\nuser: Plan a 3-day trip to Delft."}
    assert llm.outputs == {"completion": "I will search hotels, then ask the researcher."}
    assert (llm.input_text_selector, llm.output_text_selector) == ("/prompt", "/completion")
    assert llm.attributes == {"gen_ai.operation.name": "chat", "gen_ai.request.temperature": 0.2}
    assert llm.metadata["kura.span_type"] == "llm" and llm.metadata["kura.thread_id"] == THREAD_A


def test_tool_io_text_is_kept_whole_and_flagged() -> None:
    trip = by_id(parse(fixture_bytes())[0])[THREAD_A]
    tool = node(trip, a(3))
    assert tool.node_type is NodeType.TOOL_CALL and tool.tool_name == "search_hotels"
    assert tool.inputs is None  # no fake split of arguments out of the combined column
    assert tool.outputs == {"tool_io_text": 'args: {"city": "Delft"}\nresult: [{"name": "Canal View", "price": 120}]'}
    assert tool.output_text_selector == "/tool_io_text"
    assert tool.metadata["kura.tool_io_combined"] is True
    assert tool.tokens is None and tool.cost is None  # Kura stores "not reported" as 0


def test_nested_sub_agent_spans() -> None:
    trip = by_id(parse(fixture_bytes())[0])[THREAD_A]
    root, handoff, inner = node(trip, a(1)), node(trip, a(4)), node(trip, a(5))
    assert root.node_type is NodeType.SPAN and root.parent_external_id is None  # root agent is not a sub-agent
    assert handoff.node_type is NodeType.SUBAGENT_CALL and handoff.subagent_id == "researcher"
    assert handoff.parent_external_id == root.external_id
    assert inner.node_type is NodeType.LLM_CALL and inner.parent_external_id == handoff.external_id


def test_failed_tool_call_from_otlp_exception_event() -> None:
    trip = by_id(parse(fixture_bytes())[0])[THREAD_A]
    turn_two = [n for n in trip.nodes if n.metadata["kura.turn_index"] == 1]
    root, tool = turn_two
    assert tool.node_type is NodeType.TOOL_CALL and tool.tool_name == "book_hotel"
    assert tool.status is NodeStatus.FAILED and tool.error == "TimeoutError: booking API timed out after 4s"
    assert tool.outputs["tool_io_text"].startswith('args: {"hotel": "Canal View", "nights": 3}\nexception: ')
    assert root.status is NodeStatus.FAILED and root.error == "Kura span status: error"
    assert trip.status == "failed" and trip.error.endswith("Kura span status: error")
    assert by_id(parse(fixture_bytes())[0])[THREAD_B].status == "completed"


def test_missing_parent_becomes_a_root_with_provenance() -> None:
    misc = by_id(parse(fixture_bytes())[0])[THREAD_B]
    orphan = node(misc, b(3))
    assert orphan.parent_external_id is None
    assert orphan.metadata["kura.missing_parent_span_id"] == MISSING_PARENT
    assert misc.metadata["kura.missing_parent_spans"] == 1
    assert not any(n.parent_external_id == MISSING_PARENT for n in misc.nodes)
    flatten_nodes(misc.nodes)


def test_unknown_span_type_and_status() -> None:
    misc = by_id(parse(fixture_bytes())[0])[THREAD_B]
    retriever, evaluator = node(misc, b(2)), node(misc, b(3))
    assert retriever.node_type is NodeType.SPAN and retriever.status is NodeStatus.COMPLETED
    assert retriever.metadata["kura.span_type"] == "retriever" and retriever.metadata["kura.status"] == "cancelled"
    assert retriever.metadata["kura.span_type_unrecognized"] is True
    assert retriever.metadata["kura.status_unrecognized"] is True
    assert evaluator.node_type is NodeType.SPAN and evaluator.metadata["kura.span_type_unrecognized"] is True
    assert "kura.status_unrecognized" not in evaluator.metadata
    assert misc.status == "completed"


def test_status_mapping_table() -> None:
    assert imp._node_status("ok") == (NodeStatus.COMPLETED, True)
    assert imp._node_status("UNSET") == (NodeStatus.COMPLETED, True)
    assert imp._node_status("error") == (NodeStatus.FAILED, True)
    assert imp._node_status("Timeout") == (NodeStatus.FAILED, True)
    assert imp._node_status("whatever") == (NodeStatus.COMPLETED, False)


def test_repeated_span_is_deduplicated_with_kura_winner_rule() -> None:
    rows = fixture_rows()
    target = next(r for r in rows if r["span_id"] == a(2))
    loser = {**target, "completion": "stale copy", "arrival_time_ms": target["arrival_time_ms"] - 5}
    winner = {**target, "completion": "newer copy", "arrival_time_ms": target["arrival_time_ms"] + 5}
    sessions, failures = parse(to_jsonl([winner, *rows, loser]))
    assert failures == []
    trip = by_id(sessions)[THREAD_A]
    flatten_nodes(trip.nodes)  # would raise on a repeated external id
    assert len(trip.nodes) == 7
    llm = node(trip, a(2))
    assert llm.outputs["completion"] == "newer copy"
    assert llm.metadata["kura.duplicate_copies_dropped"] == 2
    assert trip.metadata["kura.duplicate_spans_dropped"] == 2
    assert by_id(sessions)[THREAD_B].metadata["kura.duplicate_spans_dropped"] == 0


def test_dedup_tie_breaks_on_end_time_then_last_line() -> None:
    rows = fixture_rows()
    target = next(r for r in rows if r["span_id"] == b(2))
    later_end = {**target, "end_time_ms": target["end_time_ms"] + 1, "name": "later end"}
    same = {**target, "name": "last line"}
    misc = by_id(parse(to_jsonl([later_end, *rows]))[0])[THREAD_B]
    assert node(misc, b(2)).name == "later end"
    misc = by_id(parse(to_jsonl([*rows, same]))[0])[THREAD_B]
    assert node(misc, b(2)).name == "last line"


def test_very_large_prompt_passes_through_unchanged() -> None:
    rows = fixture_rows()
    big = "context " * 400_000  # 3.2 MB
    for r in rows:
        if r["span_id"] == a(2):
            r["prompt"] = big
    trip = by_id(parse(to_jsonl(rows))[0])[THREAD_A]
    assert node(trip, a(2)).inputs == {"prompt": big}
    assert len(trip.model_dump_json()) > 3_000_000


def test_node_order_and_parent_links_match_the_kura_trace() -> None:
    rows = fixture_rows()
    for session in parse(fixture_bytes())[0]:
        seen: set[str] = set()
        for n in session.nodes:
            assert n.parent_external_id is None or n.parent_external_id in seen  # parent first
            seen.add(n.external_id)
            source = next(r for r in rows if r["span_id"] == n.metadata["kura.span_id"] and r["trace_id"] == n.trace_id)
            expected = None if source["parent_span_id"] == MISSING_PARENT else source["parent_span_id"]
            assert n.parent_external_id == expected
            assert n.external_id == source["span_id"]
        assert [r.external_id for r in flatten_nodes(session.nodes)] == [n.external_id for n in session.nodes]
    trip = by_id(parse(fixture_bytes())[0])[THREAD_A]
    # Depth first, siblings by start time: root, llm, tool, handoff, handoff's llm.
    assert [n.external_id[-1] for n in trip.nodes[:5]] == ["1", "2", "3", "4", "5"]


def test_importing_the_same_export_twice_is_idempotent() -> None:
    first, _ = parse(fixture_bytes())
    shuffled = fixture_rows()
    random.Random(7).shuffle(shuffled)
    second, _ = parse(to_jsonl(shuffled))
    assert [s.external_id for s in first] == [s.external_id for s in second]
    assert [s.model_dump(mode="json") for s in first] == [s.model_dump(mode="json") for s in second]
    # Kitaru (>= 0.24) skips a session whose (imported_from, external_id, agent_id) already exists.
    agent = uuid.uuid4()
    store: set[tuple[str | None, str, uuid.UUID | None]] = set()
    created = []
    for run in (first, second):
        for session in run:
            request = session_request(session, agent, imp.PROVIDER, SessionOrigin.IMPORTED)
            key = (request.imported_from, request.external_id, request.agent_id)
            if key not in store:
                store.add(key)
                created.append(key)
    assert created == [("kura", THREAD_A, agent), ("kura", THREAD_B, agent)]


def test_snapshot_external_id_changes_only_when_the_thread_changes() -> None:
    sessions, _ = parse(fixture_bytes(), external_id_mode="snapshot")
    again, _ = parse(fixture_bytes(), external_id_mode="snapshot")
    assert [s.external_id for s in sessions] == [s.external_id for s in again]
    assert all(s.external_id.split("@")[0] in (THREAD_A, THREAD_B) for s in sessions)
    rows = fixture_rows()
    new_turn = {**copy.deepcopy(rows[0]), "trace_id": ulid(10, 77), "span_id": ulid(27, 1), "turn_index": 2}
    grown, _ = parse(to_jsonl([*rows, new_turn]), external_id_mode="snapshot")
    old_misc = next(s.external_id for s in sessions if s.external_id.startswith(THREAD_B))
    new_misc = next(s.external_id for s in grown if s.external_id.startswith(THREAD_B))
    assert old_misc != new_misc
    assert {s.external_id for s in sessions if s.external_id.startswith(THREAD_A)} == \
        {s.external_id for s in grown if s.external_id.startswith(THREAD_A)}


def test_malformed_row_with_a_known_thread_poisons_only_its_session() -> None:
    rows = fixture_rows()
    broken = {**rows[0], "start_time_ms": "yesterday"}  # a thread B row
    sessions, failures = parse(to_jsonl(rows) + (json.dumps(broken) + "\n").encode())
    assert [s.external_id for s in sessions] == [THREAD_A]
    assert [f.line for f in failures] == [11, 11]
    assert failures[0].external_id == THREAD_B and "start_time_ms" in failures[0].error
    assert failures[1].external_id == THREAD_B and "session skipped" in failures[1].error


@pytest.mark.parametrize("bad_line", [b"not json", b"[1, 2]", b'{"thread_id": "", "trace_id": ""}'])
def test_line_with_unknown_session_fails_the_whole_payload(bad_line: bytes) -> None:
    sessions, failures = parse(to_jsonl(fixture_rows()) + bad_line + b"\n")
    assert sessions == [] and [(f.line, f.external_id) for f in failures] == [(11, None)]
    assert "no session from this payload" in failures[0].error


@pytest.mark.parametrize("group_by", ["thread", "trace"])
def test_truncated_export_yields_no_partial_session(group_by: str) -> None:
    root, child = (next(r for r in fixture_rows() if r["span_id"] == a(n)) for n in (1, 2))
    payload = to_jsonl([root]) + json.dumps(child)[:60].encode() + b"\n"  # cut off mid-record
    sessions, failures = parse(payload, group_by=group_by)
    assert sessions == [] and len(failures) == 1 and failures[0].line == 2 and failures[0].external_id is None


def test_unicode_line_separators_inside_a_prompt_do_not_split_the_record() -> None:
    prompt = "Plan a trip.\u2028Then book it.\u2029Thanks"
    rows = [{**r, "prompt": prompt} if r["span_id"] == a(1) else r for r in fixture_rows()]
    payload = to_jsonl(rows)
    assert "\u2028".encode() in payload  # written raw, as Kura writes it
    sessions, failures = parse(payload)
    assert failures == [] and node(by_id(sessions)[THREAD_A], a(1)).inputs == {"prompt": prompt}


def test_trace_split_across_thread_ids_stays_whole_with_parent_links() -> None:
    # Root has the OTLP conversation id; the children fell back to Kura's `thread-<trace_id>`.
    rows = [{**r, "thread_id": f"thread-{T1}"} if r["trace_id"] == T1 and r["parent_span_id"] else r
            for r in fixture_rows()]
    sessions, failures = parse(to_jsonl(rows))
    assert failures == [] and [s.external_id for s in sessions] == [THREAD_A, THREAD_B]
    trip = sessions[0]
    assert {n.metadata["kura.span_id"] for n in trip.nodes if n.trace_id == T1} == {a(n) for n in range(1, 6)}
    assert node(trip, a(2)).parent_external_id == node(trip, a(1)).external_id
    assert node(trip, a(2)).metadata["kura.thread_id"] == f"thread-{T1}"  # the raw value is kept
    assert [s.external_id for s in parse(to_jsonl(rows), group_by="trace")[0]][:1] == [T1]


def test_unnamed_agent_under_a_named_parent_is_not_a_sub_agent_call() -> None:
    rows = [{**r, "agent": ""} if r["span_id"] == a(4) else r for r in fixture_rows()]
    handoff = node(by_id(parse(to_jsonl(rows))[0])[THREAD_A], a(4))
    assert handoff.node_type is NodeType.SPAN and handoff.subagent_id is None


def test_span_id_collision_across_traces_is_qualified() -> None:
    rows = fixture_rows()
    clone = {**next(r for r in rows if r["trace_id"] == T3 and r["parent_span_id"] is None),
             "trace_id": "01JF1000000000000000000088", "thread_id": THREAD_B, "start_time_ms": 1_764_770_070_000,
             "end_time_ms": 1_764_770_071_000}
    misc = by_id(parse(to_jsonl([*rows, clone]))[0])[THREAD_B]
    ids = [n.external_id for n in misc.nodes]
    assert len(ids) == len(set(ids))
    assert f"{T3}/{clone['span_id']}" in ids and f"{clone['trace_id']}/{clone['span_id']}" in ids
    child = node(misc, b(2))
    assert child.parent_external_id == f"{T3}/{clone['span_id']}"


def test_parent_cycle_is_cut_instead_of_failing() -> None:
    rows = [r for r in fixture_rows() if r["trace_id"] == T3]
    a, b = rows[1], rows[2]
    a["parent_span_id"], b["parent_span_id"] = b["span_id"], a["span_id"]
    misc = by_id(parse(to_jsonl(rows))[0])[THREAD_B]
    assert misc.metadata["kura.parent_cycle_spans"] == 1
    flatten_nodes(misc.nodes)
    assert len(misc.nodes) == 3


def test_annotation_lines_attach_to_sessions() -> None:
    annotations = [
        {"id": "a1", "trace_id": T1, "span_id": None, "thread_id": None, "key": "correctness", "score": 0.9,
         "label": "pass", "comment": None, "source": "judge", "created_at_ms": 1},
        {"id": "a2", "trace_id": None, "span_id": None, "thread_id": THREAD_B, "key": "frustrated", "score": None,
         "label": "no", "comment": None, "source": "swarm", "created_at_ms": 2},
    ]
    payload = fixture_bytes() + b"".join((json.dumps({"kura_annotation": a}) + "\n").encode() for a in annotations * 2)
    sessions, failures = parse(payload)
    assert failures == []
    assert [a["id"] for a in by_id(sessions)[THREAD_A].metadata["kura.annotations"]] == ["a1"]
    assert [a["id"] for a in by_id(sessions)[THREAD_B].metadata["kura.annotations"]] == ["a2"]
    per_trace = by_id(parse(payload, group_by="trace")[0])
    assert [a["id"] for a in per_trace[T1].metadata["kura.annotations"]] == ["a1"]
    assert "kura.annotations" not in next(s for k, s in per_trace.items() if k not in (T1, T3)).metadata


@pytest.mark.parametrize("params, message", [
    ({"group_by": "span"}, "group_by"),
    ({"external_id_mode": "fresh"}, "external_id_mode"),
    ({"join_on": "x"}, "unknown Kura importer params"),
])
def test_bad_params_raise(params: dict[str, str], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        list(imp.parse(fixture_bytes(), params))


@pytest.mark.parametrize("payload", [b"", b"  \n", b"\xff\xfe"])
def test_empty_or_non_utf8_payload_raises(payload: bytes) -> None:
    with pytest.raises(ValueError):
        list(imp.parse(payload, {}))


def test_worker_parser_loop_accepts_every_item() -> None:
    # `call_parser` is what the Kitaru worker runs; it rejects anything but sessions and failures.
    async def collect() -> list[object]:
        return [item async for item in call_parser(imp.importer.parse, fixture_bytes(), {})]

    items = asyncio.run(collect())
    assert [i.external_id for i in items] == [THREAD_A, THREAD_B]
    for item in items:
        assert isinstance(item, ImportedSession)
        flatten_nodes(item.nodes)
        session_request(item, None, imp.PROVIDER)


def test_cli_dry_run(capsys: pytest.CaptureFixture[str], tmp_path) -> None:
    path = tmp_path / "export.jsonl"
    path.write_bytes(fixture_bytes())
    assert imp.main([str(path), "--group-by", "trace"]) == 0
    lines = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
    assert [line["traces"] for line in lines] == [1, 1, 1]
