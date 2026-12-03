"""Live-mode tests for `examples/kura_kitaru_importer.py` (`fetch` against Kura's HTTP API).

`MockKura` covers paging, auth, retries and the change feed deterministically; the
`real_kura` tests run the same flows against the Kura binary when one is available
(`.cache/.bin/kura` or `KURA_BIN`) and skip otherwise.
"""

from __future__ import annotations

import asyncio
import json
from typing import Any

import httpx
import pytest
from kitaru.task.importer import ImportedSession, call_fetcher, call_parser
from kura_kitaru_support import (
    ADMIN_TOKEN,
    BASE_MS,
    READ_TOKEN,
    T1,
    T3,
    THREAD_A,
    THREAD_B,
    MockKura,
    fixture_bytes,
    fixture_rows,
    ingest_fixture_spans,
    kura_binary,
    load_importer,
    real_kura,
    ulid,
)

imp = load_importer()
T2 = next(r["trace_id"] for r in fixture_rows() if r["turn_index"] == 1)
EPOCH = "1970-01-01T00:00:00Z"


@pytest.fixture(autouse=True)
def _env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(imp.TOKEN_ENV, READ_TOKEN)
    monkeypatch.delenv(imp.BASE_URL_ENV, raising=False)


def fetch(query: dict[str, Any]) -> list[bytes]:
    async def collect() -> list[bytes]:
        return [p async for p in call_fetcher(imp.importer.fetch, query)]  # the worker's fetch loop

    return asyncio.run(collect())


def sessions_from(payloads: list[bytes], **params: str) -> list[ImportedSession]:
    async def collect() -> list[ImportedSession]:
        out = []
        for payload in payloads:
            out += [i async for i in call_parser(imp.importer.parse, payload, params)]
        return out

    items = asyncio.run(collect())
    assert all(isinstance(i, ImportedSession) for i in items), items
    return items  # type: ignore[return-value]


def trace_ids(payloads: list[bytes]) -> list[str]:
    rows = [json.loads(line) for p in payloads for line in p.decode().splitlines()]
    return list(dict.fromkeys(r["trace_id"] for r in rows if "trace_id" in r))


def comparable(sessions: list[ImportedSession]) -> list[dict[str, Any]]:
    dumped = [s.model_dump(mode="json") for s in sessions]
    for session in dumped:
        for n in session["nodes"]:
            n["metadata"].pop("kura.arrival_time_ms")  # set by the server for OTLP spans
    return dumped


# ------------------------------------------------------------------------- mock


def test_export_mode_pages_with_cursor_and_sends_bearer_token() -> None:
    with MockKura(fixture_rows()) as kura:
        payloads = fetch({"base_url": kura.url, "since": EPOCH, "until": "2030-01-01T00:00:00Z",
                          "q": "agent:planner OR agent:summarizer", "page_limit": 1})
    exports = [r for r in kura.requests if r["path"] == "/v1/export"]
    assert [r["body"]["cursor"] for r in exports] == ["", "1", "2"]
    assert all(r["auth"] == f"Bearer {READ_TOKEN}" for r in kura.requests)
    assert exports[0]["body"]["q"] == "(agent:planner OR agent:summarizer) AND start:>=0 AND start:<1893456000000"
    assert exports[0]["body"]["limit"] == 1 and exports[0]["body"]["format"] == "jsonl"
    assert len(payloads) == 2  # one payload per thread, every trace of a thread together
    sessions = sessions_from(payloads)
    assert [s.external_id for s in sessions] == [THREAD_A, THREAD_B]
    assert comparable(sessions) == comparable(sessions_from([fixture_bytes()]))
    assert [s.external_id for s in sessions_from(payloads, group_by="trace")] == [T1, T2, T3]


def test_export_by_trace_ids() -> None:
    with MockKura(fixture_rows()) as kura:
        payloads = fetch({"base_url": kura.url, "trace_ids": [T3, T3, T1]})
    body = next(r["body"] for r in kura.requests if r["path"] == "/v1/export")
    assert body["trace_ids"] == [T3, T1] and "q" not in body
    assert trace_ids(payloads) == [T1, T3]


def test_missing_or_wrong_token_fails_with_a_clear_message(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(imp.TOKEN_ENV)
    with MockKura(fixture_rows()) as kura, pytest.raises(Exception, match=imp.TOKEN_ENV):
        fetch({"base_url": kura.url, "since": EPOCH})
    assert kura.requests[0]["auth"] is None


def test_base_url_comes_from_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    with MockKura(fixture_rows()) as kura:
        monkeypatch.setenv(imp.BASE_URL_ENV, kura.url + "/")
        assert len(fetch({"since": EPOCH})) == 2


def test_rate_limited_requests_are_retried() -> None:
    with MockKura(fixture_rows(), rate_limit_first=2) as kura:
        assert len(fetch({"base_url": kura.url, "since": EPOCH})) == 2
    assert len(kura.requests) == 3


def test_changes_mode_walks_the_feed_then_exports_whole_traces(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(imp, "CHANGES_PAGE_LIMIT", 3)
    with MockKura(fixture_rows()) as kura:
        payloads = fetch({"base_url": kura.url, "mode": "changes", "since": "2025-12-03T13:50:00Z",
                          "q": "status:error", "settled_for_ms": 5000})
    feed = [r for r in kura.requests if r["path"] == "/v1/changes"]
    since_ms = 1_764_769_800_000
    assert feed[0]["query"]["after"] == [f"p1.{since_ms - 1}.{imp.MAX_ULID}.{imp.MAX_ULID}"]
    assert feed[0]["query"]["q"] == ["status:error"] and feed[0]["query"]["settled_for_ms"] == ["5000"]
    assert [r["query"]["limit"] for r in feed] == [["3"]] * 4
    assert feed[1]["query"]["after"] == [kura.feed[2][0]]  # resumes from the last position
    export = next(r["body"] for r in kura.requests if r["path"] == "/v1/export")
    assert export["trace_ids"] == [T3, T1, T2]  # feed order: every touched trace, exported whole
    assert {s.external_id for s in sessions_from(payloads)} == {THREAD_A, THREAD_B}


def test_changes_mode_resumes_after_a_position_and_stops_at_until() -> None:
    rows = fixture_rows()
    with MockKura(rows) as kura:
        after = kura.feed[2][0]  # the last thread B span
        until_ms = int(kura.feed[8][0].split(".")[1])  # T2's first span
        query = {"base_url": kura.url, "mode": "changes", "since": EPOCH, "after": after,
                 "until": f"{until_ms / 1000:.3f}"}
        assert trace_ids(fetch(query)) == [T1]
        assert trace_ids(fetch({**query, "until": None})) == [T1, T2]


def test_expand_threads_fetches_the_rest_of_each_thread() -> None:
    with MockKura(fixture_rows()) as kura:
        payloads = fetch({"base_url": kura.url, "trace_ids": [T1], "expand_threads": True})
    assert any(r["path"] == f"/v1/threads/{THREAD_A}" and r["query"] == {"detail": ["true"]} for r in kura.requests)
    assert trace_ids(payloads) == [T1, T2]
    assert len(sessions_from(payloads)[0].nodes) == 7


def test_include_annotations_attaches_kura_scores() -> None:
    annotations = [{"id": "x1", "trace_id": T1, "span_id": None, "thread_id": None, "key": "correctness",
                    "score": 0.4, "label": None, "comment": None, "source": "judge", "created_at_ms": BASE_MS},
                   {"id": "x2", "trace_id": None, "span_id": None, "thread_id": THREAD_A, "key": "resolved",
                    "score": None, "label": "no", "comment": None, "source": "human", "created_at_ms": BASE_MS}]
    with MockKura(fixture_rows(), annotations=annotations) as kura:
        payloads = fetch({"base_url": kura.url, "since": EPOCH, "include_annotations": True})
    trip = next(s for s in sessions_from(payloads) if s.external_id == THREAD_A)
    assert [a["id"] for a in trip.metadata["kura.annotations"]] == ["x1", "x2"]


@pytest.mark.parametrize("query, message", [
    ({"mode": "changes", "trace_ids": ["x"]}, "trace_ids cannot be combined"),
    ({"since": EPOCH, "after": "p1.0.x.y"}, "after only applies"),
    ({"trace_ids": ["x"], "q": "status:error"}, "q cannot be combined"),
    ({"since": EPOCH, "project_id": "p"}, "project_id"),
    ({"q": "status:error"}, "since is required"),
])
def test_bad_queries_are_rejected(query: dict[str, Any], message: str) -> None:
    with pytest.raises(Exception, match=message):
        fetch(query)


# ------------------------------------------------------------------- real Kura

needs_kura = pytest.mark.skipif(kura_binary() is None, reason="no Kura binary (.cache/.bin/kura or KURA_BIN)")
BIG_PROMPT = "long shared context. " * 50_000  # ~1 MB


@pytest.fixture(scope="module")
def kura_url():
    binary = kura_binary()
    assert binary is not None
    big = {"trace_id": ulid(10, 4), "span_id": ulid(24, 1), "parent_span_id": None, "thread_id": "thread-big-004",
           "turn_index": 0, "agent": "summarizer", "name": "agent.run", "span_type": "llm", "status": "ok",
           "model": "example-model-1", "start_time_ms": BASE_MS + 90_000, "end_time_ms": BASE_MS + 95_000,
           "arrival_time_ms": BASE_MS + 95_100, "input_tokens": 250_000, "output_tokens": 10, "cost_usd": 0.5,
           "prompt": BIG_PROMPT, "completion": "Done."}
    with real_kura(binary) as url:
        ingest_fixture_spans(url, [big])
        annotations = [{"trace_id": T1, "key": "correctness", "score": 0.9, "source": "judge"},
                       {"thread_id": THREAD_B, "key": "resolved", "label": "yes", "source": "human"}]
        httpx.post(f"{url}/v1/annotations", json=annotations,
                   headers={"Authorization": f"Bearer {ADMIN_TOKEN}"}, timeout=30).raise_for_status()
        yield url


@needs_kura
def test_real_kura_export_matches_the_committed_fixture(kura_url: str) -> None:
    payloads = fetch({"base_url": kura_url, "since": EPOCH, "page_limit": 1})
    sessions = sessions_from(payloads)
    assert [s.external_id for s in sessions] == [THREAD_A, THREAD_B, "thread-big-004"]
    assert comparable(sessions[:2]) == comparable(sessions_from([fixture_bytes()]))
    big = sessions[2].nodes[0]
    assert big.inputs == {"prompt": BIG_PROMPT} and big.tokens.input_tokens == 250_000


@needs_kura
def test_real_kura_query_filter_selects_only_matching_traces(kura_url: str) -> None:
    payloads = fetch({"base_url": kura_url, "since": EPOCH, "q": "tool_name:book_hotel"})
    assert trace_ids(payloads) == [T2]
    assert trace_ids(fetch({"base_url": kura_url, "since": EPOCH, "q": "tool_name:book_hotel",
                            "expand_threads": True})) == [T1, T2]


@needs_kura
def test_real_kura_change_feed(kura_url: str) -> None:
    query = {"base_url": kura_url, "mode": "changes", "since": EPOCH, "settled_for_ms": 0}
    assert set(trace_ids(fetch(query))) == {T1, T2, T3, ulid(10, 4)}
    assert trace_ids(fetch({**query, "q": "status:error"})) == [T2]
    assert trace_ids(fetch({**query, "since": "2100-01-01T00:00:00Z"})) == []


@needs_kura
def test_real_kura_annotations_and_auth(kura_url: str, monkeypatch: pytest.MonkeyPatch) -> None:
    sessions = sessions_from(fetch({"base_url": kura_url, "trace_ids": [T1, T3], "include_annotations": True}))
    keys = {s.external_id: [a["key"] for a in s.metadata.get("kura.annotations", [])] for s in sessions}
    assert keys == {THREAD_A: ["correctness"], THREAD_B: ["resolved"]}
    monkeypatch.delenv(imp.TOKEN_ENV)
    with pytest.raises(Exception, match=imp.TOKEN_ENV):
        fetch({"base_url": kura_url, "since": EPOCH})
