"""Unit tests for `examples/kura_kitaru_writeback.py` and `examples/kura_kitaru_rules.py`.

No Kura binary needed: HTTP goes to `httpx.MockTransport` or small local servers.
`tests/test_kura_kitaru_writeback_live.py` repeats the end-to-end checks against Kura.
"""

from __future__ import annotations

import copy
import hashlib
import json
import random
import re
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import httpx
import pytest
from kura_kitaru_writeback_support import (
    CHECKS,
    JOB_ID,
    kitaru_failures,
    kitaru_sessions,
    load_example,
    policy_rows,
    policy_trace,
    reference_verdicts,
    snapshot_from,
)

wb = load_example("kura_kitaru_writeback")
rules = load_example("kura_kitaru_rules")
http = load_example("kura_kitaru_http")
TOKEN = "admin-secret-token-xyz"
RULE_NAME = re.compile(r"^[a-z0-9][a-z0-9_.-]{0,63}$")


@pytest.fixture(autouse=True)
def _env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in ("KURA_URL", "KURA_ADMIN_TOKEN", "KURA_TOKEN", "KURA_ANNOTATE_TOKEN", "KURA_RULES_TOKEN",
                 "KITARU_API_URL", "KITARU_API_KEY", "KITARU_API_TOKEN"):
        monkeypatch.delenv(name, raising=False)


def session(external_id: str = "thread-1", grouping: str | None = "thread", mode: str = "stable",
            imported_from: str = "kura", sid: str = "s1") -> dict[str, Any]:
    metadata = {"kura.external_id_mode": mode} | ({"kura.grouping": grouping} if grouping else {})
    return {"id": sid, "external_id": external_id, "imported_from": imported_from, "metadata": metadata}


def evaluation(eid: str = "e1", sid: str = "s1", name: str = "correctness", **fields: Any) -> dict[str, Any]:
    return {"id": eid, "session_id": sid, "name": name, "evaluator_name": "custom-judge", "evaluator_version": 2,
            "score": 0.25, "value": None, "explanation": "too short", "passed": None,
            "created": "2026-12-03T10:00:00Z", **fields}


def snap(evaluations: list[dict[str, Any]], sessions: list[dict[str, Any]], run_id: str | None = "run-1"
         ) -> dict[str, Any]:
    out: dict[str, Any] = {"format": wb.SNAPSHOT_FORMAT, "evaluations": evaluations, "sessions": sessions}
    if run_id:
        out["run_id"] = run_id
    return out


def plan(evaluations: list[dict[str, Any]], sessions: list[dict[str, Any]], **kwargs: Any):
    s = snap(evaluations, sessions)
    return wb.plan(s, wb.run_id_for(s, None), **kwargs)


# ------------------------------------------------------------- target mapping


def test_thread_and_trace_sessions_map_to_their_kura_target() -> None:
    planned, skips = plan([evaluation("e1", "s1"), evaluation("e2", "s2")],
                          [session("thread-1"), session("01JF4000000000000000000001", "trace", sid="s2")])
    assert skips == []
    assert {p.evaluation_id: p.target.fields() for p in planned} == {
        "e1": {"thread_id": "thread-1"}, "e2": {"trace_id": "01JF4000000000000000000001"}}


def test_snapshot_mode_external_id_drops_its_digest() -> None:
    planned, _ = plan([evaluation()], [session("thread-1@0123456789abcdef", mode="snapshot")])
    assert planned[0].target == wb.Target(thread_id="thread-1")
    _, skips = plan([evaluation()], [session("thread-1@nothex", mode="snapshot")])
    assert "16 hex" in skips[0].reason


def test_sessions_that_cannot_be_mapped_are_skipped_with_a_reason() -> None:
    cases = [(session(imported_from="other-importer"), "not imported from Kura"),
             (session(grouping=None), "kura.grouping"),
             (session(external_id=" padded "), "surrounding spaces")]
    for s, reason in cases:
        planned, skips = plan([evaluation()], [s])
        assert planned == [] and reason in skips[0].reason, (s, skips)
    _, skips = plan([evaluation(sid="missing")], [session()])
    assert skips[0].reason == "session is not in the snapshot"


def test_target_flag_fills_missing_grouping_but_never_overrides_it() -> None:
    planned, _ = plan([evaluation()], [session("01JF4000000000000000000001", grouping=None)], target="trace")
    assert planned[0].target == wb.Target(trace_id="01JF4000000000000000000001")
    _, skips = plan([evaluation()], [session()], target="trace")
    assert "contradicts" in skips[0].reason


def test_node_evaluations_target_one_span() -> None:
    trace = "01JF4000000000000000000001"
    node = {"external_id": "01JF5100000000000000000002", "trace_id": trace}
    planned, _ = plan([evaluation(node=node)], [session("thread-1")])
    assert planned[0].target == wb.Target(trace_id=trace, span_id=node["external_id"])
    # `trace_id/span_id` external ids (span id shared by two traces) and trace sessions need no trace_id field.
    planned, _ = plan([evaluation(node={"external_id": f"{trace}/01JF51"})], [session("thread-1")])
    assert planned[0].target == wb.Target(trace_id=trace, span_id="01JF51")
    planned, _ = plan([evaluation(node={"external_id": "01JF51"})], [session(trace, "trace")])
    assert planned[0].target == wb.Target(trace_id=trace, span_id="01JF51")
    _, skips = plan([evaluation(node={"external_id": "01JF51"})], [session("thread-1")])
    assert "needs a trace_id" in skips[0].reason


def test_real_kitaru_results_map_to_trace_annotations() -> None:
    sessions = kitaru_sessions()
    snapshot = snapshot_from(sessions)
    planned, skips = wb.plan(snapshot, JOB_ID)
    assert skips == []
    assert {p.target.trace_id for p in planned} == {s.external_id for s in sessions}
    assert {p.key for p in planned} == {"tool_name_coverage", "required_tools", "forbidden_tools",
                                        "per_tool_maximums"}
    missing = next(p for p in planned if p.key == "required_tools" and p.target.trace_id == policy_trace(2))
    assert (missing.score, missing.label, missing.source) == (1.0, "fail", "kitaru:kitaru/tool-policy")
    assert missing.comment.splitlines()[0] == (f"kitaru evaluation {missing.evaluation_id} | evaluator "
                                               f"kitaru/tool-policy@3 | run {JOB_ID} | passed=false")


# ---------------------------------------------------- fields and re-evaluation


def test_score_label_and_comment_fields() -> None:
    planned, _ = plan([evaluation("b", score=True, passed=True), evaluation("s", name="tone", score=None,
                                                                            value="polite")], [session()])
    by_id = {p.evaluation_id: p for p in planned}
    assert (by_id["b"].score, by_id["b"].label) == (1.0, "pass")
    assert "| passed=true" in by_id["b"].comment.splitlines()[0]
    assert (by_id["s"].score, by_id["s"].label) == (None, "polite")
    assert by_id["s"].annotation()["comment"].splitlines()[0] == \
        "kitaru evaluation s | evaluator custom-judge@2 | run run-1"


def test_long_values_and_explanations_fit_kura_limits() -> None:
    planned, _ = plan([evaluation(value="v" * 200, explanation="é" * 5000)], [session()])
    item = planned[0]
    assert item.label is None and "value: " + "v" * 200 in item.comment
    assert len(item.comment.encode()) <= wb.MAX_COMMENT_BYTES and item.comment.endswith("full text in Kitaru)")
    assert item.comment.startswith("kitaru evaluation e1 ")
    _, skips = plan([evaluation(name="k" * 129)], [session()])
    assert "128-byte" in skips[0].reason


def test_invalid_evaluations_are_reported_not_written() -> None:
    planned, skips = plan([evaluation(score="high"), evaluation("e2", name="")], [session()])
    assert planned == [] and all(s.reason.startswith("invalid evaluation") for s in skips)


def test_source_mode_controls_whether_versions_replace_each_other() -> None:
    v2, v3 = evaluation("a", evaluator_version=2), evaluation("b", evaluator_version=3)
    by_evaluator = [p.source for s in ([v2], [v3]) for p in plan(s, [session()])[0]]
    assert by_evaluator == ["kitaru:custom-judge", "kitaru:custom-judge"]  # same identity: v3 replaces v2
    versioned = [p.source for s in ([v2], [v3]) for p in plan(s, [session()], source_mode="versioned")[0]]
    assert versioned == ["kitaru:custom-judge@2", "kitaru:custom-judge@3"]  # two identities, side by side
    assert plan([evaluation(evaluator_name=None)], [session()])[0][0].source == "kitaru:manual"
    _, skips = plan([evaluation(evaluator_version=None)], [session()], source_mode="versioned")
    assert "evaluator_version" in skips[0].reason


def test_two_evaluations_on_one_identity_keep_the_latest() -> None:
    # Two snapshot-mode sessions of one thread both map to thread-1.
    sessions = [session("thread-1@0123456789abcdef", mode="snapshot", sid="old"),
                session("thread-1@fedcba9876543210", mode="snapshot", sid="new")]
    planned, skips = plan([evaluation("late", "new", created="2026-12-03T11:00:00+01:00", score=0.9),
                           evaluation("early", "old", created="2026-12-03T09:30:00Z", score=0.1)], sessions)
    assert [(p.evaluation_id, p.score) for p in planned] == [("late", 0.9)]
    assert skips[0].evaluation_id == "early" and "superseded by evaluation late" in skips[0].reason


# ---------------------------------------------- batching and idempotency keys


def many(n: int) -> dict[str, Any]:
    sessions = [session(f"thread-{i:05d}", sid=f"s{i}") for i in range(n)]
    return snap([evaluation(f"e{i}", f"s{i}") for i in range(n)], sessions, run_id=JOB_ID)


def test_batches_hold_at_most_1000_items_sharing_one_key() -> None:
    planned, _ = wb.plan(many(2500), JOB_ID)
    out = wb.batches(planned, JOB_ID)
    assert [len(body) for _, body in out] == [1000, 1000, 500]
    for key, body in out:
        assert {item["idempotency_key"] for item in body} == {key}
        assert len(key.encode()) <= 128 and key.startswith(f"kitaru:{JOB_ID}:b")
    assert len({key for key, _ in out}) == 3
    with pytest.raises(ValueError):
        wb.batches(planned, JOB_ID, 1001)


def test_same_run_gives_the_same_keys_whatever_the_input_order() -> None:
    snapshot = many(30)
    shuffled = copy.deepcopy(snapshot)
    random.Random(7).shuffle(shuffled["evaluations"])
    random.Random(8).shuffle(shuffled["sessions"])
    first = wb.batches(wb.plan(snapshot, JOB_ID)[0], JOB_ID, 7)
    assert first == wb.batches(wb.plan(shuffled, JOB_ID)[0], JOB_ID, 7)
    changed = copy.deepcopy(snapshot)
    changed["evaluations"][0]["score"] = 0.99
    keys = [k for k, _ in wb.batches(wb.plan(changed, JOB_ID)[0], JOB_ID, 7)]
    assert keys[0] != first[0][0] and keys[1:] == [k for k, _ in first[1:]]


def test_run_id_defaults_and_long_ids_stay_under_128_bytes() -> None:
    snapshot = many(3)
    del snapshot["run_id"]
    assert wb.run_id_for(snapshot, None) == wb.run_id_for(copy.deepcopy(snapshot), None)
    assert wb.run_id_for(snapshot, None).startswith("evals-") and wb.run_id_for(snapshot, "x") == "x"
    key = wb.idempotency_key("a run id with spaces " * 10, 3, [])
    assert len(key) <= 128 and key.startswith("kitaru:sha256-")


def test_snapshot_shape_is_checked() -> None:
    for bad in ([], {"format": "other"}, {"format": wb.SNAPSHOT_FORMAT, "evaluations": {}, "sessions": []},
                {"format": wb.SNAPSHOT_FORMAT, "evaluations": [], "sessions": [], "run_id": 5}):
        with pytest.raises(wb.SnapshotError):
            wb.load_snapshot(bad)


# --------------------------------------------------------- HTTP safety rules


class Recorder:
    """`httpx.MockTransport` handler replaying canned responses and recording requests."""

    def __init__(self, *responses: httpx.Response) -> None:
        self.responses, self.requests = list(responses), []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        return self.responses.pop(0) if len(self.responses) > 1 else self.responses[0]


def kura(recorder: Recorder, sleeps: list[float] | None = None) -> Any:
    return wb.Service("Kura", "http://kura.test", TOKEN, "KURA_ADMIN_TOKEN", "admin role",
                      transport=httpx.MockTransport(recorder), sleep=(sleeps.append if sleeps is not None else
                                                                     lambda _: None))


def test_urls_come_only_from_flags_or_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    assert wb.kura_service(None).base_url == wb.DEFAULT_KURA_URL
    monkeypatch.setenv("KURA_URL", "https://kura.internal:18095/")
    assert wb.kura_service(None).base_url == "https://kura.internal:18095"
    assert wb.kura_service("http://flag.test").base_url == "http://flag.test"
    for bad in ("ftp://x", "http://user:pw@kura.test", "http://kura.test/?a=1", "kura.test"):
        with pytest.raises(http.HTTPFailure):
            wb.kura_service(bad)
    with pytest.raises(http.HTTPFailure, match="KITARU_API_URL"):
        wb.kitaru_service(None)


@pytest.mark.parametrize(("script", "narrow"), [(wb, "KURA_ANNOTATE_TOKEN"), (rules, "KURA_RULES_TOKEN")])
def test_least_privilege_token_wins_and_admin_token_still_works(script: Any, narrow: str,
                                                                monkeypatch: pytest.MonkeyPatch) -> None:
    assert script.kura_service(None).token_env == narrow  # nothing set: the hint names the narrow role
    monkeypatch.setenv("KURA_ADMIN_TOKEN", "admin-1")
    assert (script.kura_service(None).token, script.kura_service(None).token_env) == ("admin-1", "KURA_ADMIN_TOKEN")
    monkeypatch.setenv("KURA_TOKEN", "generic-1")
    assert script.kura_service(None).token == "generic-1"
    monkeypatch.setenv(narrow, "narrow-1")
    service = script.kura_service(None)
    assert (service.token, service.token_env) == ("narrow-1", narrow)
    other = "KURA_RULES_TOKEN" if narrow == "KURA_ANNOTATE_TOKEN" else "KURA_ANNOTATE_TOKEN"
    monkeypatch.delenv(narrow)
    monkeypatch.delenv("KURA_TOKEN")
    monkeypatch.setenv(other, "other-role-1")
    assert script.kura_service(None).token == "admin-1"  # the other script's role is never borrowed


def test_urls_inside_the_snapshot_are_never_used() -> None:
    snapshot = snap([evaluation(kura_url="http://evil.test")], [session() | {"url": "http://evil.test"}])
    snapshot["kura_url"] = snapshot["base_url"] = "http://evil.test"
    planned, _ = wb.plan(snapshot, "run-1")
    recorder = Recorder(httpx.Response(200, text='{"trace_id":"x"}\n'),
                        httpx.Response(200, json={"annotations_added": 1}))
    wb.write(kura(recorder), planned, "run-1")
    assert {r.url.host for r in recorder.requests} == {"kura.test"}
    assert "evil" not in json.dumps(planned[0].annotation())


def test_write_checks_targets_then_posts_batches_with_the_admin_token() -> None:
    planned, _ = wb.plan(many(5), JOB_ID)
    recorder = Recorder(*[httpx.Response(200, text="{}\n")] * 5, httpx.Response(200, json={"annotations_added": 3}))
    report = wb.write(kura(recorder), planned, JOB_ID, batch_size=3)
    gets = [r for r in recorder.requests if r.method == "GET"]
    assert [r.url.path for r in gets] == [f"/v1/threads/thread-{i:05d}" for i in range(5)]
    posts = [json.loads(r.content) for r in recorder.requests if r.method == "POST"]
    assert [len(p) for p in posts] == [3, 2]
    assert all(r.headers["authorization"] == f"Bearer {TOKEN}" for r in recorder.requests)
    assert report["annotations_written"] == 6


def test_targets_erased_in_kura_are_reported_and_not_written() -> None:
    planned, _ = wb.plan(many(2), JOB_ID)
    recorder = Recorder(httpx.Response(404, text="unknown thread"), httpx.Response(200, text="{}\n"),
                        httpx.Response(200, json={"annotations_added": 1}))
    report = wb.write(kura(recorder), planned, JOB_ID)
    assert report["erased_in_kura"] == [{"evaluation_id": "e0", "thread": "thread-00000"}]
    assert [a["thread_id"] for a in json.loads(recorder.requests[-1].content)] == ["thread-00001"]


def test_posts_ask_kura_to_skip_targets_erased_after_the_check() -> None:
    planned, _ = wb.plan(many(2), JOB_ID)
    recorder = Recorder(*[httpx.Response(200, text="{}\n")] * 2,
                        httpx.Response(200, json={"annotations_added": 1, "annotations_skipped": 1}))
    report = wb.write(kura(recorder), planned, JOB_ID)
    post = recorder.requests[-1]
    assert (post.method, post.url.path, dict(post.url.params)) == ("POST", "/v1/annotations", {"skip_missing": "true"})
    assert (report["annotations_written"], report["annotations_skipped"]) == (1, 1)
    assert report["batches"][0]["annotations_skipped"] == 1 and report["erased_in_kura"] == []


def test_rate_limits_are_retried_with_a_finite_bounded_wait() -> None:
    planned, _ = wb.plan(many(1), JOB_ID)
    sleeps: list[float] = []
    recorder = Recorder(httpx.Response(200, text="{}\n"), httpx.Response(429, headers={"Retry-After": "inf"}),
                        httpx.Response(503, headers={"Retry-After": "9999"}), httpx.Response(409),
                        httpx.Response(429, headers={"Retry-After": "soon"}),
                        httpx.Response(200, json={"annotations_added": 1}))
    wb.write(kura(recorder, sleeps), planned, JOB_ID)
    assert sleeps == [1.0, 60.0, 1.0, 1.0]
    endless = Recorder(httpx.Response(429, headers={"Retry-After": "0"}))
    with pytest.raises(http.HTTPFailure, match=r"\(429\)"):
        kura(endless).request(httpx.Client(transport=httpx.MockTransport(endless), base_url="http://kura.test"),
                              "GET", "/x")
    assert len(endless.requests) == 6  # first try + max_retries


def test_tokens_never_appear_in_errors() -> None:
    echo = f"proxy\x1b[31m echo\r\nAuthorization: Bearer {TOKEN}  also {TOKEN} {'x' * 1000}"
    recorder = Recorder(httpx.Response(500, text=echo))
    service = kura(recorder)
    with service.client() as client, pytest.raises(http.HTTPFailure) as failed:
        service.request(client, "POST", "/v1/annotations", json=[])
    message = str(failed.value)
    assert TOKEN not in message and "\x1b" not in message and " " not in message
    assert "[redacted]" in message and message.endswith("(truncated)")
    forbidden = kura(Recorder(httpx.Response(403)))
    with forbidden.client() as client, pytest.raises(http.HTTPFailure, match="KURA_ADMIN_TOKEN") as refused:
        forbidden.request(client, "POST", "/v1/annotations")
    assert TOKEN not in str(refused.value)


def test_control_plane_keys_are_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("KITARU_API_URL", "http://kitaru.test")
    monkeypatch.setenv("KITARU_API_KEY", "ZENPROKEY_abc")
    with pytest.raises(http.HTTPFailure) as failed:
        wb.kitaru_service(None)
    assert "ZENPROKEY_abc" not in str(failed.value)


class _Server:
    """A local HTTP server answering every request with one status and headers."""

    def __init__(self, status: int, headers: dict[str, str] | None = None) -> None:
        self.hits: list[dict[str, str | None]] = []
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args: object) -> None:
                pass

            def _any(self) -> None:
                outer.hits.append({"path": self.path, "auth": self.headers.get("Authorization")})
                self.send_response(status)
                for k, v in (headers or {}).items():
                    self.send_header(k, v)
                self.send_header("Content-Length", "0")
                self.end_headers()

            do_GET = do_POST = do_PUT = _any  # noqa: N815

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()


def test_redirects_are_refused_and_the_target_never_sees_the_token(monkeypatch: pytest.MonkeyPatch) -> None:
    catcher = _Server(200)
    redirector = _Server(307, {"Location": f"{catcher.url}/steal"})
    try:
        monkeypatch.setenv("KURA_ADMIN_TOKEN", TOKEN)
        service = wb.kura_service(redirector.url)
        planned, _ = wb.plan(many(1), JOB_ID)
        with pytest.raises(http.HTTPFailure, match="redirect"):
            wb.write(service, planned, JOB_ID, check_targets=False)
        assert redirector.hits[0]["auth"] == f"Bearer {TOKEN}"
        assert catcher.hits == []
    finally:
        catcher.close()
        redirector.close()


def test_kitaru_job_fetch_reads_tasks_evaluations_and_sessions() -> None:
    def answer(request: httpx.Request) -> httpx.Response:
        path, params = request.url.path, dict(request.url.params)
        if path.endswith("/tasks"):
            if params.get("cursor") == "c2":
                return httpx.Response(200, json={"items": [{"id": "t2"}], "next_cursor": None})
            return httpx.Response(200, json={"items": [{"id": "t1"}], "next_cursor": "c2"})
        if path == "/api/v1/evaluations":
            condition = json.loads(params["filter"])
            assert condition == {"field": "task_id", "op": "in", "value": ["t1", "t2"]}
            return httpx.Response(200, json={"items": [evaluation(session_url="http://evil.test")],
                                             "next_cursor": None})
        return httpx.Response(200, json=session())

    service = wb.Service("Kitaru", "http://kitaru.test", "key", transport=httpx.MockTransport(answer))
    result = wb.fetch_job(service, JOB_ID)
    assert result["run_id"] == JOB_ID and len(result["evaluations"]) == 1 and result["sessions"] == [session()]
    assert wb.plan(wb.load_snapshot(result), JOB_ID)[0][0].target == wb.Target(thread_id="thread-1")


def test_cli_dry_run_needs_no_kura_and_prints_the_batches(tmp_path, capsys) -> None:
    path = tmp_path / "evals.json"
    path.write_text(json.dumps(snapshot_from(kitaru_sessions())))
    assert wb.main(["write", "--from-file", str(path), "--dry-run", "--batch-size", "10",
                    "--kura-url", "http://unreachable.invalid"]) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["run_id"] == JOB_ID and report["planned"] == 32
    assert [len(b["annotations"]) for b in report["batches"]] == [10, 10, 10, 2]


# ------------------------------------------------------------ rule translation


def spec_of(export: Any, suffix: str) -> dict[str, Any]:
    return next(r.spec for r in export.rules if r.spec["name"].endswith(suffix))


def test_tool_policy_translates_to_exact_rules() -> None:
    export = rules.translate(CHECKS[:1], extras={"q": "agent:mailer"})
    tool = {"span_type": "tool"}
    assert [(r.spec["name"], r.result) for r in export.rules] == [
        ("kitaru-email-policy.required.get_approval", "required_tools"),
        ("kitaru-email-policy.forbidden.delete_db", "forbidden_tools"),
        ("kitaru-email-policy.max.send_email", "per_tool_maximums")]
    assert spec_of(export, "required.get_approval")["traces"] == {"no_node": {**tool, "tool_name": "get_approval"}}
    assert spec_of(export, "forbidden.delete_db") | {"description": ""} == {
        "name": "kitaru-email-policy.forbidden.delete_db", "description": "", "match_means": "violation",
        "traces": {"any_node": {**tool, "tool_name": "delete_db"}}, "q": "agent:mailer"}
    assert spec_of(export, "max.send_email")["traces"] == {"step_pattern": {
        "among": {**tool, "tool_name": "send_email"}, "sequence": [{"step": {}, "min": 2, "or_more": True}]}}
    assert "kitaru/tool-policy@3" in export.rules[0].spec["description"] and export.refused == []


def test_workflow_modes_translate_to_exact_rules() -> None:
    export = rules.translate(CHECKS[1:])
    assert spec_of(export, "in-order") | {"description": ""} == {
        "name": "kitaru-approval-then-email.in-order", "description": "", "match_means": "pass",
        "traces": {"sequence": [{"span_type": "tool", "tool_name": "get_approval"},
                                {"span_type": "tool", "tool_name": "send_email"}]}}
    assert spec_of(export, "exact-order")["traces"] == {"step_pattern": {
        "among": {"span_type": "tool"}, "anchor_start": True, "anchor_end": True,
        "sequence": [{"step": {"tool_name": "get_approval"}}, {"step": {"tool_name": "send_email"}}]}}
    assert spec_of(export, "exact-order")["match_means"] == "pass"
    contains = [r.spec for r in export.rules if ".contains." in r.spec["name"]]
    assert [s["traces"] for s in contains] == [{"no_node": {"span_type": "tool", "tool_name": t}}
                                               for t in ("get_approval", "send_email")]


def test_non_structural_and_llm_judge_checks_are_refused_not_approximated() -> None:
    checks = [{"name": "helpful", "evaluator": "custom/helpfulness-judge", "params": {"rubric": "be kind"}},
              {"evaluator": "kitaru/model-policy", "params": {"allowed_models": ["m1"]}},
              {"evaluator": "kitaru/trajectory-signals"},
              {"name": "set", "evaluator": "kitaru/workflow-conformance",
               "params": {"expected_tools": ["a"], "mode": "exact_set"}},
              {"name": "mixed", "evaluator": "kitaru/tool-policy",
               "params": {"forbidden_tools": ["drop"], "numeric_rules": [{"tool": "pay", "max": 5}]}},
              {"name": "bad", "evaluator": "kitaru/tool-policy", "params": {"required_tools": ["a"],
                                                                         "forbidden_tools": ["a"]}},
              {"name": "huge", "evaluator": "kitaru/tool-policy", "params": {"max_calls_per_tool": {"a": 600}}},
              {"name": "long", "evaluator": "kitaru/workflow-conformance",
               "params": {"expected_tools": [f"t{i}" for i in range(33)]}},
              {"params": {}}]
    export = rules.translate(checks)
    reasons = {(r["check"], r["part"]): r["reason"] for r in export.refused}
    assert "LLM judge" in reasons[("helpful", "")] and "Keep it in Kitaru" in reasons[("helpful", "")]
    assert "allowlists" in reasons[("kitaru/model-policy", "")]
    assert "without a pass/fail verdict" in reasons[("kitaru/trajectory-signals", "")]
    assert "not in this set" in reasons[("set", "mode")]
    assert "never payloads" in reasons[("mixed", "numeric_rules")]
    assert "conflict" in reasons[("bad", "params")]
    assert "step-pattern states" in reasons[("huge", "max_calls_per_tool.a")]
    assert "element limit" in reasons[("long", "expected_tools")]
    assert "evaluator" in reasons[("#8", "")]
    # Only the structural part of `mixed` became a rule; nothing else did.
    assert [r.spec["name"] for r in export.rules] == ["kitaru-mixed.forbidden.drop"]


def test_rule_names_are_valid_and_unique_in_kura() -> None:
    checks = [{"name": "Weird Name!!", "evaluator": "kitaru/tool-policy",
               "params": {"forbidden_tools": ["Send Email", "send-email", "x" * 80]}},
              {"evaluator": "kitaru/tool-policy", "params": {"forbidden_tools": ["a"]}},
              {"evaluator": "kitaru/tool-policy", "params": {"forbidden_tools": ["a"]}}]
    names = [r.spec["name"] for r in rules.translate(checks, allow_case_insensitive=True).rules]
    assert len(names) == len(set(names)) == 5 and all(RULE_NAME.match(n) for n in names), names


def test_shared_fixture_kitaru_checks_and_exported_rules_agree() -> None:
    """Kitaru's real evaluators and the exported rules fail exactly the same traces."""
    failures = kitaru_failures(kitaru_sessions())
    export = rules.translate(CHECKS)
    flagged: dict[tuple[str, str], set[str]] = {key: set() for key in failures}
    for rule in export.rules:
        flagged[(rule.check, rule.result)] |= reference_verdicts(policy_rows(), rule.spec)
    assert flagged == failures
    assert failures[("email-policy", "per_tool_maximums")] == {policy_trace(3)}  # trace 8's LLM span not counted


def test_rules_file_round_trip_and_cli_exit_codes(tmp_path, capsys) -> None:
    checks = tmp_path / "checks.json"
    checks.write_text(json.dumps({"checks": [*CHECKS, {"evaluator": "custom/llm-judge"}]}))
    out = tmp_path / "rules.json"
    assert rules.main(["export", "--checks-file", str(checks), "--out", str(out), "--disabled"]) == 2
    assert "refused: check 'custom/llm-judge'" in capsys.readouterr().err
    specs = rules.load_rules(json.loads(out.read_text()))
    assert len(specs) == 7 and all(s["enabled"] is False for s in specs)
    with pytest.raises(rules.CheckError):
        rules.load_rules({"rules": []})
    assert rules.load_checks({"evaluators": CHECKS}) == CHECKS


# ------------------------------------------------- blank names, filters, cursors


def test_blank_names_are_rejected_and_blank_values_fall_back_to_passed() -> None:
    planned, skips = plan([evaluation("e1", name="   "), evaluation("e2", name="\t\n")], [session()])
    assert planned == [] and all("'name' must be a non-empty string" in s.reason for s in skips)
    planned, _ = plan([evaluation(value="   ", passed=False), evaluation("e2", name="tone", value=" ", passed=None)],
                      [session()])
    assert {(p.key, p.label) for p in planned} == {("correctness", "fail"), ("tone", None)}


def kitaru_answer(n_tasks: int, filters: list[list[str]]) -> Any:
    def answer(request: httpx.Request) -> httpx.Response:
        path, params = request.url.path, dict(request.url.params)
        if path.endswith("/tasks"):
            start = int(params.get("cursor", "0"))
            page = [{"id": f"t{i:04d}"} for i in range(start, min(start + 50, n_tasks))]
            more = start + 50 < n_tasks
            return httpx.Response(200, json={"items": page, "next_cursor": str(start + 50) if more else None})
        if path == "/api/v1/evaluations":
            filters.append(json.loads(params["filter"])["value"])
            return httpx.Response(200, json={"items": [], "next_cursor": None})
        raise AssertionError(path)
    return answer


def test_kitaru_task_filters_never_exceed_kitarus_100_value_limit() -> None:
    filters: list[list[str]] = []
    service = wb.Service("Kitaru", "http://kitaru.test", "key", transport=httpx.MockTransport(kitaru_answer(205, filters)))
    wb.fetch_job(service, JOB_ID)
    assert wb.TASK_IDS_PER_FILTER == 100 and [len(f) for f in filters] == [100, 100, 5]
    assert all(len(f) <= 100 for f in filters) and sorted(sum(filters, [])) == [f"t{i:04d}" for i in range(205)]


@pytest.mark.parametrize(("page", "message"), [
    ({"items": [{"id": "t1"}], "next_cursor": 7}, "malformed next_cursor"),
    ({"items": [{"id": "t1"}], "next_cursor": ""}, "malformed next_cursor"),
    ({"items": [{"id": "t1"}], "next_cursor": "same"}, "stopped making progress"),
    ({"items": [], "next_cursor": "c-next"}, "stopped making progress"),
])
def test_kitaru_paging_stops_on_bad_or_repeating_cursors(page: dict[str, Any], message: str) -> None:
    calls: list[str] = []

    def answer(request: httpx.Request) -> httpx.Response:
        calls.append(str(request.url))
        if not page["items"] or request.url.params.get("cursor") == "same" or page["next_cursor"] != "same":
            return httpx.Response(200, json=page)
        return httpx.Response(200, json={"items": [{"id": "t0"}], "next_cursor": "same"})

    service = wb.Service("Kitaru", "http://kitaru.test", "key", transport=httpx.MockTransport(answer))
    with pytest.raises(http.HTTPFailure, match=message):
        wb.fetch_job(service, JOB_ID)
    assert len(calls) <= 3


# ---------------------------------------------------------- ids in URL paths


def test_dot_ids_are_encoded_for_kura_and_refused_for_kitaru() -> None:
    assert [http.kura_path_id(v, "thread_id") for v in (".", "..", "a/b", "a.b", "...")] == \
        ["%2E", "%2E%2E", "a%2Fb", "a.b", "..."]
    for bad in ("", None, 5):
        with pytest.raises(http.HTTPFailure):
            http.kura_path_id(bad, "thread_id")
    assert http.kitaru_path_id(JOB_ID, "job id") == JOB_ID
    for bad in (".", "..", "", None, 5, "a/b", "a\\b", "a\nb", "../jobs"):
        with pytest.raises(http.HTTPFailure):
            http.kitaru_path_id(bad, "job id")


def test_threads_named_dot_and_dot_dot_are_looked_up_exactly() -> None:
    planned, _ = plan([evaluation("e1", "s1"), evaluation("e2", "s2")],
                      [session("."), session("..", sid="s2")])
    recorder = Recorder(httpx.Response(200, text="{}\n"), httpx.Response(200, text="{}\n"),
                        httpx.Response(200, json={"annotations_added": 2}))
    wb.write(kura(recorder), planned, "run-1")
    assert [r.url.raw_path for r in recorder.requests[:2]] == [b"/v1/threads/%2E", b"/v1/threads/%2E%2E"]
    assert [a["thread_id"] for a in json.loads(recorder.requests[2].content)] == [".", ".."]


def test_a_kitaru_session_id_of_dot_dot_is_refused_before_any_request_uses_it() -> None:
    seen: list[str] = []

    def answer(request: httpx.Request) -> httpx.Response:
        seen.append(request.url.path)
        if request.url.path.endswith("/tasks"):
            return httpx.Response(200, json={"items": [{"id": "t1"}], "next_cursor": None})
        return httpx.Response(200, json={"items": [evaluation(sid="..")], "next_cursor": None})

    service = wb.Service("Kitaru", "http://kitaru.test", "key", transport=httpx.MockTransport(answer))
    with pytest.raises(http.HTTPFailure, match="session_id"):
        wb.fetch_job(service, JOB_ID)
    assert seen == [f"/api/v1/jobs/{JOB_ID}/tasks", "/api/v1/evaluations"]
    with pytest.raises(http.HTTPFailure, match="job id"):
        wb.fetch_job(service, "..")


@pytest.mark.parametrize("name", [".", "..", 5, None, "", "Upper", "dry-run", "-lead", "a/b", "x" * 65])
def test_rule_names_from_a_file_are_checked_before_any_request(name: Any) -> None:
    data = {"format": rules.RULES_FORMAT, "rules": [{"spec": {"name": "ok-rule"}}, {"spec": {"name": name}}]}
    with pytest.raises(rules.CheckError):
        rules.load_rules(data)
    recorder = Recorder(httpx.Response(200, json={"version": 1}))
    with pytest.raises(rules.CheckError):
        rules.apply(kura(recorder), [{"name": "ok-rule"}, {"name": name}], backfill=False, window={},
                    max_targets=None)
    assert recorder.requests == []


# -------------------------------------------- erased spans and stable batch keys


def test_span_targets_need_their_own_span_to_survive() -> None:
    trace, alive, erased = "01JF4000000000000000000001", "01JF5100000000000000000002", "01JF5100000000000000000003"
    planned, _ = plan([evaluation("e1", node={"external_id": alive, "trace_id": trace}),
                       evaluation("e2", node={"external_id": erased, "trace_id": trace})], [session("thread-1")])
    survivor = json.dumps({"trace_id": trace, "span_id": alive}) + "\n"
    recorder = Recorder(httpx.Response(200, text=survivor), httpx.Response(200, json={"annotations_added": 1}))
    report = wb.write(kura(recorder), planned, "run-1")
    assert report["erased_in_kura"] == [{"evaluation_id": "e2", "trace": trace, "span": erased}]
    assert [a["span_id"] for a in json.loads(recorder.requests[-1].content)] == [alive]
    # The 16-hex OTel form of a span id names the same span as its ULID form.
    assert wb.span_key("0000000000000001") == wb.span_key("00000000000000000000000001") == 1


def test_erasing_a_target_never_changes_the_keys_of_other_batches() -> None:
    planned, _ = wb.plan(many(7), JOB_ID)
    expected = [key for key, _ in wb.batches(planned, JOB_ID, 3)]
    recorder = Recorder(httpx.Response(404), *[httpx.Response(200, text="{}\n")] * 6,
                        httpx.Response(200, json={"annotations_added": 1}))
    report = wb.write(kura(recorder), planned, JOB_ID, batch_size=3)
    posts = [json.loads(r.content) for r in recorder.requests if r.method == "POST"]
    assert [len(p) for p in posts] == [2, 3, 1]
    assert [{a["idempotency_key"] for a in p} for p in posts] == [{k} for k in expected]
    assert [b["idempotency_key"] for b in report["batches"]] == expected
    # A batch whose every target was erased is not sent at all.
    planned, _ = wb.plan(many(1), JOB_ID)
    recorder = Recorder(httpx.Response(404))
    assert wb.write(kura(recorder), planned, JOB_ID)["batches"] == [] and len(recorder.requests) == 1


# ------------------------------------------------------------ rule export rules


def test_unknown_or_malformed_params_are_refused_not_dropped() -> None:
    checks = [{"name": "typo", "evaluator": "kitaru/tool-policy",
               "params": {"forbidden_tools": ["drop"], "forbiden_tools": ["rm"]}},
              {"name": "extra", "evaluator": "kitaru/workflow-conformance",
               "params": {"expected_tools": ["a"], "strict": True}},
              *({"name": f"bad-{i}", "evaluator": "kitaru/tool-policy", "params": v}
                for i, v in enumerate(([], "", False, 0)))]
    export = rules.translate(checks)
    reasons = {r["check"]: r["reason"] for r in export.refused}
    assert export.rules == [] and len(reasons) == 6
    assert "unknown kitaru/tool-policy params ['forbiden_tools']" in reasons["typo"]
    assert "['strict']" in reasons["extra"]
    assert all(reasons[f"bad-{i}"] == "params must be an object" for i in range(4))
    assert rules.translate([{"evaluator": "kitaru/tool-policy", "params": None}]).refused[0]["reason"] \
        .startswith("invalid kitaru/tool-policy params")  # null params = {}, which Kitaru also rejects


def test_uppercase_tool_names_are_refused_unless_case_insensitive_matching_is_accepted() -> None:
    checks = [{"name": "mixed", "evaluator": "kitaru/tool-policy",
               "params": {"forbidden_tools": ["send_email"], "max_calls_per_tool": {"Send_Email": 1}}},
              {"name": "flow", "evaluator": "kitaru/workflow-conformance", "params": {"expected_tools": ["Search"]}}]
    export = rules.translate(checks)
    assert export.rules == [] and [r["check"] for r in export.refused] == ["mixed", "flow"]
    assert "ignoring ASCII case" in export.refused[0]["reason"] and "--allow-case-insensitive" in \
        export.refused[0]["reason"] and "['Send_Email']" in export.refused[0]["reason"]
    allowed = rules.translate(checks, allow_case_insensitive=True)
    assert allowed.refused == [] and len(allowed.rules) == 3


def test_long_rule_names_keep_their_disambiguating_hash() -> None:
    tools = ["super_long_tool_name_version_one", "super_long_tool_name_version_two"]
    check = {"name": "my-very-long-production-email-policy-check", "evaluator": "kitaru/tool-policy",
             "params": {"forbidden_tools": tools}}
    names = [r.spec["name"] for r in rules.translate([check]).rules]
    assert len(set(names)) == 2 and all(RULE_NAME.match(n) and len(n) <= 64 for n in names), names
    for name, tool in zip(names, tools, strict=True):
        assert name.endswith("-" + hashlib.sha256(tool.encode()).hexdigest()[:6]), name


def test_settled_for_ms_zero_is_kept(tmp_path) -> None:
    checks, out = tmp_path / "checks.json", tmp_path / "rules.json"
    checks.write_text(json.dumps(CHECKS[:1]))
    assert rules.main(["export", "--checks-file", str(checks), "--out", str(out), "--settled-for-ms", "0"]) == 0
    assert {s["settled_for_ms"] for s in rules.load_rules(json.loads(out.read_text()))} == {0}


def test_descriptions_are_cut_to_1024_utf8_bytes_on_a_character_boundary() -> None:
    check = {"name": "wide", "evaluator": "kitaru/tool-policy", "params": {"forbidden_tools": ["界" * 400]}}
    description = rules.translate([check]).rules[0].spec["description"]
    assert len(description.encode()) <= rules.MAX_DESCRIPTION < len(description) * 3
    assert description.encode().decode() == description and description.endswith("界")
