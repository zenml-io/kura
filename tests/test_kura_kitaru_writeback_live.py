"""Write-back and rule export against a real Kura binary.

Runs when `.cache/.bin/kura` or `KURA_BIN` exists and skips otherwise. Each test
starts Kura on a temporary `--data-dir`, ingests the shared policy fixture, and
reads the Kitaru side from that same Kura export: the importer builds the
sessions and Kitaru's real evaluators (`kitaru-evaluator`) score them.
"""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Iterator
from typing import Any

import httpx
import pytest
from kura_kitaru_support import (
    ADMIN_TOKEN,
    ANNOTATE_TOKEN,
    READ_TOKEN,
    RULES_TOKEN,
    export_all,
    kura_binary,
    real_kura,
    ulid,
)
from kura_kitaru_writeback_support import (
    CHECKS,
    kitaru_failures,
    kitaru_sessions,
    load_example,
    policy_batch,
    policy_trace,
    snapshot_from,
)

wb = load_example("kura_kitaru_writeback")
rules = load_example("kura_kitaru_rules")
BINARY = kura_binary()
pytestmark = pytest.mark.skipif(BINARY is None, reason="no Kura binary (.cache/.bin/kura or KURA_BIN)")
ADMIN = {"Authorization": f"Bearer {ADMIN_TOKEN}"}
READ = {"Authorization": f"Bearer {READ_TOKEN}"}


@pytest.fixture
def kura(monkeypatch: pytest.MonkeyPatch) -> Iterator[str]:
    assert BINARY is not None
    with real_kura(BINARY) as url:
        httpx.post(f"{url}/v1/ingest", json=policy_batch(), headers=ADMIN, timeout=30).raise_for_status()
        monkeypatch.setenv("KURA_URL", url)
        monkeypatch.setenv("KURA_ADMIN_TOKEN", ADMIN_TOKEN)
        for name in ("KURA_TOKEN", "KURA_ANNOTATE_TOKEN", "KURA_RULES_TOKEN"):
            monkeypatch.delenv(name, raising=False)
        yield url


def exported_rows(url: str) -> list[dict[str, Any]]:
    return [json.loads(line) for line in export_all(url).decode().splitlines() if line.strip()]


def annotations(url: str, **params: str) -> list[dict[str, Any]]:
    response = httpx.get(f"{url}/v1/annotations", params=params, headers=READ, timeout=30)
    response.raise_for_status()
    return response.json()


def write_back(url: str, snapshot: dict[str, Any], **plan_args: Any) -> dict[str, Any]:
    run_id = wb.run_id_for(snapshot, None)
    planned, skips = wb.plan(snapshot, run_id, **plan_args)
    assert skips == []
    return wb.write(wb.kura_service(url), planned, run_id, batch_size=10)


def search_traces(url: str, q: str) -> set[str]:
    response = httpx.post(f"{url}/v1/search", json={"q": q, "limit": 500}, headers=READ, timeout=30)
    response.raise_for_status()
    return {hit["trace_id"] for hit in response.json()["hits"]}


# ------------------------------------------------------------------- scores


def test_writing_the_same_run_twice_leaves_one_annotation_per_target_and_key(kura: str) -> None:
    sessions = kitaru_sessions(exported_rows(kura))
    snapshot = snapshot_from(sessions)
    first, second = write_back(kura, snapshot), write_back(kura, snapshot)
    assert first["annotations_written"] == len(snapshot["evaluations"]) == 32
    assert [b["items"] for b in first["batches"]] == [10, 10, 10, 2]
    assert second["annotations_written"] == 0  # every batch key was seen: Kura skipped them
    stored = annotations(kura)
    identities = Counter((a["trace_id"], a["key"], a["source"]) for a in stored)
    assert len(identities) == 32 and set(identities.values()) == {1}

    # A newer evaluation run of the same evaluator replaces each score; it does not add a second one.
    rerun = snapshot_from(sessions, run_id="job-2", evaluator_version=4, minutes=60)
    assert write_back(kura, rerun)["annotations_written"] == 32
    stored = annotations(kura)
    assert len(stored) == 32 and all("evaluator kitaru/tool-policy@4 | run job-2" in a["comment"] for a in stored)

    # --source-mode versioned keeps each evaluator version side by side.
    write_back(kura, rerun, source_mode="versioned")
    sources = Counter(a["source"] for a in annotations(kura))
    assert sources == {"kitaru:kitaru/tool-policy": 32, "kitaru:kitaru/tool-policy@4": 32}


def test_search_and_aggregate_return_the_kitaru_scores(kura: str) -> None:
    sessions = kitaru_sessions(exported_rows(kura))
    write_back(kura, snapshot_from(sessions))
    missing_approval = {policy_trace(n) for n in (2, 5, 7)}
    assert search_traces(kura, "score.required_tools:>=1") == missing_approval
    assert search_traces(kura, "score.forbidden_tools:>0") == {policy_trace(4)}
    assert search_traces(kura, "label.per_tool_maximums:fail") == {policy_trace(3)}
    body = {"grain": "traces", "group_by": ["agent"],
            "score_keys": ["required_tools", "forbidden_tools", "per_tool_maximums"]}
    response = httpx.post(f"{kura}/v1/aggregate", json=body, headers=READ, timeout=30)
    response.raise_for_status()
    (row,) = response.json()["rows"]
    assert row["count"] == 8
    assert row["avg_scores"] == {"required_tools": 3 / 8, "forbidden_tools": 1 / 8, "per_tool_maximums": 1 / 8}


def test_thread_sessions_write_thread_annotations(kura: str) -> None:
    sessions = kitaru_sessions(exported_rows(kura), group_by="thread")
    write_back(kura, snapshot_from(sessions))
    found = annotations(kura, thread_id="thread-policy-2")
    assert {(a["key"], a["score"]) for a in found if a["key"] == "required_tools"} == {("required_tools", 1.0)}
    assert all(a["trace_id"] is None and a["thread_id"] == "thread-policy-2" for a in found)
    assert search_traces(kura, "score.required_tools:>=1") == {policy_trace(n) for n in (2, 5, 7)}


def test_erased_traces_are_reported_and_get_no_annotation(kura: str) -> None:
    sessions = kitaru_sessions(exported_rows(kura))
    response = httpx.post(f"{kura}/v1/admin/delete", json={"trace_id": policy_trace(2)}, headers=ADMIN, timeout=30)
    response.raise_for_status()
    report = write_back(kura, snapshot_from(sessions))
    erased = {e["trace"] for e in report["erased_in_kura"]}
    assert erased == {policy_trace(2)} and len(report["erased_in_kura"]) == 4
    assert annotations(kura, trace_id=policy_trace(2)) == []
    assert report["annotations_written"] == 28


# -------------------------------------------------------------------- rules


def test_exported_rules_flag_the_same_traces_as_the_kitaru_checks(kura: str, tmp_path, capsys) -> None:
    failures = kitaru_failures(kitaru_sessions(exported_rows(kura)))
    checks = tmp_path / "checks.json"
    checks.write_text(json.dumps(CHECKS))
    out = tmp_path / "rules.json"
    assert rules.main(["export", "--checks-file", str(checks), "--out", str(out)]) == 0
    exported = json.loads(out.read_text())["rules"]
    mirrors = {r["name"]: (r["kitaru"]["check"], r["kitaru"]["result"]) for r in exported}

    # Dry-run (writes nothing) through the CLI.
    assert rules.main(["dry-run", "--rules-file", str(out)]) == 0
    dry = json.loads(capsys.readouterr().out)["rules"]
    flagged: dict[tuple[str, str], set[str]] = {key: set() for key in failures}
    for row in dry:
        assert row["judged"] == 8 and not row["truncated"]
        flagged[mirrors[row["name"]]] |= set(row["violating"])
    assert flagged == failures
    assert annotations(kura) == []

    # Save the rules and backfill: the verdict annotations say the same thing.
    assert rules.main(["apply", "--rules-file", str(out), "--backfill"]) == 0
    applied = json.loads(capsys.readouterr().out)["rules"]
    assert all(r["version"] == 1 and r["backfill"]["judged"] == 8 for r in applied)
    saved = httpx.get(f"{kura}/v1/rules", headers=READ, timeout=30).json()["rules"]
    assert sorted(r["name"] for r in saved) == sorted(mirrors)
    verdicts: dict[tuple[str, str], set[str]] = {key: set() for key in failures}
    for a in annotations(kura):
        assert a["source"] == "kura-rule"
        if a["label"] == "violation":
            verdicts[mirrors[a["key"].removeprefix("rule:")]].add(a["trace_id"])
    assert verdicts == failures

    # Re-applying the same rules keeps their versions (Kura sees no change).
    assert rules.main(["apply", "--rules-file", str(out)]) == 0
    assert {r["version"] for r in json.loads(capsys.readouterr().out)["rules"]} == {1}


def test_refused_checks_never_reach_kura(kura: str, tmp_path, capsys) -> None:
    checks = tmp_path / "checks.json"
    checks.write_text(json.dumps([{"name": "judge", "evaluator": "custom/helpfulness-judge"},
                                  {"name": "set", "evaluator": "kitaru/workflow-conformance",
                                   "params": {"expected_tools": ["a"], "mode": "exact_set"}}]))
    assert rules.main(["apply", "--checks-file", str(checks)]) == 2
    captured = capsys.readouterr()
    assert json.loads(captured.out)["rules"] == [] and captured.err.count("refused:") == 2
    assert httpx.get(f"{kura}/v1/rules", headers=READ, timeout=30).json()["rules"] == []
    # The largest call limit the exporter accepts is one Kura accepts too.
    limit = {"evaluator": "kitaru/tool-policy", "params": {"max_calls_per_tool": {"a": rules.MAX_CALL_LIMIT}}}
    (rule,) = rules.translate([limit]).rules
    response = httpx.post(f"{kura}/v1/rules/dry-run", json={"rule": rule.spec}, headers=READ, timeout=30)
    assert response.status_code == 200, response.text
    assert rules.translate([{**limit, "params": {"max_calls_per_tool": {"a": rules.MAX_CALL_LIMIT + 1}}}]).refused


def test_wrong_token_is_named_and_never_printed(kura: str, monkeypatch: pytest.MonkeyPatch, tmp_path, capsys) -> None:
    monkeypatch.setenv("KURA_ADMIN_TOKEN", "not-the-admin-token-123")
    path = tmp_path / "evals.json"
    path.write_text(json.dumps(snapshot_from(kitaru_sessions(exported_rows(kura)))))
    assert wb.main(["write", "--from-file", str(path)]) == 1
    err = capsys.readouterr().err
    assert "KURA_ADMIN_TOKEN" in err and "not-the-admin-token-123" not in err
    assert annotations(kura) == []


# ------------------------------------------------- erasures and odd identifiers


def thread_session(sid: str, thread: str) -> dict[str, Any]:
    return {"id": sid, "external_id": thread, "imported_from": "kura",
            "metadata": {"kura.grouping": "thread", "kura.external_id_mode": "stable"}}


def manual_eval(eid: str, sid: str, score: float, **fields: Any) -> dict[str, Any]:
    return {"id": eid, "session_id": sid, "name": "correctness", "evaluator_name": "custom-judge",
            "evaluator_version": 1, "score": score, "value": None, "explanation": None, "passed": None,
            "created": "2026-12-03T10:00:00Z", **fields}


def extra_spans(kura: str, *spans: dict[str, Any]) -> None:
    base = {"agent": "mailer", "name": "step", "span_type": "agent", "status": "ok", "turn_index": 0,
            "parent_span_id": None, "start_time_ms": 1_764_771_000_000, "end_time_ms": 1_764_771_000_500}
    batch = {"batch_id": "extra", "spans": [base | s for s in spans]}
    httpx.post(f"{kura}/v1/ingest", json=batch, headers=ADMIN, timeout=30).raise_for_status()


def test_threads_named_dot_and_dot_dot_and_erased_threads(kura: str) -> None:
    extra_spans(kura, {"trace_id": ulid(60, 1), "span_id": ulid(61, 1), "thread_id": "."},
                {"trace_id": ulid(60, 2), "span_id": ulid(61, 2), "thread_id": ".."})
    httpx.post(f"{kura}/v1/admin/delete", json={"thread_id": "thread-policy-3"}, headers=ADMIN,
               timeout=30).raise_for_status()
    sessions = [thread_session("s1", "."), thread_session("s2", ".."), thread_session("s3", "thread-policy-3"),
                thread_session("s4", "thread-policy-4")]
    snapshot = {"format": wb.SNAPSHOT_FORMAT, "run_id": "dots",
                "evaluations": [manual_eval(f"e{i}", f"s{i}", 0.5) for i in range(1, 5)], "sessions": sessions}
    report = write_back(kura, snapshot)
    assert report["erased_in_kura"] == [{"evaluation_id": "e3", "thread": "thread-policy-3"}]
    assert report["annotations_written"] == 3
    for thread in (".", "..", "thread-policy-4"):
        (found,) = annotations(kura, thread_id=thread)
        assert (found["thread_id"], found["score"]) == (thread, 0.5)
    assert annotations(kura, thread_id="thread-policy-3") == []


def test_a_partial_delete_skips_only_the_erased_span(kura: str) -> None:
    trace, kept, erased = ulid(62, 1), ulid(63, 1), ulid(63, 2)
    extra_spans(kura, {"trace_id": trace, "span_id": kept, "thread_id": "partial"},
                {"trace_id": trace, "span_id": erased, "parent_span_id": kept, "thread_id": "partial",
                 "attributes": {"erase": "yes"}})
    receipt = httpx.post(f"{kura}/v1/admin/delete", json={"trace_id": trace, "attr_path": "erase",
                                                          "attr_value": "yes"}, headers=ADMIN, timeout=30)
    receipt.raise_for_status()
    assert receipt.json()["spans_deleted"] == 1
    snapshot = {"format": wb.SNAPSHOT_FORMAT, "run_id": "partial", "sessions": [thread_session("s1", "partial")],
                "evaluations": [manual_eval("e-kept", "s1", 0.9, node={"external_id": kept, "trace_id": trace}),
                                manual_eval("e-gone", "s1", 0.1, node={"external_id": erased, "trace_id": trace})]}
    report = write_back(kura, snapshot)
    assert report["erased_in_kura"] == [{"evaluation_id": "e-gone", "trace": trace, "span": erased}]
    assert [(a["span_id"], a["score"]) for a in annotations(kura, trace_id=trace)] == [(kept, 0.9)]


def test_kura_itself_skips_a_target_erased_after_the_preflight(kura: str) -> None:
    sessions = kitaru_sessions(exported_rows(kura))
    snapshot = snapshot_from(sessions)
    run_id = wb.run_id_for(snapshot, None)
    planned, _ = wb.plan(snapshot, run_id)
    httpx.post(f"{kura}/v1/admin/delete", json={"trace_id": policy_trace(2)}, headers=ADMIN,
               timeout=30).raise_for_status()
    # No preflight: the erasure "landed after it", so only `?skip_missing=true` stops the write.
    report = wb.write(wb.kura_service(kura), planned, run_id, batch_size=10, check_targets=False)
    assert (report["annotations_written"], report["annotations_skipped"]) == (28, 4)
    assert annotations(kura, trace_id=policy_trace(2)) == []


def test_rerunning_an_old_run_after_an_erasure_never_reverts_newer_scores(kura: str) -> None:
    sessions = kitaru_sessions(exported_rows(kura))

    def scored(run_id: str, score: float, minutes: int) -> dict[str, Any]:
        snapshot = snapshot_from(sessions, run_id=run_id, minutes=minutes)
        for e in snapshot["evaluations"]:
            e["score"] = score
        return snapshot

    run_1, run_2 = scored("job-1", 1.0, 0), scored("job-2", 2.0, 60)
    assert write_back(kura, run_1)["annotations_written"] == 32
    assert write_back(kura, run_2)["annotations_written"] == 32
    httpx.post(f"{kura}/v1/admin/delete", json={"trace_id": policy_trace(2)}, headers=ADMIN,
               timeout=30).raise_for_status()
    rerun = write_back(kura, run_1)  # trace 2 is gone, but the batch keeps run 1's key: Kura skips it
    assert rerun["annotations_written"] == 0 and len(rerun["erased_in_kura"]) == 4
    survivors = annotations(kura, trace_id=policy_trace(1))
    assert len(survivors) == 4 and {a["score"] for a in survivors} == {2.0}


def test_crafted_rule_names_never_reach_kura(kura: str, tmp_path, capsys) -> None:
    for name in (".", "..", 5):
        path = tmp_path / "rules.json"
        path.write_text(json.dumps({"format": rules.RULES_FORMAT, "rules": [{"spec": {
            "name": name, "traces": {"any_node": {"span_type": "tool"}}, "match_means": "violation"}}]}))
        assert rules.main(["apply", "--rules-file", str(path)]) == 1
        assert "rule name" in capsys.readouterr().err
    assert httpx.get(f"{kura}/v1/rules", headers=READ, timeout=30).json()["rules"] == []


def test_settled_for_ms_zero_and_long_names_are_accepted_by_kura(kura: str, tmp_path, capsys) -> None:
    checks = tmp_path / "checks.json"
    checks.write_text(json.dumps([{"name": "my-very-long-production-email-policy-check",
                                   "evaluator": "kitaru/tool-policy",
                                   "params": {"forbidden_tools": ["super_long_tool_name_version_one",
                                                                  "super_long_tool_name_version_two"]}}]))
    assert rules.main(["apply", "--checks-file", str(checks), "--settled-for-ms", "0"]) == 0
    capsys.readouterr()
    saved = httpx.get(f"{kura}/v1/rules", headers=READ, timeout=30).json()["rules"]
    assert len(saved) == 2 and {r.get("settled_for_ms") for r in saved} == {0}


# ------------------------------------------------------ least-privilege roles


def test_annotate_and_rules_tokens_write_only_what_their_role_allows(monkeypatch: pytest.MonkeyPatch,
                                                                    tmp_path, capsys) -> None:
    assert BINARY is not None
    with real_kura(BINARY, ("--annotate-token", ANNOTATE_TOKEN, "--rules-token", RULES_TOKEN)) as url:
        httpx.post(f"{url}/v1/ingest", json=policy_batch(), headers=ADMIN, timeout=30).raise_for_status()
        monkeypatch.setenv("KURA_URL", url)
        for name in ("KURA_ADMIN_TOKEN", "KURA_TOKEN"):
            monkeypatch.delenv(name, raising=False)
        monkeypatch.setenv("KURA_ANNOTATE_TOKEN", ANNOTATE_TOKEN)
        monkeypatch.setenv("KURA_RULES_TOKEN", RULES_TOKEN)
        rows = exported_rows(url)

        # The write-back reads each target first (read role) and then writes (annotate role).
        snapshot = snapshot_from(kitaru_sessions(rows))
        assert write_back(url, snapshot)["annotations_written"] == len(snapshot["evaluations"]) == 32

        # The rules script saves and backfills with the rules token alone.
        checks = tmp_path / "checks.json"
        checks.write_text(json.dumps(CHECKS))
        assert rules.main(["apply", "--checks-file", str(checks), "--backfill"]) == 0
        assert json.loads(capsys.readouterr().out)["rules"]

        trace_id = rows[0]["trace_id"]
        refused = [
            ("POST", "/v1/admin/delete", {"trace_id": trace_id}),
            ("POST", "/v1/admin/retention", {"retention_days": 1}),
            ("POST", "/v1/admin/gc", {}),
            ("POST", "/v1/compact", {}),
            ("POST", "/v1/ingest", policy_batch()),
        ]
        for token, other_write in [(ANNOTATE_TOKEN, ("PUT", "/v1/rules/sneaky", CHECKS[0])),
                                   (RULES_TOKEN, ("POST", "/v1/annotations", [{"trace_id": trace_id, "key": "x",
                                                                               "label": "y"}]))]:
            for method, path, body in [*refused, other_write]:
                response = httpx.request(method, f"{url}{path}", json=body, timeout=30,
                                         headers={"Authorization": f"Bearer {token}"})
                assert response.status_code == 403, (token, method, path, response.text)
        # Nothing was erased or added behind the refusals.
        assert len(exported_rows(url)) == len(rows)
