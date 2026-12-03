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
from kura_kitaru_support import ADMIN_TOKEN, READ_TOKEN, export_all, kura_binary, real_kura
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
        monkeypatch.delenv("KURA_TOKEN", raising=False)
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
