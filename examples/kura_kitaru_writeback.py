# /// script
# requires-python = ">=3.11"
# dependencies = ["httpx>=0.28"]
# ///
"""Write Kitaru evaluation results back to Kura as annotations.

Part 1 of issue #24. Kitaru scores sessions that `kura_kitaru_importer.py`
imported from Kura; this script copies those scores into Kura with
`POST /v1/annotations`, so `score.<key>:<cmp>` search, `POST /v1/aggregate`
`score_keys` and Kura's own agents see them. It runs inside the network that
can reach Kura (a hosted Kitaru usually cannot) and needs only `httpx`.

    # 1. Read one Kitaru evaluation run (the job `POST /api/v1/evaluations` returned).
    uv run examples/kura_kitaru_writeback.py fetch --job "$JOB_ID" --out evals.json
    # 2. See exactly which annotations would be written (no Kura call).
    uv run examples/kura_kitaru_writeback.py write --from-file evals.json --dry-run
    # 3. Write them. Re-running the same file writes nothing new.
    uv run examples/kura_kitaru_writeback.py write --from-file evals.json
    # Or fetch and write in one go:
    uv run examples/kura_kitaru_writeback.py write --job "$JOB_ID"

URLs come only from `--kura-url` / `KURA_URL` and `--kitaru-url` / `KITARU_API_URL`.
Tokens come only from `KURA_ADMIN_TOKEN` (or `KURA_TOKEN`) and `KITARU_API_KEY`
(or `KITARU_API_TOKEN`). Every decision is written down in `docs/kitaru-writeback.md`.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import re
import sys
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import quote

sys.path.insert(0, str(Path(__file__).resolve().parent))
from kura_kitaru_http import HTTPFailure, Service, env_token, resolve_base_url  # noqa: E402

KURA_URL_ENV, DEFAULT_KURA_URL = "KURA_URL", "http://127.0.0.1:18095"
KURA_TOKEN_ENVS = ("KURA_ADMIN_TOKEN", "KURA_TOKEN")
KITARU_URL_ENV = "KITARU_API_URL"
KITARU_TOKEN_ENVS = ("KITARU_API_KEY", "KITARU_API_TOKEN")
CONTROL_PLANE_KEY_PREFIX = "ZENPROKEY_"

SNAPSHOT_FORMAT = "kitaru-evaluations/v1"
SOURCE_MODES = ("evaluator", "versioned")
TARGETS = ("auto", "thread", "trace")
# Kura's `POST /v1/annotations` limits (kura-engine/src/engine.rs `add_annotations`).
MAX_BATCH = 1_000
MAX_KEY_BYTES = MAX_SOURCE_BYTES = MAX_LABEL_BYTES = MAX_IDEMPOTENCY_BYTES = 128
MAX_COMMENT_BYTES = 4_096
MAX_THREAD_ID_BYTES = 256
KITARU_PAGE_SIZE = 1_000
TASK_IDS_PER_FILTER = 200
_SAFE_RUN_ID = re.compile(r"^[A-Za-z0-9_.:-]{1,64}$")
_SNAPSHOT_DIGEST = re.compile(r"^[0-9a-f]{16}$")


class SnapshotError(ValueError):
    """The evaluation file is not a Kitaru evaluation snapshot."""


@dataclass(frozen=True)
class Target:
    """What one annotation is about: a Kura thread, a trace, or one span of a trace."""

    thread_id: str | None = None
    trace_id: str | None = None
    span_id: str | None = None

    def fields(self) -> dict[str, str]:
        return {k: v for k, v in asdict(self).items() if v is not None}

    def sort_key(self) -> tuple[str, str, str]:
        return self.thread_id or "", self.trace_id or "", self.span_id or ""


@dataclass(frozen=True)
class Planned:
    """One annotation the script will write, plus the Kitaru evaluation it came from."""

    evaluation_id: str
    created: str
    target: Target
    key: str
    source: str
    score: float | None
    label: str | None
    comment: str

    def identity(self) -> tuple[Target, str, str]:
        """Kura's annotation identity: target, lowercase key, lowercase source."""
        return self.target, self.key.lower(), self.source.lower()

    def annotation(self, idempotency_key: str | None = None) -> dict[str, Any]:
        body: dict[str, Any] = {**self.target.fields(), "key": self.key, "source": self.source,
                                "comment": self.comment}
        if self.score is not None:
            body["score"] = self.score
        if self.label is not None:
            body["label"] = self.label
        if idempotency_key is not None:
            body["idempotency_key"] = idempotency_key
        return body


@dataclass(frozen=True)
class Skip:
    """An evaluation that is not written, and why."""

    evaluation_id: str | None
    session_id: str | None
    reason: str


# --------------------------------------------------------------------- snapshot


def _require(record: dict[str, Any], key: str) -> str:
    value = record.get(key)
    if not isinstance(value, str) or not value:
        raise SnapshotError(f"'{key}' must be a non-empty string")
    return value


def load_snapshot(data: Any) -> dict[str, Any]:
    """Validate a snapshot: `{"format", "run_id"?, "evaluations": [...], "sessions": [...]}`.

    `evaluations` hold Kitaru `EvaluationResponse` objects and `sessions` hold
    `SessionResponse` objects, exactly as Kitaru's API returns them. Any URL a
    record happens to contain is ignored: addresses come only from flags and env.

    Raises:
        SnapshotError: The document does not have that shape.
    """
    if not isinstance(data, dict) or data.get("format") != SNAPSHOT_FORMAT:
        raise SnapshotError(f"expected a JSON object with \"format\": \"{SNAPSHOT_FORMAT}\"")
    for key in ("evaluations", "sessions"):
        if not isinstance(data.get(key), list) or not all(isinstance(r, dict) for r in data[key]):
            raise SnapshotError(f"'{key}' must be a list of objects")
    if data.get("run_id") is not None and (not isinstance(data["run_id"], str) or not data["run_id"]):
        raise SnapshotError("'run_id' must be a non-empty string")
    return data


def run_id_for(snapshot: dict[str, Any], override: str | None) -> str:
    """The evaluation run id: `--run-id`, else the snapshot's, else a digest of its evaluation ids."""
    if override:
        return override
    if snapshot.get("run_id"):
        return snapshot["run_id"]
    ids = sorted(str(e.get("id")) for e in snapshot["evaluations"])
    return "evals-" + hashlib.sha256("\n".join(ids).encode()).hexdigest()[:24]


# ---------------------------------------------------------------------- mapping


def _utf8_len(text: str) -> int:
    return len(text.encode("utf-8"))


def _cut_utf8(text: str, limit: int) -> str:
    """`text` cut to at most `limit` UTF-8 bytes without splitting a character."""
    return text.encode("utf-8")[:limit].decode("utf-8", errors="ignore")


def session_target(session: dict[str, Any], imported_from: str, target: str) -> Target | str:
    """Map a Kitaru session to the Kura thread or trace it was imported from (or a skip reason).

    The importer stores the Kura id as the session `external_id` (`thread_id`, or
    `trace_id` with `group_by: trace`), records the grouping in
    `metadata["kura.grouping"]`, and in `snapshot` mode appends `@<16 hex>`.
    """
    if session.get("imported_from") != imported_from:
        return f"session was not imported from Kura (imported_from={session.get('imported_from')!r})"
    external_id = session.get("external_id")
    if not isinstance(external_id, str) or not external_id:
        return "session has no external_id"
    metadata = session.get("metadata") if isinstance(session.get("metadata"), dict) else {}
    grouping = metadata.get("kura.grouping")
    if target != "auto":
        if grouping is not None and grouping != target:
            return f"--target {target} contradicts the session's kura.grouping={grouping!r}"
        grouping = target
    if grouping not in ("thread", "trace"):
        return "session metadata has no kura.grouping (pass --target thread or --target trace)"
    key = external_id
    if metadata.get("kura.external_id_mode") == "snapshot":
        key, _, digest = external_id.rpartition("@")
        if not key or not _SNAPSHOT_DIGEST.match(digest):
            return f"snapshot-mode external_id {external_id!r} does not end in @<16 hex digits>"
    if grouping == "trace":
        return Target(trace_id=key)
    if _utf8_len(key) > MAX_THREAD_ID_BYTES or key.strip() != key:
        return "thread_id is longer than 256 bytes or has surrounding spaces"
    return Target(thread_id=key)


def node_target(evaluation: dict[str, Any], session_level: Target) -> Target | str:
    """Narrow the target to one span when the evaluation names a node (or return a skip reason).

    Kitaru 0.28's `EvaluationResponse` has no node field, so live runs are always
    session level. A file may add `"node": {"external_id", "trace_id"?, "metadata"?}`
    (the fields of Kitaru's `SessionNodeResponse`) for an evaluator that judged one step.
    The importer sets node `external_id` to the Kura `span_id`, or to
    `trace_id/span_id` when two traces of a session share a span id.
    """
    node = evaluation.get("node")
    if node is None:
        return session_level
    if not isinstance(node, dict) or not isinstance(node.get("external_id"), str) or not node["external_id"]:
        return "'node' must be an object with a non-empty external_id"
    external_id = node["external_id"]
    metadata = node.get("metadata") if isinstance(node.get("metadata"), dict) else {}
    span_id = metadata.get("kura.span_id") or external_id.rpartition("/")[2]
    trace_id = node.get("trace_id") or (external_id.partition("/")[0] if "/" in external_id else None) \
        or session_level.trace_id
    if not isinstance(trace_id, str) or not trace_id or not isinstance(span_id, str) or not span_id:
        return "node target needs a trace_id (a span annotation in Kura requires one)"
    return Target(trace_id=trace_id, span_id=span_id)


def source_for(evaluation: dict[str, Any], mode: str) -> str | None:
    """`kitaru:<evaluator>` (default) or `kitaru:<evaluator>@<version>`; None if unversioned."""
    evaluator = evaluation.get("evaluator_name")
    if not evaluator:
        return "kitaru:manual"
    if mode == "evaluator":
        return f"kitaru:{evaluator}"
    version = evaluation.get("evaluator_version")
    return f"kitaru:{evaluator}@{version}" if version is not None else None


def score_and_label(evaluation: dict[str, Any]) -> tuple[float | None, str | None, bool]:
    """Kura `score` and `label` from a Kitaru result, and whether `value` was too long for a label.

    `score`: a float as is, a bool as 1.0/0.0. `label`: the string `value`, else
    `pass`/`fail` from `passed`.
    """
    raw, value, passed = evaluation.get("score"), evaluation.get("value"), evaluation.get("passed")
    if isinstance(raw, bool):
        score: float | None = 1.0 if raw else 0.0
    elif isinstance(raw, int | float) and math.isfinite(raw):
        score = float(raw)
    elif raw is None:
        score = None
    else:
        raise SnapshotError("'score' must be a finite number, a boolean or null")
    if value is not None and not isinstance(value, str):
        raise SnapshotError("'value' must be a string or null")
    if passed is not None and not isinstance(passed, bool):
        raise SnapshotError("'passed' must be a boolean or null")
    if value and _utf8_len(value) <= MAX_LABEL_BYTES:
        return score, value, False
    if value:
        return score, None, True
    return score, None if passed is None else ("pass" if passed else "fail"), False


def comment_for(evaluation: dict[str, Any], run_id: str, long_value: bool) -> str:
    """First line names the Kitaru evaluation; the explanation follows, cut to Kura's 4 KiB."""
    evaluator = evaluation.get("evaluator_name") or "manual"
    version = evaluation.get("evaluator_version")
    header = f"kitaru evaluation {evaluation['id']} | evaluator {evaluator}" \
        f"{'' if version is None else f'@{version}'} | run {run_id}"
    if evaluation.get("passed") is not None:
        header += f" | passed={'true' if evaluation['passed'] else 'false'}"
    body = [f"value: {evaluation['value']}"] if long_value else []
    if isinstance(evaluation.get("explanation"), str) and evaluation["explanation"]:
        body.append(evaluation["explanation"])
    text = "\n".join([header, *body])
    if _utf8_len(text) <= MAX_COMMENT_BYTES:
        return text
    marker = " ...(truncated; full text in Kitaru)"
    return _cut_utf8(text, MAX_COMMENT_BYTES - _utf8_len(marker)) + marker


def _created_key(evaluation: dict[str, Any]) -> tuple[datetime, str]:
    """Sort key "created last wins": Kitaru's `created` timestamp (UTC), then the evaluation id."""
    try:
        moment = datetime.fromisoformat(str(evaluation.get("created")).replace("Z", "+00:00"))
    except ValueError:
        moment = datetime.min.replace(tzinfo=UTC)
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=UTC)
    return moment.astimezone(UTC), str(evaluation.get("id"))


def _plan_one(evaluation: dict[str, Any], sessions: dict[Any, dict[str, Any]], run_id: str, source_mode: str,
              imported_from: str, target: str) -> Planned | Skip:
    """Map one Kitaru evaluation to the annotation it becomes, or to the reason it is skipped."""
    eval_id, session_id = evaluation.get("id"), evaluation.get("session_id")
    try:
        eval_id, session_id = _require(evaluation, "id"), _require(evaluation, "session_id")
        key = _require(evaluation, "name")
        score, label, long_value = score_and_label(evaluation)
    except SnapshotError as exc:
        return Skip(str(eval_id) if eval_id else None, str(session_id) if session_id else None,
                    f"invalid evaluation: {exc}")
    session = sessions.get(session_id)
    if session is None:
        return Skip(eval_id, session_id, "session is not in the snapshot")
    found = session_target(session, imported_from, target)
    if isinstance(found, Target):
        found = node_target(evaluation, found)
    if isinstance(found, str):
        return Skip(eval_id, session_id, found)
    source = source_for(evaluation, source_mode)
    if source is None:
        return Skip(eval_id, session_id, "--source-mode versioned needs evaluator_version")
    if _utf8_len(key) > MAX_KEY_BYTES or _utf8_len(source) > MAX_SOURCE_BYTES:
        return Skip(eval_id, session_id, "evaluation name or source is longer than Kura's 128-byte limit")
    return Planned(eval_id, str(evaluation.get("created") or ""), found, key, source, score, label,
                   comment_for(evaluation, run_id, long_value))


def plan(snapshot: dict[str, Any], run_id: str, *, source_mode: str = "evaluator",
         imported_from: str = "kura", target: str = "auto") -> tuple[list[Planned], list[Skip]]:
    """Turn a snapshot into annotations, sorted so the same input always gives the same batches.

    When two evaluations of one run land on the same Kura identity (target, key,
    source), only the one created last is written; the other is reported.
    """
    sessions = {s.get("id"): s for s in snapshot["sessions"]}
    chosen: dict[tuple[Target, str, str], tuple[Planned, dict[str, Any]]] = {}
    skips: list[Skip] = []
    for evaluation in snapshot["evaluations"]:
        item = _plan_one(evaluation, sessions, run_id, source_mode, imported_from, target)
        if isinstance(item, Skip):
            skips.append(item)
            continue
        entry = (item, evaluation)
        previous = chosen.get(item.identity())
        if previous is not None:
            loser, entry = sorted([previous, entry], key=lambda pair: _created_key(pair[1]))
            skips.append(Skip(loser[0].evaluation_id, loser[1].get("session_id"),
                              f"superseded by evaluation {entry[0].evaluation_id} (same Kura target, key "
                              f"and source in this run)"))
        chosen[item.identity()] = entry
    planned = sorted((p for p, _ in chosen.values()),
                     key=lambda p: (p.target.sort_key(), p.key, p.source, p.evaluation_id))
    return planned, skips


def idempotency_key(run_id: str, index: int, batch: list[Planned]) -> str:
    """`kitaru:<run>:b<index>:<content digest>`, at most 128 bytes.

    The digest covers the batch's annotations, so a retry of the same batch reuses
    the key (Kura skips it) while a batch whose content changed is never mistaken
    for a retry and dropped.
    """
    digest = hashlib.sha256(json.dumps([run_id, index, [p.annotation() for p in batch]],
                                       sort_keys=True).encode()).hexdigest()[:16]
    run = run_id if _SAFE_RUN_ID.match(run_id) else "sha256-" + hashlib.sha256(run_id.encode()).hexdigest()[:24]
    key = f"kitaru:{run}:b{index}:{digest}"
    assert _utf8_len(key) <= MAX_IDEMPOTENCY_BYTES
    return key


def batches(planned: list[Planned], run_id: str, size: int = MAX_BATCH) -> list[tuple[str, list[dict[str, Any]]]]:
    """Chunk into `POST /v1/annotations` bodies; every item of a batch shares its key."""
    if not 1 <= size <= MAX_BATCH:
        raise ValueError(f"batch size must be 1..{MAX_BATCH}")
    out = []
    for index, start in enumerate(range(0, len(planned), size)):
        chunk = planned[start:start + size]
        key = idempotency_key(run_id, index, chunk)
        out.append((key, [p.annotation(key) for p in chunk]))
    return out


# --------------------------------------------------------------------- services


def kura_service(url: str | None) -> Service:
    name, token = env_token(KURA_TOKEN_ENVS)
    return Service("Kura", resolve_base_url(url, KURA_URL_ENV, DEFAULT_KURA_URL, "--kura-url"),
                   token, name or KURA_TOKEN_ENVS[0], "admin role (needed for POST /v1/annotations)")


def kitaru_service(url: str | None) -> Service:
    name, token = env_token(KITARU_TOKEN_ENVS)
    if token.startswith(CONTROL_PLANE_KEY_PREFIX):
        raise HTTPFailure(f"{name} holds a ZenML Pro control-plane key ({CONTROL_PLANE_KEY_PREFIX}...); this "
                          "script sends the token as a bearer token as is, so use a Kitaru server API key "
                          "or a session token in KITARU_API_TOKEN")
    return Service("Kitaru", resolve_base_url(url, KITARU_URL_ENV, None, "--kitaru-url"),
                   token, name or KITARU_TOKEN_ENVS[0], "permission to read jobs, evaluations and sessions")


def _pages(service: Service, client: Any, path: str, params: dict[str, Any]) -> list[dict[str, Any]]:
    """Every item of a cursor-paged Kitaru list endpoint."""
    items: list[dict[str, Any]] = []
    params, seen = {**params, "size": KITARU_PAGE_SIZE}, set()
    while True:
        page = service.json(client, "GET", path, params=params)
        if not isinstance(page, dict) or not isinstance(page.get("items"), list):
            raise HTTPFailure(f"Kitaru GET {path} did not return a page")
        items += page["items"]
        cursor = page.get("next_cursor")
        if not cursor:
            return items
        if cursor in seen:
            raise HTTPFailure(f"Kitaru GET {path} returned the same cursor twice")
        seen.add(cursor)
        params["cursor"] = cursor


def fetch_job(service: Service, job_id: str) -> dict[str, Any]:
    """Snapshot of one Kitaru evaluation run: the job's evaluations and their sessions.

    `POST /api/v1/evaluations` creates one job with one evaluator task per
    (session, evaluator); every evaluation a task stores carries its `task_id`.
    """
    job = quote(job_id, safe="")
    with service.client() as client:
        tasks = _pages(service, client, f"/api/v1/jobs/{job}/tasks", {})
        task_ids = sorted({str(t["id"]) for t in tasks if isinstance(t, dict) and t.get("id")})
        evaluations: list[dict[str, Any]] = []
        for start in range(0, len(task_ids), TASK_IDS_PER_FILTER):
            chunk = task_ids[start:start + TASK_IDS_PER_FILTER]
            condition = {"field": "task_id", "op": "in", "value": chunk}
            evaluations += _pages(service, client, "/api/v1/evaluations",
                                  {"filter": json.dumps(condition), "sort": "created:asc"})
        session_ids = sorted({str(e["session_id"]) for e in evaluations if e.get("session_id")})
        sessions = [service.json(client, "GET", f"/api/v1/sessions/{quote(s, safe='')}") for s in session_ids]
    return {"format": SNAPSHOT_FORMAT, "run_id": job_id, "evaluations": evaluations, "sessions": sessions}


def missing_targets(service: Service, client: Any, planned: list[Planned]) -> set[tuple[str, str]]:
    """Kura threads and traces (`("thread"|"trace", id)`) that no longer exist (`404` or empty)."""
    wanted = sorted({("thread", p.target.thread_id) if p.target.thread_id else ("trace", p.target.trace_id)
                     for p in planned})
    missing = set()
    for kind, ident in wanted:
        response = service.request(client, "GET", f"/v1/{kind}s/{quote(str(ident), safe='')}",
                                   allow=frozenset({404}))
        if response.status_code == 404 or not response.content.strip():
            missing.add((kind, str(ident)))
    return missing


def write(service: Service, planned: list[Planned], run_id: str, batch_size: int = MAX_BATCH,
          check_targets: bool = True) -> dict[str, Any]:
    """Write the planned annotations; return a report of what Kura did."""
    report: dict[str, Any] = {"batches": [], "erased_in_kura": []}
    with service.client() as client:
        if check_targets and planned:
            gone = missing_targets(service, client, planned)
            keep = []
            for p in planned:
                kind, ident = ("thread", p.target.thread_id) if p.target.thread_id else ("trace", p.target.trace_id)
                if (kind, ident) in gone:
                    report["erased_in_kura"].append({"evaluation_id": p.evaluation_id, kind: ident})
                else:
                    keep.append(p)
            planned = keep
        for key, body in batches(planned, run_id, batch_size):
            # A 409 is a manifest CAS conflict; the batch-wide idempotency key makes a retry safe.
            receipt = service.json(client, "POST", "/v1/annotations", json=body,
                                   retry_statuses=frozenset({409, 429, 503}))
            report["batches"].append({"idempotency_key": key, "items": len(body),
                                      "annotations_added": receipt.get("annotations_added")})
    report["annotations_written"] = sum(b["annotations_added"] or 0 for b in report["batches"])
    return report


# -------------------------------------------------------------------------- CLI


def _cli() -> argparse.ArgumentParser:
    cli = argparse.ArgumentParser(description="Write Kitaru evaluation results back to Kura as annotations.")
    sub = cli.add_subparsers(dest="command", required=True)
    fetch = sub.add_parser("fetch", help="Read one Kitaru evaluation run into a snapshot file.")
    fetch.add_argument("--job", required=True, help="Kitaru job id returned by POST /api/v1/evaluations")
    fetch.add_argument("--kitaru-url", help=f"Kitaru server URL (default: ${KITARU_URL_ENV})")
    fetch.add_argument("--out", help="Write the snapshot here instead of stdout")
    put = sub.add_parser("write", help="Write a snapshot (or a live Kitaru job) into Kura.")
    source = put.add_mutually_exclusive_group(required=True)
    source.add_argument("--from-file", help="Snapshot written by `fetch`")
    source.add_argument("--job", help="Kitaru job id: fetch and write in one step")
    put.add_argument("--kitaru-url", help=f"Kitaru server URL (default: ${KITARU_URL_ENV})")
    put.add_argument("--kura-url", help=f"Kura URL (default: ${KURA_URL_ENV}, else {DEFAULT_KURA_URL})")
    put.add_argument("--run-id", help="Evaluation run id for the idempotency key (default: the job id)")
    put.add_argument("--source-mode", choices=SOURCE_MODES, default="evaluator",
                     help="evaluator: kitaru:<evaluator> (a re-run replaces the score); "
                          "versioned: kitaru:<evaluator>@<version> (versions sit side by side)")
    put.add_argument("--imported-from", default="kura", help="Kitaru imported_from value of Kura sessions")
    put.add_argument("--target", choices=TARGETS, default="auto",
                     help="Kura target for sessions without kura.grouping metadata")
    put.add_argument("--batch-size", type=int, default=MAX_BATCH, help=f"Items per request (max {MAX_BATCH})")
    put.add_argument("--dry-run", action="store_true", help="Print the annotations; call neither Kura nor "
                                                            "(with --from-file) Kitaru")
    return cli


def main(argv: list[str] | None = None) -> int:
    args = _cli().parse_args(argv)
    try:
        if args.command == "fetch":
            text = json.dumps(fetch_job(kitaru_service(args.kitaru_url), args.job), indent=2, ensure_ascii=False)
            if args.out:
                Path(args.out).write_text(text + "\n", encoding="utf-8")
            else:
                print(text)
            return 0
        if args.from_file:
            snapshot = load_snapshot(json.loads(Path(args.from_file).read_text(encoding="utf-8")))
        else:
            snapshot = load_snapshot(fetch_job(kitaru_service(args.kitaru_url), args.job))
        run_id = run_id_for(snapshot, args.run_id)
        planned, skips = plan(snapshot, run_id, source_mode=args.source_mode,
                              imported_from=args.imported_from, target=args.target)
        report: dict[str, Any] = {"run_id": run_id, "planned": len(planned),
                                  "skipped": [asdict(s) for s in skips]}
        if args.dry_run:
            report["batches"] = [{"idempotency_key": k, "annotations": body}
                                 for k, body in batches(planned, run_id, args.batch_size)]
        else:
            report.update(write(kura_service(args.kura_url), planned, run_id, args.batch_size))
    except (HTTPFailure, SnapshotError, ValueError, OSError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    print(json.dumps(report, indent=2, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
