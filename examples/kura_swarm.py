#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.14"
# dependencies = [
#   "httpx>=0.28",
# ]
# ///
"""Classify recent Kura agent threads and write labels back as thread annotations.

Demonstrates the Raindrop-style external `swarm()` loop without putting an LLM
inside `kura-engine`:
  1. Fetch recent threads via `GET /v1/threads` and read each transcript via
     `GET /v1/threads/{thread_id}?detail=true`.
  2. Run a classifier per thread (deterministic local heuristic by default, or
     any OpenAI-compatible chat endpoint when `OPENAI_API_KEY` is set).
  3. Write labels + scores back to Kura via `POST /v1/annotations` targeting
     `thread_id` with deterministic `idempotency_key`s.
  4. Immediately roll up the new labels via `POST /v1/aggregate` at `grain="threads"`.

Usage:
  uv run examples/kura_swarm.py --kura-url http://127.0.0.1:18095 --key swarm:user_frustrated
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any

import httpx


@dataclass(frozen=True)
class Classification:
    thread_id: str
    label: str
    score: float
    comment: str


def fetch_thread_spans(client: httpx.Client, base_url: str, thread_id: str) -> list[dict[str, Any]]:
    resp = client.get(f"{base_url}/v1/threads/{thread_id}", params={"detail": "true"})
    resp.raise_for_status()
    return [json.loads(line) for line in resp.text.splitlines() if line.strip()]


def classify_heuristic(thread_id: str, spans: list[dict[str, Any]], prompt_goal: str) -> Classification:
    """Fast local fallback classifier when no LLM API key is configured."""
    errors = sum(1 for s in spans if str(s.get("status", "")).lower() in {"error", "timeout"})
    prompts = [str(s.get("prompt") or "").strip().lower() for s in spans if s.get("prompt")]
    repeated = len(prompts) - len(set(prompts))
    frustration_words = ("again", "still broken", "doesn't work", "wrong", "frustrated", "stuck")
    has_cue = any(w in p for p in prompts for w in frustration_words)

    if errors >= 2 or repeated >= 1 or has_cue:
        score = min(1.0, 0.55 + 0.15 * errors + 0.2 * repeated + (0.2 if has_cue else 0.0))
        return Classification(
            thread_id=thread_id,
            label="yes",
            score=round(score, 3),
            comment=f"heuristic({prompt_goal[:40]}): errors={errors}, repeated_prompts={repeated}",
        )
    return Classification(
        thread_id=thread_id,
        label="no",
        score=0.05 if errors == 0 else 0.25,
        comment=f"heuristic({prompt_goal[:40]}): errors={errors}, clean_session",
    )


def classify_openai(
    client: httpx.Client,
    thread_id: str,
    spans: list[dict[str, Any]],
    prompt_goal: str,
    model: str,
    api_base: str,
    api_key: str,
) -> Classification:
    """Optional OpenAI-compatible structured JSON classifier."""
    lines = []
    for s in spans[:30]:
        role = s.get("span_type", "span")
        status = s.get("status", "ok")
        text = (s.get("prompt") or s.get("completion") or s.get("tool_io_text") or "")[:300]
        lines.append(f"[{role}/{status}] {s.get('name', '')}: {text}")
    transcript = "\n".join(lines)

    resp = client.post(
        f"{api_base.rstrip('/')}/chat/completions",
        headers={"Authorization": f"Bearer {api_key}"},
        json={
            "model": model,
            "temperature": 0,
            "response_format": {"type": "json_object"},
            "messages": [
                {
                    "role": "system",
                    "content": (
                        "Classify the agent conversation transcript for the requested criterion. "
                        'Return JSON: {"label": "yes"|"no", "score": 0.0..1.0, "comment": "short reason"}.'
                    ),
                },
                {
                    "role": "user",
                    "content": f"Criterion: {prompt_goal}\n\nTranscript:\n{transcript}",
                },
            ],
        },
    )
    resp.raise_for_status()
    raw = resp.json()["choices"][0]["message"]["content"]
    parsed = json.loads(raw)
    return Classification(
        thread_id=thread_id,
        label=str(parsed.get("label", "unknown")).strip().lower(),
        score=float(parsed.get("score", 0.0)),
        comment=str(parsed.get("comment", ""))[:300],
    )


def run_swarm(
    base_url: str,
    key: str,
    criterion: str,
    limit: int,
    workers: int,
    model: str,
    source: str,
    admin_token: str | None = None,
) -> dict[str, Any]:
    api_key = os.environ.get("OPENAI_API_KEY", "").strip()
    api_base = os.environ.get("OPENAI_BASE_URL", "https://api.openai.com/v1")
    kura_headers: dict[str, str] = {}
    if admin_token:
        kura_headers["Authorization"] = f"Bearer {admin_token}"

    with httpx.Client(timeout=30.0, headers=kura_headers) as client:
        threads_resp = client.get(f"{base_url}/v1/threads", params={"limit": limit})
        threads_resp.raise_for_status()
        threads = threads_resp.json()
        if not threads:
            return {"threads_classified": 0, "aggregate": None}

        def _classify_one(thread_row: dict[str, Any]) -> Classification:
            tid = thread_row["thread_id"]
            spans = fetch_thread_spans(client, base_url, tid)
            if api_key:
                return classify_openai(client, tid, spans, criterion, model, api_base, api_key)
            return classify_heuristic(tid, spans, criterion)

        with ThreadPoolExecutor(max_workers=max(1, min(workers, 16))) as pool:
            results = list(pool.map(_classify_one, threads))

        # One deterministic content-hashed batch idempotency key covering every classified thread
        # + its latest timestamp so re-running with a larger `--limit` or new turns NEVER drops
        # new labels, while retrying the exact same batch stays idempotent.
        fingerprint_rows = sorted(
            (
                r.thread_id,
                next((t.get("last_start_ms") for t in threads if t["thread_id"] == r.thread_id), 0),
                r.label,
                round(r.score, 4),
            )
            for r in results
        )
        batch_digest = hashlib.sha256(
            json.dumps([source, key, fingerprint_rows], separators=(",", ":")).encode("utf-8")
        ).hexdigest()[:24]
        batch_idempotency_key = f"{source}:{batch_digest}"

        payload = [
            {
                "thread_id": r.thread_id,
                "key": key,
                "label": r.label,
                "score": r.score,
                "comment": r.comment,
                "source": source,
                "idempotency_key": batch_idempotency_key,
            }
            for r in results
        ]
        ann_resp = client.post(f"{base_url}/v1/annotations", json=payload)
        ann_resp.raise_for_status()
        receipt = ann_resp.json()

        agg_resp = client.post(
            f"{base_url}/v1/aggregate",
            json={
                "grain": "threads",
                "group_by": [f"label.{key}"],
                "score_keys": [key],
                "sort_by": "count",
                "limit": 20,
            },
        )
        agg_resp.raise_for_status()
        return {
            "mode": "openai" if api_key else "heuristic",
            "threads_classified": len(results),
            "replayed_idempotent_batch": receipt.get("annotations_added", 0) == 0,
            "annotation_receipt": receipt,
            "aggregate": agg_resp.json(),
        }


def main() -> int:
    parser = argparse.ArgumentParser(description="Run an external swarm classifier over Kura threads.")
    parser.add_argument("--kura-url", default="http://127.0.0.1:18095", help="Base URL of running Kura server.")
    parser.add_argument(
        "--admin-token",
        default=os.environ.get("KURA_ADMIN_TOKEN", ""),
        help="Optional bearer token when Kura runs with --admin-token / KURA_ADMIN_TOKEN.",
    )
    parser.add_argument("--key", default="swarm:user_frustrated", help="Annotation key to write.")
    parser.add_argument(
        "--criterion",
        default="Did the user show frustration, repeat themselves, or hit repeated tool errors?",
        help="Classification prompt criterion.",
    )
    parser.add_argument("--limit", type=int, default=50, help="Max recent threads to classify.")
    parser.add_argument("--workers", type=int, default=8, help="Parallel classifier workers.")
    parser.add_argument("--model", default="gpt-4o-mini", help="Model name when OPENAI_API_KEY is set.")
    parser.add_argument("--source", default="kura-swarm-v1", help="Annotation source identifier.")
    args = parser.parse_args()

    summary = run_swarm(
        base_url=args.kura_url.rstrip("/"),
        key=args.key,
        criterion=args.criterion,
        limit=args.limit,
        workers=args.workers,
        model=args.model,
        source=args.source,
        admin_token=args.admin_token.strip() or None,
    )
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
