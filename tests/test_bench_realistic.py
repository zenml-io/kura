"""Tests for the realistic agent-trace dataset generator in `scripts/realistic_dataset.py`."""

from __future__ import annotations

import sys
from collections import defaultdict
from pathlib import Path
from typing import Any

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))
import realistic_dataset as rd  # noqa: E402

N = 1_500


@pytest.fixture(scope="module")
def datasets() -> dict[str, list[dict[str, Any]]]:
    return {p: rd.generate(N, profile=p) for p in rd.PROFILES}


def _llm_by_thread(spans: list[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    out: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for s in spans:
        if s["name"] == "llm.generate":
            out[s["thread_id"]].append(s)
    return out


def test_same_seed_same_digest_and_seed_or_profile_changes_it(datasets: dict[str, Any]) -> None:
    mixed = rd.spans_digest(datasets["mixed"])
    assert rd.spans_digest(rd.generate(N, profile="mixed")) == mixed
    assert rd.spans_digest(rd.generate(N, seed=7, profile="mixed")) != mixed
    assert len({rd.spans_digest(d) for d in datasets.values()}) == len(rd.PROFILES)
    # A shorter run is an exact prefix of a longer one (streaming generator, no global state).
    assert rd.generate(300, profile="mixed") == datasets["mixed"][:300]


def test_exact_span_count_and_unique_ids(datasets: dict[str, Any]) -> None:
    for spans in datasets.values():
        assert len(spans) == N
        assert len({s["span_id"] for s in spans}) == N
        assert all(s["end_time_ms"] >= s["start_time_ms"] for s in spans)
    with pytest.raises(ValueError):
        rd.RealisticGenerator(profile="nope")


def test_prompts_share_growing_context(datasets: dict[str, Any]) -> None:
    for profile, spans in datasets.items():
        pairs = 0
        for llm in _llm_by_thread(spans).values():
            agent = llm[0]["agent"]
            header = f"<|system|>\n{rd_gen_system(agent)}\n<|tools|>\n"
            for prev, cur in zip(llm, llm[1:]):
                # Every prompt of an agent starts with its full system prompt + tool schemas.
                assert cur["prompt"].startswith(header)
                if "data:image/png;base64," in prev["prompt"]:
                    continue  # an inlined image is replaced by a placeholder in later prompts
                # Unless the context cap just evicted old turns, the previous prompt is an exact
                # prefix of the next one and the previous completion is part of what was appended.
                if _evicted(prev["prompt"]) != _evicted(cur["prompt"]):
                    continue
                pairs += 1
                assert cur["prompt"].startswith(prev["prompt"]) and len(cur["prompt"]) > len(prev["prompt"])
                assert prev["completion"] in cur["prompt"][len(prev["prompt"]) :]
        assert pairs > 300, (profile, pairs)


def _evicted(prompt: str) -> str:
    marker = "<|note|>\n[context compacted: "
    at = prompt.find(marker)
    return prompt[at : prompt.index("]", at)] if at >= 0 else ""


_GEN = rd.RealisticGenerator()


def rd_gen_system(agent: str) -> str:
    return _GEN.system_prompts[agent]


def test_system_prompts_and_tool_schemas_in_documented_ranges() -> None:
    sizes = {a: len(p) for a, p in _GEN.system_prompts.items()}
    assert all(2_000 <= n <= 21_000 for n in sizes.values()), sizes
    assert max(sizes.values()) > 4 * min(sizes.values())
    for agent, prompt in _GEN.system_prompts.items():
        assert (rd.REFUSAL in prompt) == (agent in rd.REFUSAL_POLICY_AGENTS)
        assert '"type": "function"' in _GEN.tool_schemas[agent]


def test_profiles_have_documented_shape(datasets: dict[str, Any]) -> None:
    def share(spans: list[dict[str, Any]], span_type: str) -> float:
        return sum(s["span_type"] == span_type for s in spans) / len(spans)

    def tool_bytes(spans: list[dict[str, Any]]) -> int:
        return sum(len(s["tool_io_text"] or "") for s in spans if "base64," not in (s["tool_io_text"] or "")[:40])

    chat, tools, mixed = datasets["chat"], datasets["tools"], datasets["mixed"]
    assert share(tools, "tool") > 0.3 > share(mixed, "tool") > share(chat, "tool") > 0.02
    assert share(chat, "agent") > 0.3  # many short turns
    assert tool_bytes(tools) > 3 * tool_bytes(chat)
    turns = lambda spans: max(s["turn_index"] for s in spans)  # noqa: E731
    assert turns(chat) >= 20 and turns(tools) <= 4
    for spans in datasets.values():
        assert {s["span_type"] for s in spans} >= {"agent", "llm", "tool"}
        assert all(s["attributes"]["style"] in rd.STYLES for s in spans)


def test_tool_output_and_blob_sizes_in_documented_ranges() -> None:
    spans = rd.generate(6_000, profile="tools")
    blobs, sizes = [], []
    for s in spans:
        for field in ("prompt", "tool_io_text"):
            text = s[field] or ""
            at = text.find("data:image/png;base64,")
            if at >= 0:
                blobs.append(len(text) - at)
        if s["span_type"] == "tool" and s["tool_name"] not in ("kb_search", "browser_screenshot"):
            sizes.append(len(s["tool_io_text"]))
    assert blobs and all(rd.MIN_IMAGE_BYTES * 0.99 <= b <= rd.MAX_IMAGE_BYTES * 1.01 for b in blobs)
    assert len(blobs) / len(spans) < 0.02  # a small fraction of spans
    assert min(sizes) >= rd.MIN_TOOL_BYTES * 0.85 and max(sizes) <= rd.MAX_TOOL_BYTES + 2_000
    assert sorted(sizes)[len(sizes) // 2] < 12_000 and max(sizes) > 100_000  # heavy tail


def test_long_running_late_eval_and_shared_documents(datasets: dict[str, Any]) -> None:
    spans = datasets["mixed"]
    by_trace: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for s in spans:
        by_trace[s["trace_id"]].append(s)
    long_tools = [s for s in spans if s["span_type"] == "tool" and s["end_time_ms"] - s["start_time_ms"] >= 5 * 60_000]
    assert long_tools and max(s["end_time_ms"] - s["start_time_ms"] for s in long_tools) <= 3 * rd.HOUR_MS
    evals = [s for s in spans if s["span_type"] == "eval"]
    assert evals
    position = {s["span_id"]: i for i, s in enumerate(spans)}
    late = 0
    for e in evals:
        siblings = [s for s in by_trace[e["trace_id"]] if s["span_type"] != "eval"]
        if not siblings:
            continue  # the trace itself fell outside this (truncated) dataset
        lag = e["start_time_ms"] - max(s["end_time_ms"] for s in siblings)
        assert 4 * rd.HOUR_MS <= lag <= 8 * rd.HOUR_MS
        assert e["attributes"]["eval"]["verdict"] in ("pass", "fail")
        late += position[e["span_id"]] - max(position[s["span_id"]] for s in siblings) > 100
    assert late >= len(evals) // 2  # arrives well after its trace in the ingest stream
    # Retrieved KB chunks are reused across traces.
    seen: dict[str, set[str]] = defaultdict(set)
    for s in spans:
        if s["tool_name"] == "kb_search":
            for chunk in s["tool_io_text"].split("\n---\n"):
                seen[chunk[:17]].add(s["trace_id"])
    assert max(len(v) for v in seen.values()) >= 5


def test_needles_and_near_misses_are_planted() -> None:
    spans = rd.generate(6_000, profile="mixed")
    tool_text = "\n".join(s["tool_io_text"] for s in spans if s["tool_io_text"] and s["tool_name"] != "browser_screenshot")
    for variant, _, _ in rd.IDENT_VARIANTS:
        assert variant in tool_text, variant
    assert rd.NEEDLE_TRACEBACK in tool_text and "deadlock" in tool_text.lower()
    completions = [s["completion"] for s in spans if s["completion"]]
    refusals = sum(rd.REFUSAL.lower() in c.lower() for c in completions)
    assert 0 < refusals < len(completions) * 0.05
    # The instruction lives in system prompts, so prompt hits vastly outnumber real refusals.
    assert sum(rd.REFUSAL in (s["prompt"] or "") for s in spans) > 10 * refusals
    prompts = "\n".join(s["prompt"] for s in spans if s["span_type"] == "agent")
    assert rd.NEEDLE_ACCOUNT in prompts and f"{rd.NEEDLE_ACCOUNT}1" in prompts
    assert len(rd.LONG_URL) > 64
