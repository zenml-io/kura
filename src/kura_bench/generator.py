"""Deterministic AI agent trace generator.

Produces realistic agent-shaped traces (not toy microservice spans):
- Multi-turn threads spanning 3-8 traces per thread_id.
- Deep nested span trees (depth 3-6) per trace.
- Large repeated prompt/tool payloads (50 KB - 5 MB) alongside small metadata columns.
- Late-arriving spans (4-8 simulated hours after root span) ordered by arrival_time_ms
  so spans of a trace arrive scattered across time/batches like production.
- Messy, sparse, high-cardinality nested JSON attributes.
- Dedicated 200 MB single-trace memory stress fixture.

Streams directly to Zstd-compressed Parquet batches to keep disk and RAM usage bounded.
"""

from __future__ import annotations

import hashlib
import json
import random
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

# Fixed simulation epoch: 2026-11-01T00:00:00Z in milliseconds
BASE_EPOCH_MS = 1_793_491_200_000
HOUR_MS = 3_600_000

AGENTS = (
    "research-agent",
    "code-reviewer",
    "sql-analyst",
    "support-triage",
    "deploy-bot",
)

MODELS = (
    ("claude-sonnet-4-6", "anthropic"),
    ("claude-opus-4-6", "anthropic"),
    ("gpt-5.4", "openai"),
    ("gemini-2.5-pro", "google"),
    ("deepseek-r1", "deepseek"),
)

TOOLS = (
    "web_search",
    "read_file",
    "bash_exec",
    "sql_query",
    "vector_lookup",
    "github_pr_diff",
)

# Single lowercase alphabetic tokens immune to tokenizer/stemmer drift across FTS engines
FTS_KEYWORDS = {
    "rare": "errwatchdogx",      # ~0.3% of spans
    "medium": "errratelimitx",   # ~2.5% of spans
    "common": "errcompactx",     # ~10% of spans
}

PRESETS: dict[str, dict[str, int]] = {
    "dev": {"target_spans": 12_000, "batch_size": 2_000},
    "medium": {"target_spans": 50_000, "batch_size": 4_000},
    "bench": {"target_spans": 150_000, "batch_size": 5_000},
    "full": {"target_spans": 1_000_000, "batch_size": 10_000},
}

SPAN_ARROW_SCHEMA = pa.schema(
    [
        pa.field("trace_id", pa.string(), nullable=False),
        pa.field("span_id", pa.string(), nullable=False),
        pa.field("parent_span_id", pa.string(), nullable=True),
        pa.field("thread_id", pa.string(), nullable=False),
        pa.field("turn_index", pa.int32(), nullable=False),
        pa.field("agent", pa.string(), nullable=False),
        pa.field("name", pa.string(), nullable=False),
        pa.field("span_type", pa.string(), nullable=False),
        pa.field("status", pa.string(), nullable=False),
        pa.field("model", pa.string(), nullable=True),
        pa.field("provider", pa.string(), nullable=True),
        pa.field("tool_name", pa.string(), nullable=True),
        pa.field("start_time_ms", pa.int64(), nullable=False),
        pa.field("end_time_ms", pa.int64(), nullable=False),
        pa.field("arrival_time_ms", pa.int64(), nullable=False),
        pa.field("input_tokens", pa.int32(), nullable=False),
        pa.field("output_tokens", pa.int32(), nullable=False),
        pa.field("cost_usd", pa.float64(), nullable=False),
        pa.field("prompt", pa.large_string(), nullable=True),
        pa.field("completion", pa.large_string(), nullable=True),
        pa.field("tool_io_text", pa.large_string(), nullable=True),
        pa.field("attributes_json", pa.large_string(), nullable=False),
    ]
)


@dataclass
class DatasetManifest:
    seed: int
    preset: str
    total_spans: int
    total_traces: int
    total_threads: int
    late_arriving_traces: int
    raw_payload_bytes: int
    parquet_bytes: int
    min_start_time_ms: int
    max_start_time_ms: int
    min_arrival_time_ms: int
    max_arrival_time_ms: int
    parquet_files: list[str]
    sample_trace_ids: list[str]
    late_trace_ids: list[str]
    sample_thread_ids: list[str]
    filter_spec: dict[str, Any]
    fts_keywords: dict[str, str]
    generation_seconds: float


class _PayloadCorpus:
    """Pre-built deterministic text blocks simulating repeated prompts & realistic tool output.

    Using a pool of realistic domain paragraphs (instead of repeating a single byte) keeps
    compression ratios realistic (~4-8x with Zstd) while generating 50 KB - 5 MB payloads fast.
    """

    def __init__(self, seed: int) -> None:
        rng = random.Random(seed ^ 0x5A5A5A5A)
        vocab = [
            "orchestrator", "checkpoint", "retrieval", "embedding", "sandbox", "latency",
            "compaction", "segment", "parquet", "vortex", "telemetry", "serialization",
            "token", "budget", "guardrail", "citation", "fallback", "timeout", "retry",
            "schema", "migration", "pipeline", "artifact", "snapshot", "metadata", "vector",
            "ranking", "reranker", "prompt", "system", "assistant", "planner", "verifier",
            "container", "cluster", "throughput", "backpressure", "transaction", "manifest",
            "quorum", "durable", "object_store", "conditional_put", "partition", "pruning",
            "predicate", "pushdown", "dictionary", "bloom_filter", "inverted_index",
        ]
        # 64 distinct ~2 KB paragraphs to assemble realistic prompts and tool outputs
        self.paragraphs: list[str] = []
        for idx in range(64):
            lines = [f"[section:{idx:02d}] Agent execution trace block {idx}."]
            for line_i in range(18):
                words = [rng.choice(vocab) for _ in range(14)]
                lines.append(
                    f"  step={idx}.{line_i} status=ok detail=\"{' '.join(words)}\" "
                    f"latency_ms={rng.randint(4, 950)} score={rng.random():.4f}"
                )
            self.paragraphs.append("\n".join(lines) + "\n")

        # 5 shared system prompts (~16 KB each), one per agent — realistic high repetition!
        self.system_prompts: dict[str, str] = {}
        for i, agent in enumerate(AGENTS):
            header = f"<system agent={agent} version=2026.11>\nYou are {agent}. Follow strict verification.\n"
            body = "".join(self.paragraphs[(i * 7 + j) % len(self.paragraphs)] for j in range(8))
            self.system_prompts[agent] = header + body + "</system>\n"

    def build_text(
        self,
        rng: random.Random,
        target_bytes: int,
        prefix: str = "",
        inject_keywords: list[str] | None = None,
    ) -> str:
        parts: list[str] = []
        size = 0
        if prefix:
            parts.append(prefix)
            size += len(prefix)
        if inject_keywords:
            marker = f"\n[diagnostic_event] {' '.join(inject_keywords)}\n"
            parts.append(marker)
            size += len(marker)

        # Pick a few base chunks and assemble quickly to target_bytes
        if size < target_bytes:
            # Build a ~32 KB deterministic block for fast assembly of multi-MB payloads
            start_idx = rng.randrange(len(self.paragraphs))
            block = "".join(
                self.paragraphs[(start_idx + k) % len(self.paragraphs)] for k in range(16)
            )
            block_len = len(block)
            while size + block_len <= target_bytes:
                parts.append(block)
                size += block_len
            remaining = target_bytes - size
            if remaining > 0:
                tail = self.paragraphs[rng.randrange(len(self.paragraphs))]
                while len(tail) < remaining:
                    tail += self.paragraphs[rng.randrange(len(self.paragraphs))]
                parts.append(tail[:remaining])

        return "".join(parts)


_CROCKFORD = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"


def encode_ulid(timestamp_ms: int, rand_80bits: int) -> str:
    """Encode a 48-bit timestamp + 80-bit entropy into a canonical 26-char Crockford Base32 ULID."""
    val = ((timestamp_ms & ((1 << 48) - 1)) << 80) | (rand_80bits & ((1 << 80) - 1))
    chars = ["0"] * 26
    for i in range(25, -1, -1):
        chars[i] = _CROCKFORD[val & 31]
        val >>= 5
    return "".join(chars)


def ulid_from_u128(val: int) -> str:
    """Encode an arbitrary 128-bit integer as a canonical 26-char ULID string."""
    chars = ["0"] * 26
    for i in range(25, -1, -1):
        chars[i] = _CROCKFORD[val & 31]
        val >>= 5
    return "".join(chars)


def ulid_to_hex(ulid_str: str) -> str:
    """Convert a 26-char Crockford Base32 ULID into a 32-char lowercase hex string."""
    val = 0
    for ch in ulid_str.upper():
        idx = _CROCKFORD.index(ch)
        val = (val << 5) | idx
    return f"{val:032x}"


def _det_ulid(seed: int, label: str, timestamp_ms: int) -> str:
    digest = hashlib.blake2b(f"{seed}:{label}".encode("utf-8"), digest_size=10).digest()
    rand80 = int.from_bytes(digest, "big")
    return encode_ulid(timestamp_ms, rand80)


def _pick_keywords(rng: random.Random) -> list[str]:
    kws: list[str] = []
    if rng.random() < 0.003:
        kws.append(FTS_KEYWORDS["rare"])
    if rng.random() < 0.025:
        kws.append(FTS_KEYWORDS["medium"])
    if rng.random() < 0.10:
        kws.append(FTS_KEYWORDS["common"])
    return kws


def _pick_payload_size(rng: random.Random, span_type: str) -> int:
    """Realistic heavy-tailed AI agent payload distribution (50 KB - 5 MB on heavy spans)."""
    r = rng.random()
    if span_type == "llm":
        if r < 0.006:
            return rng.randint(1_000_000, 4_500_000)   # 1 - 4.5 MB jumbo context
        if r < 0.16:
            return rng.randint(55_000, 450_000)        # 55 - 450 KB long multi-turn prompt
        if r < 0.55:
            return rng.randint(16_000, 48_000)         # 16 - 48 KB standard system + turn
        return rng.randint(2_000, 12_000)
    if span_type == "tool":
        if r < 0.004:
            return rng.randint(1_000_000, 5_000_000)   # 1 - 5 MB tool dump (HTML / repo / SQL)
        if r < 0.12:
            return rng.randint(50_000, 350_000)        # 50 - 350 KB tool output
        return rng.randint(512, 8_000)
    return rng.randint(256, 2_048)


def _messy_attributes(
    rng: random.Random,
    *,
    agent: str,
    thread_id: str,
    turn_index: int,
    status: str,
    span_type: str,
    model: str | None,
    tool_name: str | None,
    trace_idx: int,
    span_idx: int,
) -> str:
    attrs: dict[str, Any] = {
        "agent": agent,
        "thread_id": thread_id,
        "turn_index": turn_index,
        "env": "prod" if rng.random() < 0.85 else "staging",
        "customer_tier": rng.choice(("enterprise", "growth", "free")),
        "service": {"name": f"kura-{agent}", "version": f"0.{rng.randint(1, 9)}.{rng.randint(0, 20)}"},
    }
    if model is not None:
        attrs["gen_ai"] = {
            "request": {"model": model, "temperature": round(rng.uniform(0.0, 1.0), 2)},
            "usage": {"cache_hit": rng.random() < 0.45},
        }
    if tool_name is not None:
        attrs["tool"] = {
            "name": tool_name,
            "exit_code": 0 if status == "ok" else rng.choice((1, 124, 137)),
            "bytes_returned": rng.randint(128, 500_000),
        }
    if status != "ok":
        attrs["error"] = {
            "kind": "TimeoutError" if status == "timeout" else rng.choice(("RateLimitError", "ToolCrash", "SchemaValidationError")),
            "retry": {"attempt": rng.randint(1, 4), "recoverable": rng.random() < 0.6},
        }
    # High-cardinality sparse keys mimicking real messy agent instrumentation
    if rng.random() < 0.35:
        attrs[f"custom_tag_{rng.randint(0, 499)}"] = f"val_{trace_idx}_{span_idx}"
    if rng.random() < 0.20:
        attrs["eval"] = {
            "groundedness": round(rng.uniform(0.4, 1.0), 3),
            "reviewer": rng.choice(("llm-judge-v2", "human-qa", "automated-ci")),
        }
    if span_type == "annotation":
        attrs["annotation"] = {
            "late_arrival": True,
            "verdict": rng.choice(("pass", "fail", "needs_review")),
        }
    return json.dumps(attrs, separators=(",", ":"))


def _generate_trace_spans(
    rng: random.Random,
    corpus: _PayloadCorpus,
    *,
    seed: int,
    trace_idx: int,
    thread_id: str,
    turn_index: int,
    agent: str,
    trace_start_ms: int,
    has_late_arrival: bool,
) -> tuple[list[dict[str, Any]], int]:
    """Generate one deep agent span tree (depth 3-6) with optional 4h+ late-arriving spans."""
    trace_id = _det_ulid(seed, f"trace:{trace_idx}", trace_start_ms)
    spans: list[dict[str, Any]] = []
    raw_bytes = 0
    local_idx = 0

    def next_span_id(ts_ms: int | None = None) -> str:
        nonlocal local_idx
        sid = _det_ulid(seed, f"span:{trace_idx}:{local_idx}", ts_ms or trace_start_ms)
        local_idx += 1
        return sid

    def pick_status(is_error_trace: bool) -> str:
        if is_error_trace:
            return rng.choice(("error", "timeout"))
        r = rng.random()
        if r < 0.06:
            return "error"
        if r < 0.08:
            return "timeout"
        return "ok"

    trace_has_error = rng.random() < 0.14
    root_id = next_span_id()
    t_cursor = trace_start_ms
    n_steps = rng.randint(2, 5)
    sys_prompt = corpus.system_prompts[agent]

    # Reserve root span slot; fill end_time_ms after children finish
    root_status = "error" if trace_has_error else "ok"
    child_spans: list[dict[str, Any]] = []

    for step_i in range(n_steps):
        # Depth 2: planner / turn step
        step_id = next_span_id()
        step_start = t_cursor + rng.randint(10, 120)
        step_cursor = step_start

        # Depth 3: LLM call
        model, provider = rng.choice(MODELS)
        llm_id = next_span_id()
        llm_start = step_cursor + rng.randint(5, 60)
        llm_dur = rng.randint(250, 4_500)
        llm_status = pick_status(trace_has_error and step_i == n_steps - 1)
        kws = _pick_keywords(rng)
        prompt_size = _pick_payload_size(rng, "llm")
        prompt_txt = corpus.build_text(
            rng,
            target_bytes=prompt_size,
            prefix=sys_prompt if prompt_size >= len(sys_prompt) else "",
            inject_keywords=kws,
        )
        comp_txt = corpus.build_text(rng, target_bytes=rng.randint(400, 4_000))
        in_tok = max(64, len(prompt_txt) // 4)
        out_tok = max(16, len(comp_txt) // 4)
        attrs_json = _messy_attributes(
            rng,
            agent=agent,
            thread_id=thread_id,
            turn_index=turn_index,
            status=llm_status,
            span_type="llm",
            model=model,
            tool_name=None,
            trace_idx=trace_idx,
            span_idx=local_idx,
        )
        raw_bytes += len(prompt_txt) + len(comp_txt) + len(attrs_json)
        child_spans.append(
            {
                "trace_id": trace_id,
                "span_id": llm_id,
                "parent_span_id": step_id,
                "thread_id": thread_id,
                "turn_index": turn_index,
                "agent": agent,
                "name": "llm.chat",
                "span_type": "llm",
                "status": llm_status,
                "model": model,
                "provider": provider,
                "tool_name": None,
                "start_time_ms": llm_start,
                "end_time_ms": llm_start + llm_dur,
                "arrival_time_ms": llm_start + llm_dur + rng.randint(20, 400),
                "input_tokens": in_tok,
                "output_tokens": out_tok,
                "cost_usd": round(in_tok * 3e-6 + out_tok * 1.5e-5, 6),
                "prompt": prompt_txt,
                "completion": comp_txt,
                "tool_io_text": None,
                "attributes_json": attrs_json,
            }
        )
        step_cursor = llm_start + llm_dur

        # Depth 3-5: 1 to 3 tool calls (with optional nested sub-agent call for depth 5-6)
        n_tools = rng.randint(1, 3)
        for _ in range(n_tools):
            tool = rng.choice(TOOLS)
            tool_id = next_span_id()
            tool_start = step_cursor + rng.randint(5, 80)
            tool_dur = rng.randint(40, 2_200)
            tool_status = pick_status(False)
            tool_kws = _pick_keywords(rng)
            tool_size = _pick_payload_size(rng, "tool")
            tool_txt = corpus.build_text(
                rng,
                target_bytes=tool_size,
                prefix=f"tool={tool} agent={agent} trace={trace_id}\n",
                inject_keywords=tool_kws,
            )
            t_attrs = _messy_attributes(
                rng,
                agent=agent,
                thread_id=thread_id,
                turn_index=turn_index,
                status=tool_status,
                span_type="tool",
                model=None,
                tool_name=tool,
                trace_idx=trace_idx,
                span_idx=local_idx,
            )
            raw_bytes += len(tool_txt) + len(t_attrs)
            child_spans.append(
                {
                    "trace_id": trace_id,
                    "span_id": tool_id,
                    "parent_span_id": step_id,
                    "thread_id": thread_id,
                    "turn_index": turn_index,
                    "agent": agent,
                    "name": f"tool.{tool}",
                    "span_type": "tool",
                    "status": tool_status,
                    "model": None,
                    "provider": None,
                    "tool_name": tool,
                    "start_time_ms": tool_start,
                    "end_time_ms": tool_start + tool_dur,
                    "arrival_time_ms": tool_start + tool_dur + rng.randint(15, 350),
                    "input_tokens": 0,
                    "output_tokens": 0,
                    "cost_usd": 0.0,
                    "prompt": None,
                    "completion": None,
                    "tool_io_text": tool_txt,
                    "attributes_json": t_attrs,
                }
            )
            # Optional nested depth-4 retrieval / depth-5 guardrail under tool
            if rng.random() < 0.35:
                ret_id = next_span_id()
                ret_start = tool_start + 10
                ret_dur = max(10, tool_dur // 2)
                ret_txt = corpus.build_text(rng, target_bytes=rng.randint(1_000, 6_000))
                r_attrs = _messy_attributes(
                    rng,
                    agent=agent,
                    thread_id=thread_id,
                    turn_index=turn_index,
                    status="ok",
                    span_type="retrieval",
                    model=None,
                    tool_name="vector_lookup",
                    trace_idx=trace_idx,
                    span_idx=local_idx,
                )
                raw_bytes += len(ret_txt) + len(r_attrs)
                child_spans.append(
                    {
                        "trace_id": trace_id,
                        "span_id": ret_id,
                        "parent_span_id": tool_id,
                        "thread_id": thread_id,
                        "turn_index": turn_index,
                        "agent": agent,
                        "name": "retrieval.vector",
                        "span_type": "retrieval",
                        "status": "ok",
                        "model": None,
                        "provider": None,
                        "tool_name": "vector_lookup",
                        "start_time_ms": ret_start,
                        "end_time_ms": ret_start + ret_dur,
                        "arrival_time_ms": ret_start + ret_dur + rng.randint(10, 200),
                        "input_tokens": 0,
                        "output_tokens": 0,
                        "cost_usd": 0.0,
                        "prompt": None,
                        "completion": None,
                        "tool_io_text": ret_txt,
                        "attributes_json": r_attrs,
                    }
                )
                if rng.random() < 0.5:
                    guard_id = next_span_id()
                    g_attrs = _messy_attributes(
                        rng,
                        agent=agent,
                        thread_id=thread_id,
                        turn_index=turn_index,
                        status="ok",
                        span_type="guardrail",
                        model=None,
                        tool_name=None,
                        trace_idx=trace_idx,
                        span_idx=local_idx,
                    )
                    raw_bytes += len(g_attrs)
                    child_spans.append(
                        {
                            "trace_id": trace_id,
                            "span_id": guard_id,
                            "parent_span_id": ret_id,
                            "thread_id": thread_id,
                            "turn_index": turn_index,
                            "agent": agent,
                            "name": "guardrail.check",
                            "span_type": "guardrail",
                            "status": "ok",
                            "model": None,
                            "provider": None,
                            "tool_name": None,
                            "start_time_ms": ret_start + 5,
                            "end_time_ms": ret_start + max(8, ret_dur - 5),
                            "arrival_time_ms": ret_start + ret_dur + rng.randint(10, 200),
                            "input_tokens": 0,
                            "output_tokens": 0,
                            "cost_usd": 0.0,
                            "prompt": None,
                            "completion": None,
                            "tool_io_text": None,
                            "attributes_json": g_attrs,
                        }
                    )
            step_cursor = tool_start + tool_dur

        s_attrs = _messy_attributes(
            rng,
            agent=agent,
            thread_id=thread_id,
            turn_index=turn_index,
            status="ok",
            span_type="agent",
            model=None,
            tool_name=None,
            trace_idx=trace_idx,
            span_idx=local_idx,
        )
        raw_bytes += len(s_attrs)
        child_spans.append(
            {
                "trace_id": trace_id,
                "span_id": step_id,
                "parent_span_id": root_id,
                "thread_id": thread_id,
                "turn_index": turn_index,
                "agent": agent,
                "name": f"agent.step_{step_i}",
                "span_type": "agent",
                "status": "ok",
                "model": None,
                "provider": None,
                "tool_name": None,
                "start_time_ms": step_start,
                "end_time_ms": step_cursor + 10,
                "arrival_time_ms": step_cursor + rng.randint(20, 300),
                "input_tokens": 0,
                "output_tokens": 0,
                "cost_usd": 0.0,
                "prompt": None,
                "completion": None,
                "tool_io_text": None,
                "attributes_json": s_attrs,
            }
        )
        t_cursor = step_cursor + 20

    # Root span
    root_attrs = _messy_attributes(
        rng,
        agent=agent,
        thread_id=thread_id,
        turn_index=turn_index,
        status=root_status,
        span_type="agent",
        model=None,
        tool_name=None,
        trace_idx=trace_idx,
        span_idx=0,
    )
    raw_bytes += len(root_attrs)
    spans.append(
        {
            "trace_id": trace_id,
            "span_id": root_id,
            "parent_span_id": None,
            "thread_id": thread_id,
            "turn_index": turn_index,
            "agent": agent,
            "name": "agent.run",
            "span_type": "agent",
            "status": root_status,
            "model": None,
            "provider": None,
            "tool_name": None,
            "start_time_ms": trace_start_ms,
            "end_time_ms": t_cursor + 25,
            "arrival_time_ms": t_cursor + rng.randint(50, 500),
            "input_tokens": 0,
            "output_tokens": 0,
            "cost_usd": 0.0,
            "prompt": None,
            "completion": None,
            "tool_io_text": None,
            "attributes_json": root_attrs,
        }
    )
    spans.extend(child_spans)

    # Late-arriving spans (4 to 8 simulated hours later) — async evals / human feedback!
    if has_late_arrival:
        n_late = rng.randint(1, 2)
        for late_i in range(n_late):
            delay_ms = rng.randint(4 * HOUR_MS, 8 * HOUR_MS)
            late_start = t_cursor + delay_ms
            late_dur = rng.randint(150, 3_000)
            late_id = next_span_id()
            late_txt = corpus.build_text(
                rng,
                target_bytes=rng.randint(2_000, 12_000),
                prefix=f"late_annotation={late_i} trace={trace_id} delay_hours={delay_ms / HOUR_MS:.2f}\n",
                inject_keywords=_pick_keywords(rng),
            )
            late_attrs = _messy_attributes(
                rng,
                agent=agent,
                thread_id=thread_id,
                turn_index=turn_index,
                status="ok",
                span_type="annotation",
                model=None,
                tool_name=None,
                trace_idx=trace_idx,
                span_idx=local_idx,
            )
            raw_bytes += len(late_txt) + len(late_attrs)
            spans.append(
                {
                    "trace_id": trace_id,
                    "span_id": late_id,
                    "parent_span_id": root_id,
                    "thread_id": thread_id,
                    "turn_index": turn_index,
                    "agent": agent,
                    "name": "eval.late_annotation",
                    "span_type": "annotation",
                    "status": "ok",
                    "model": None,
                    "provider": None,
                    "tool_name": None,
                    "start_time_ms": late_start,
                    "end_time_ms": late_start + late_dur,
                    "arrival_time_ms": late_start + late_dur + rng.randint(10, 500),
                    "input_tokens": 0,
                    "output_tokens": 0,
                    "cost_usd": 0.0,
                    "prompt": None,
                    "completion": late_txt,
                    "tool_io_text": None,
                    "attributes_json": late_attrs,
                }
            )

    return spans, raw_bytes


def _write_rows_parquet(rows: list[dict[str, Any]], path: Path) -> int:
    """Write a batch of span dicts to a Zstd-compressed Parquet file and return byte size."""
    columns = {field.name: [r[field.name] for r in rows] for field in SPAN_ARROW_SCHEMA}
    table = pa.table(columns, schema=SPAN_ARROW_SCHEMA)
    pq.write_table(
        table,
        path,
        compression="zstd",
        compression_level=3,
        row_group_size=max(512, min(4096, len(rows))),
    )
    return path.stat().st_size


def generate_dataset(
    output_dir: Path,
    *,
    preset: str = "dev",
    target_spans: int | None = None,
    seed: int = 20261202,
    batch_size: int | None = None,
) -> DatasetManifest:
    """Generate a deterministic agent trace dataset streamed as arrival-ordered Parquet files.

    Spans are buffered into time-windowed chunks and sorted by arrival_time_ms before writing,
    so late-arriving spans (4-8 simulated hours later) land in later Parquet files/row groups
    than their root spans, matching real production object-storage ingestion.
    """
    t0 = time.perf_counter()
    cfg = PRESETS.get(preset, PRESETS["dev"])
    goal_spans = target_spans if target_spans is not None else cfg["target_spans"]
    flush_rows = batch_size if batch_size is not None else cfg["batch_size"]

    output_dir.mkdir(parents=True, exist_ok=True)
    parts_dir = output_dir / "ingest_parquet"
    parts_dir.mkdir(parents=True, exist_ok=True)
    # Clean any stale part files from earlier runs in this exact directory
    for old in parts_dir.glob("part-*.parquet"):
        old.unlink()

    rng = random.Random(seed)
    corpus = _PayloadCorpus(seed)

    # Simulate a 72-hour window of agent traffic
    sim_window_ms = 72 * HOUR_MS

    # Estimate traces needed (~14 spans per trace on average)
    est_traces = max(10, goal_spans // 12)
    # Group traces into multi-turn threads (3 to 8 turns per thread)
    thread_schedule: list[tuple[int, str, int, str, int]] = []
    trace_idx = 0
    thread_idx = 0
    sample_thread_ids: list[str] = []

    while trace_idx < est_traces * 2:
        thread_id = f"thread-{thread_idx:06d}"
        n_turns = rng.randint(3, 8)
        agent = AGENTS[thread_idx % len(AGENTS)]
        thread_start = BASE_EPOCH_MS + rng.randint(0, sim_window_ms - 10 * HOUR_MS)
        if len(sample_thread_ids) < 10 and n_turns >= 5:
            sample_thread_ids.append(thread_id)
        for turn in range(n_turns):
            turn_start = thread_start + turn * rng.randint(45_000, 900_000)
            thread_schedule.append((turn_start, thread_id, turn, agent, trace_idx))
            trace_idx += 1
        thread_idx += 1

    # Process traces in start_time order, while buffering late-arriving spans so they flush
    # in genuinely later Parquet files (4-8 simulated hours later!).
    thread_schedule.sort(key=lambda item: item[0])

    # Pending buffer sorted by arrival_time_ms; keep a sliding horizon so 4h+ late spans
    # naturally land in later Parquet parts rather than the same file as their root span.
    pending: list[dict[str, Any]] = []
    parquet_files: list[str] = []
    parquet_bytes = 0
    total_spans = 0
    total_traces = 0
    late_traces = 0
    raw_payload_bytes = 0
    min_start = 10**18
    max_start = 0
    min_arrival = 10**18
    max_arrival = 0
    sample_trace_ids: list[str] = []
    late_trace_ids: list[str] = []
    seen_threads: set[str] = set()
    part_idx = 0

    def flush_ready(horizon_ms: int | None) -> None:
        nonlocal pending, parquet_bytes, part_idx
        if not pending:
            return
        pending.sort(key=lambda r: (r["arrival_time_ms"], r["span_id"]))
        if horizon_ms is None:
            ready = pending
            pending = []
        else:
            cutoff = 0
            while cutoff < len(pending) and pending[cutoff]["arrival_time_ms"] <= horizon_ms:
                cutoff += 1
            if cutoff < flush_rows:
                return
            ready = pending[:cutoff]
            pending = pending[cutoff:]

        # Write in chunks of flush_rows
        for offset in range(0, len(ready), flush_rows):
            chunk = ready[offset : offset + flush_rows]
            part_name = f"part-{part_idx:05d}.parquet"
            part_path = parts_dir / part_name
            parquet_bytes += _write_rows_parquet(chunk, part_path)
            parquet_files.append(str(part_path.relative_to(output_dir)))
            part_idx += 1

    for turn_start, thread_id, turn, agent, t_idx in thread_schedule:
        if total_spans >= goal_spans:
            break
        has_late = rng.random() < 0.22
        trace_spans, trace_raw = _generate_trace_spans(
            rng,
            corpus,
            seed=seed,
            trace_idx=t_idx,
            thread_id=thread_id,
            turn_index=turn,
            agent=agent,
            trace_start_ms=turn_start,
            has_late_arrival=has_late,
        )
        total_traces += 1
        seen_threads.add(thread_id)
        if has_late:
            late_traces += 1
            if len(late_trace_ids) < 5:
                late_trace_ids.append(trace_spans[0]["trace_id"])
        elif len(sample_trace_ids) < 5:
            sample_trace_ids.append(trace_spans[0]["trace_id"])

        for s in trace_spans:
            min_start = min(min_start, s["start_time_ms"])
            max_start = max(max_start, s["start_time_ms"])
            min_arrival = min(min_arrival, s["arrival_time_ms"])
            max_arrival = max(max_arrival, s["arrival_time_ms"])

        total_spans += len(trace_spans)
        raw_payload_bytes += trace_raw
        pending.extend(trace_spans)

        # Flush any spans whose arrival_time_ms is <= current simulation clock (turn_start)
        if len(pending) >= flush_rows * 2:
            flush_ready(horizon_ms=turn_start)

    # Flush all remaining spans (including late arrivals at the tail)
    flush_ready(horizon_ms=None)

    # Combine 5 normal + 5 late-arriving sample trace IDs for Query (a)
    combined_sample_traces = sample_trace_ids + late_trace_ids

    # Deterministic filter window: last 24h of the simulated start_time window
    filter_end = max_start
    filter_start = max(min_start, max_start - 24 * HOUR_MS)
    # Keep only sample_thread_ids that were actually emitted
    emitted_threads = [tid for tid in sample_thread_ids if tid in seen_threads]

    manifest = DatasetManifest(
        seed=seed,
        preset=preset,
        total_spans=total_spans,
        total_traces=total_traces,
        total_threads=len(seen_threads),
        late_arriving_traces=late_traces,
        raw_payload_bytes=raw_payload_bytes,
        parquet_bytes=parquet_bytes,
        min_start_time_ms=min_start,
        max_start_time_ms=max_start,
        min_arrival_time_ms=min_arrival,
        max_arrival_time_ms=max_arrival,
        parquet_files=parquet_files,
        sample_trace_ids=combined_sample_traces,
        late_trace_ids=late_trace_ids,
        sample_thread_ids=emitted_threads,
        filter_spec={
            "agent": "code-reviewer",
            "status": "error",
            "window_start_ms": filter_start,
            "window_end_ms": filter_end,
            "top_k": 50,
        },
        fts_keywords=dict(FTS_KEYWORDS),
        generation_seconds=round(time.perf_counter() - t0, 3),
    )
    (output_dir / "manifest.json").write_text(
        json.dumps(asdict(manifest), indent=2), encoding="utf-8"
    )
    return manifest


def generate_stress_200mb_trace(
    output_dir: Path,
    *,
    target_bytes: int = 200 * 1024 * 1024,
    seed: int = 20261299,
) -> dict[str, Any]:
    """Generate a single giant trace (~200 MB raw payloads) for memory ceiling tests (Query f).

    Uses ~200 spans with payloads ranging from 250 KB to 4 MB across a deep nested tree.
    """
    t0 = time.perf_counter()
    output_dir.mkdir(parents=True, exist_ok=True)
    out_path = output_dir / "stress_200mb.parquet"

    rng = random.Random(seed)
    corpus = _PayloadCorpus(seed)
    trace_id = _det_ulid(seed, "stress:trace:0", BASE_EPOCH_MS + 10 * HOUR_MS)
    thread_id = "thread-stress-200mb"
    agent = "code-reviewer"

    spans: list[dict[str, Any]] = []
    root_id = _det_ulid(seed, "stress:span:0", BASE_EPOCH_MS + 10 * HOUR_MS)
    t_cursor = BASE_EPOCH_MS + 10 * HOUR_MS
    total_raw = 0
    span_idx = 1

    # Root span added at end once end_time_ms is known
    span_ids_by_idx: dict[int, str] = {0: root_id}
    while total_raw < target_bytes:
        sid = _det_ulid(seed, f"stress:span:{span_idx}", t_cursor)
        span_ids_by_idx[span_idx] = sid
        parent = root_id if span_idx == 1 else span_ids_by_idx[
            max(0, span_idx - rng.randint(1, min(4, span_idx)))
        ]
        is_llm = (span_idx % 2) == 1
        chunk_bytes = min(
            target_bytes - total_raw,
            rng.randint(512 * 1024, 3 * 1024 * 1024),
        )
        chunk_bytes = max(chunk_bytes, 64 * 1024)
        model, provider = rng.choice(MODELS) if is_llm else (None, None)
        tool_name = None if is_llm else rng.choice(TOOLS)
        text = corpus.build_text(
            rng,
            target_bytes=chunk_bytes,
            prefix=f"stress_span={span_idx} trace={trace_id}\n",
        )
        attrs = _messy_attributes(
            rng,
            agent=agent,
            thread_id=thread_id,
            turn_index=0,
            status="ok",
            span_type="llm" if is_llm else "tool",
            model=model,
            tool_name=tool_name,
            trace_idx=0,
            span_idx=span_idx,
        )
        dur = rng.randint(50, 900)
        spans.append(
            {
                "trace_id": trace_id,
                "span_id": sid,
                "parent_span_id": parent,
                "thread_id": thread_id,
                "turn_index": 0,
                "agent": agent,
                "name": "llm.chat" if is_llm else f"tool.{tool_name}",
                "span_type": "llm" if is_llm else "tool",
                "status": "ok",
                "model": model,
                "provider": provider,
                "tool_name": tool_name,
                "start_time_ms": t_cursor,
                "end_time_ms": t_cursor + dur,
                "arrival_time_ms": t_cursor + dur + 50,
                "input_tokens": len(text) // 4 if is_llm else 0,
                "output_tokens": 256 if is_llm else 0,
                "cost_usd": 0.05 if is_llm else 0.0,
                "prompt": text if is_llm else None,
                "completion": "ok" if is_llm else None,
                "tool_io_text": None if is_llm else text,
                "attributes_json": attrs,
            }
        )
        total_raw += len(text) + len(attrs)
        t_cursor += dur + 10
        span_idx += 1

    root_attrs = _messy_attributes(
        rng,
        agent=agent,
        thread_id=thread_id,
        turn_index=0,
        status="ok",
        span_type="agent",
        model=None,
        tool_name=None,
        trace_idx=0,
        span_idx=0,
    )
    spans.insert(
        0,
        {
            "trace_id": trace_id,
            "span_id": root_id,
            "parent_span_id": None,
            "thread_id": thread_id,
            "turn_index": 0,
            "agent": agent,
            "name": "agent.run",
            "span_type": "agent",
            "status": "ok",
            "model": None,
            "provider": None,
            "tool_name": None,
            "start_time_ms": BASE_EPOCH_MS + 10 * HOUR_MS,
            "end_time_ms": t_cursor + 50,
            "arrival_time_ms": t_cursor + 100,
            "input_tokens": 0,
            "output_tokens": 0,
            "cost_usd": 0.0,
            "prompt": None,
            "completion": None,
            "tool_io_text": None,
            "attributes_json": root_attrs,
        },
    )

    pq_bytes = _write_rows_parquet(spans, out_path)
    meta = {
        "trace_id": trace_id,
        "thread_id": thread_id,
        "span_count": len(spans),
        "raw_payload_bytes": total_raw,
        "parquet_bytes": pq_bytes,
        "parquet_path": str(out_path),
        "generation_seconds": round(time.perf_counter() - t0, 3),
    }
    (output_dir / "stress_manifest.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    return meta
