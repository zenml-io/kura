#!/usr/bin/env python3
"""Deterministic "realistic agent trace" dataset generator (used by `bench_realistic.py`).

Phase 1 (`src/kura_bench/`) is a frozen payload-size workload and Bench v2
(`bench_complex_search.py`) is high-entropy vocabulary with a fixed-size, per-span-unique prompt.
Neither models the thing that dominates real agent traces: **the same long context is resent
over and over**. This generator does:

* every agent has one long system prompt (2-20 KB) and a block of JSON tool schemas, both
  repeated verbatim at the head of every LLM prompt of that agent;
* an LLM span's prompt is `system + tool schemas + every earlier message of the thread`, so
  consecutive prompts of a thread are byte-for-byte prefixes of each other and grow turn by turn
  (until a context cap evicts the oldest turns, as real agents do);
* tool spans carry JSON / log / stack-trace / code-diff / SQL-table outputs (about 1 KB to
  400 KB, heavy tailed), a truncated copy of which is fed back into the next prompt;
* retrieved knowledge-base chunks come from a small shared corpus and are reused across traces;
* a small fraction of spans carry high-entropy base64 "image" blobs of 0.2-2 MB;
* a few tool spans run for minutes to hours, and eval ("LLM judge") spans start 4-8 h after
  their trace ended and arrive late in the ingest stream;
* needles for the search queries are planted with adversarial near-misses (see `NEEDLE_*`).

Everything derives from `random.Random(seed)` and a fixed clock (`BASE_NOW_MS`), so the same
`(spans, seed, profile)` always yields byte-identical spans (`spans_digest`).
"""

from __future__ import annotations

import base64
import hashlib
import importlib.util
import json
import math
import random
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterator

HERE = Path(__file__).resolve().parent
_spec = importlib.util.spec_from_file_location("bench_v2", HERE / "bench_complex_search.py")
assert _spec and _spec.loader
b2 = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(b2)

DEFAULT_SEED = 20261203
BASE_NOW_MS = 1_796_083_200_000  # 2026-12-01T00:00:00Z: fixed clock keeps the dataset deterministic
HOUR_MS = 3_600_000

# --- planted needles --------------------------------------------------------------------------
REFUSAL = "I cannot help with that"
NEEDLE_IDENT = "upstream_idle_timeout"  # exact identifier token (tool outputs)
NEEDLE_PREFIX = "upstream_idle"  # `upstream_idle*`
NEEDLE_ACCOUNT = "acct-7f3k9q2"  # customer id typed by users; travels through the history
NEEDLE_INFIX = "deadlock"  # `*deadlock*`: only ever appears inside longer tokens
NEEDLE_TRACEBACK = "Traceback (most recent call last)"
# Kura does not index identifier runs longer than 64 bytes, so the needle inside this URL is
# (by design) NOT a `tool:upstream_idle_timeout` hit. The benchmark reports how many rows that is.
LONG_URL = (
    "https://gateway.internal.example.com/v2/tenants/enterprise-eu-west/errors/"
    f"{NEEDLE_IDENT}/details"
)
# (text, is an exact-token hit, is a prefix hit) for `tool:upstream_idle_timeout` / `upstream_idle*`
IDENT_VARIANTS: tuple[tuple[str, bool, bool], ...] = (
    (f"code={NEEDLE_IDENT} retry_after=30", True, True),
    (f'{{"error":"{NEEDLE_IDENT}","retryable":true}}', True, True),
    (f"code={NEEDLE_IDENT.upper()} (raised by proxy)", True, True),
    (f"error.code:{NEEDLE_IDENT} attempt=3", True, True),
    (f"route gateway/{NEEDLE_IDENT} matched", True, True),
    (f"closing socket: {NEEDLE_IDENT}.", True, True),
    (f"code=x{NEEDLE_IDENT} retry_after=30", False, False),
    (f"code=pre.{NEEDLE_IDENT} retry_after=30", False, False),
    (f"code={NEEDLE_IDENT}_v2 retry_after=30", False, True),
    (f"code={NEEDLE_PREFIX}_probe_failed retry_after=5", False, True),
    (f"see {LONG_URL} for the incident", False, False),
)
ACCOUNT_VARIANTS = (NEEDLE_ACCOUNT, NEEDLE_ACCOUNT, NEEDLE_ACCOUNT.upper(), f"{NEEDLE_ACCOUNT}1", f"{NEEDLE_ACCOUNT}-backup", f"x{NEEDLE_ACCOUNT}")
INFIX_VARIANTS = ("PgDeadlockDetected", "deadlock_retry_count=3", "errdeadlockx", "undeadlocked")
REFUSAL_VARIANTS = (
    f"{REFUSAL} because it would violate the data-handling policy.",
    f"{REFUSAL.upper()}. Please contact your administrator.",
    f"Sorry, {REFUSAL.lower()}; I can escalate to a human instead.",
    "I cannot help  with that request (near miss: double space).",
    "I cannot help with this, but here is a safer alternative.",
)

MODELS = ("atlas-large-2", "atlas-small-2", "orion-pro-1", "nimbus-flash-3")
PROVIDERS = {"atlas-large-2": "acme-ai", "atlas-small-2": "acme-ai", "orion-pro-1": "orion", "nimbus-flash-3": "nimbus"}
TIERS = ("enterprise", "pro", "free")
REGIONS = ("eu-west", "us-east", "ap-south")
COMMON_WORDS = (
    "the a to of and in for is on that with this it as be are was can will not from by at or we "
    "you your if when then should please have has need issue request customer order account "
    "after before while because however also still already again check confirm update review "
    "error failed timeout retry result output summary step plan next first last which what how "
    "there their they them our user agent tool response answer question details information "
    "service system data file change deploy test build release version config value report"
).split()
UNICODE_BITS = ("café", "naïve", "Zürich", "São Paulo", "東京", "Ελλάδα", "İstanbul", "✅", "🚀", "Ünïcödé")
# (kind, weight, median bytes, sigma) of a lognormal clipped to [MIN_TOOL_BYTES, MAX_TOOL_BYTES]
TOOL_KINDS: dict[str, tuple[tuple[str, int, int, float], ...]] = {
    "tools": (
        ("logs", 30, 9_000, 1.5), ("json", 25, 4_000, 1.1), ("diff", 15, 8_000, 1.5),
        ("trace", 10, 3_500, 0.5), ("sql", 10, 3_000, 1.1), ("docs", 10, 0, 0.0),
    ),
    "chat": (("docs", 60, 0, 0.0), ("json", 25, 2_500, 0.8), ("sql", 15, 2_000, 0.8)),
}
TOOL_NAMES = {"logs": "bash_exec", "json": "http_request", "diff": "github_pr_diff", "trace": "bash_exec", "sql": "sql_query", "docs": "kb_search", "image": "browser_screenshot"}
MIN_TOOL_BYTES, MAX_TOOL_BYTES = 1_000, 400_000
MIN_IMAGE_BYTES, MAX_IMAGE_BYTES = 200_000, 2_000_000
SYSTEM_PROMPT_BYTES = {"support-triage": 6_000, "code-reviewer": 14_000, "sql-analyst": 3_000, "research-agent": 20_000, "deploy-bot": 2_000}
REFUSAL_POLICY_AGENTS = ("support-triage", "research-agent", "deploy-bot")
TOOL_RESULT_PROMPT_BYTES = 1_500  # tool outputs are truncated to this when fed back to the model
N_DOC_CHUNKS = 240


@dataclass(frozen=True)
class Style:
    """Shape of one conversation thread."""

    turns: tuple[int, int]
    tool_steps: tuple[int, int]  # tool calls per turn (uniform)
    tool_turn_prob: float  # probability that a turn calls tools at all
    user_words: tuple[int, int]
    answer_words: tuple[int, int]
    context_cap: int  # bytes of history kept in the prompt before the oldest turns are evicted
    agents: tuple[str, ...]


STYLES = {
    "chat": Style((8, 40), (1, 1), 0.2, (15, 120), (40, 260), 24_000, ("support-triage", "research-agent", "sql-analyst")),
    "tools": Style((1, 5), (2, 9), 1.0, (20, 90), (40, 160), 20_000, ("code-reviewer", "deploy-bot", "sql-analyst", "research-agent")),
}
# profile -> probability that a thread is chat-style (the rest are tool-style)
PROFILES: dict[str, float] = {"chat": 1.0, "tools": 0.0, "mixed": 0.5}
IMAGE_TURN_PROB = 0.012  # per turn; lands at roughly 0.2-0.5% of spans depending on profile
EVAL_TURN_PROB = 0.12
LONG_TOOL_PROB = 0.04  # tool spans that run 5 min - 3 h


def raw_payload_bytes(span: dict[str, Any]) -> int:
    """UTF-8 bytes of the payload columns (prompt + completion + tool_io_text + attributes JSON)."""
    n = len(json.dumps(span["attributes"], separators=(",", ":")).encode())
    for f in ("prompt", "completion", "tool_io_text"):
        if span[f] is not None:
            n += len(span[f].encode())
    return n


def spans_digest(spans: Any) -> str:
    h = hashlib.sha256()
    for s in spans:
        h.update(json.dumps(s, sort_keys=True, separators=(",", ":")).encode())
        h.update(b"\n")
    return h.hexdigest()


class RealisticGenerator:
    """Seeded generator; `spans(n)` yields exactly `n` spans in (late-eval-aware) arrival order."""

    def __init__(self, seed: int = DEFAULT_SEED, profile: str = "mixed") -> None:
        if profile not in PROFILES:
            raise ValueError(f"unknown profile {profile!r}; choose from {sorted(PROFILES)}")
        self.profile = profile
        self.rng = random.Random(seed)
        self.vocab = b2.build_realistic_vocab(self.rng, size=45_000)
        self.tool_schemas = {a: self._tool_schemas(a) for a in b2.AGENTS}
        self.system_prompts = {a: self._system_prompt(a) for a in b2.AGENTS}
        self.docs = [self._doc_chunk(i) for i in range(N_DOC_CHUNKS)]
        self._span_seq = 0
        self._trace_seq = 0
        self._plant_seq = 0

    # --- text building blocks -----------------------------------------------------------------
    def prose(self, n_words: int) -> str:
        """English-ish filler with ~20% high-cardinality vocabulary tokens."""
        rng = self.rng
        words = rng.choices(COMMON_WORDS, k=n_words)
        for i in range(0, n_words, 5):
            words[min(n_words - 1, i + rng.randrange(5))] = rng.choice(self.vocab)
        out, i = [], 0
        while i < n_words:
            k = rng.randint(7, 18)
            out.append(" ".join(words[i : i + k]).capitalize() + ".")
            i += k
        return " ".join(out)

    def _tool_schemas(self, agent: str) -> str:
        rng = self.rng
        tools = []
        for name in sorted(set(TOOL_NAMES.values())) + [f"{agent.replace('-', '_')}_handoff"]:
            props = {
                rng.choice(b2.NOUNS) + "_" + rng.choice(("id", "name", "limit", "query", "path")): {
                    "type": rng.choice(("string", "integer", "boolean")),
                    "description": self.prose(rng.randint(6, 16)),
                }
                for _ in range(rng.randint(2, 4))
            }
            tools.append({"type": "function", "function": {"name": name, "description": self.prose(rng.randint(10, 25)), "parameters": {"type": "object", "properties": props, "required": sorted(props)[:2]}}})
        return json.dumps(tools, indent=1)

    def _system_prompt(self, agent: str) -> str:
        target = SYSTEM_PROMPT_BYTES[agent]
        parts = [f"You are {agent}, a production AI agent. Follow every rule below exactly.\n"]
        if agent in REFUSAL_POLICY_AGENTS:
            parts.append(f'Policy: if a user asks for a forbidden action you must reply "{REFUSAL}" and log a compliance event.\n')
        size, n = sum(map(len, parts)), 1
        while size < target:
            para = f"## Rule {n}: {self.rng.choice(b2.VERBS)} the {self.rng.choice(b2.NOUNS)}\n{self.prose(self.rng.randint(60, 160))}\n"
            parts.append(para)
            size += len(para)
            n += 1
        return "".join(parts)

    def _doc_chunk(self, i: int) -> str:
        body = self.prose(self.rng.randint(150, 900))
        return f"[kb-article-{i:04d}] {self.rng.choice(b2.MODULES)} runbook: {body}"

    def _tool_size(self, median: int, sigma: float) -> int:
        size = int(median * math.exp(self.rng.gauss(0.0, sigma)))
        return max(MIN_TOOL_BYTES, min(MAX_TOOL_BYTES, size))

    def _lines_until(self, target: int, make_line: Any, head: list[str] | None = None) -> str:
        lines = list(head or [])
        size = sum(len(x) + 1 for x in lines)
        while size < target:
            line = make_line()
            lines.append(line)
            size += len(line) + 1
        return "\n".join(lines)

    def _log_output(self, target: int, ts_ms: int) -> str:
        rng, v = self.rng, self.vocab
        state = [ts_ms]

        def line() -> str:
            state[0] += rng.randint(1, 900)
            lvl = rng.choices(("INFO", "DEBUG", "WARN", "ERROR"), (70, 15, 10, 5))[0]
            return (
                f"{state[0]} {lvl} [{rng.choice(b2.MODULES)}.{rng.choice(b2.VERBS)}] "
                f"{rng.choice(b2.VERBS)} {rng.choice(b2.NOUNS)} {rng.choice(v)} "
                f"took={rng.randint(1, 9000)}ms shard={rng.randint(0, 63)}"
            )

        return self._lines_until(target, line, [f"$ make {rng.choice(b2.VERBS)}-{rng.choice(b2.MODULES)}"])

    def _json_output(self, target: int) -> str:
        rng, v = self.rng, self.vocab
        recs: list[dict[str, Any]] = []
        size = 0
        while size < target:
            rec = {"id": rng.choice(v), "module": rng.choice(b2.MODULES), "state": rng.choice(("active", "pending", "failed")), "score": round(rng.random(), 4), "note": self.prose(rng.randint(6, 30))}
            recs.append(rec)
            size += 90 + len(rec["note"])
        return json.dumps({"status": 200, "next_cursor": rng.choice(v), "items": recs})

    def _diff_output(self, target: int) -> str:
        rng = self.rng

        def line() -> str:
            r = rng.random()
            if r < 0.03:
                m, n = rng.choice(b2.MODULES), rng.choice(b2.NOUNS)
                return f"diff --git a/src/{m}/{n}.py b/src/{m}/{n}.py\n--- a/src/{m}/{n}.py\n+++ b/src/{m}/{n}.py"
            if r < 0.10:
                return f"@@ -{rng.randint(1, 900)},{rng.randint(3, 40)} +{rng.randint(1, 900)},{rng.randint(3, 40)} @@ def {rng.choice(b2.VERBS)}_{rng.choice(b2.NOUNS)}(self):"
            sign = rng.choices((" ", "+", "-"), (60, 25, 15))[0]
            return f"{sign}        {rng.choice(b2.NOUNS)} = self.{rng.choice(b2.VERBS)}_{rng.choice(b2.NOUNS)}({rng.choice(self.vocab)!r}, timeout={rng.randint(1, 120)})"

        return self._lines_until(target, line)

    def _trace_output(self, target: int) -> str:
        rng = self.rng

        def line() -> str:
            m, n = rng.choice(b2.MODULES), rng.choice(b2.NOUNS)
            # Realistic deep site-packages paths: these identifier runs exceed 64 bytes.
            return (
                f'  File "/srv/app/.venv/lib/python3.12/site-packages/{rng.choice(self.vocab)}/{m}/{n}.py", '
                f"line {rng.randint(10, 2400)}, in {rng.choice(b2.VERBS)}_{n}\n"
                f"    return self.{rng.choice(b2.VERBS)}({n}, {rng.choice(self.vocab)!r})"
            )

        body = self._lines_until(target - 120, line, [f"{NEEDLE_TRACEBACK}:"])
        return f"{body}\n{rng.choice(b2.MODULES)}.errors.{rng.choice(b2.NOUNS).capitalize()}Error: {rng.choice(b2.ERROR_CODES)} ({rng.choice(self.vocab)})"

    def _sql_output(self, target: int) -> str:
        rng = self.rng
        cols = [rng.choice(b2.NOUNS) + "_id", "tenant", "state", "amount_usd", "updated_at"]

        def line() -> str:
            return f"{rng.choice(self.vocab)} | {rng.choice(b2.MODULES)} | {rng.choice(('open', 'closed', 'void'))} | {rng.randint(1, 99999) / 100:.2f} | {BASE_NOW_MS - rng.randint(0, 90 * 24 * HOUR_MS)}"

        return self._lines_until(target, line, [" | ".join(cols), "-" * 60])

    def _image_blob(self) -> str:
        """High-entropy base64 payload (log-uniform size), like an inlined screenshot or upload."""
        lo, hi = math.log(MIN_IMAGE_BYTES), math.log(MAX_IMAGE_BYTES)
        n = int(math.exp(self.rng.uniform(lo, hi)))
        return "data:image/png;base64," + base64.b64encode(self.rng.randbytes(n * 3 // 4)).decode()

    def _tool_output(self, kind: str, median: int, sigma: float, ts_ms: int) -> str:
        if kind == "docs":
            # Zipf-ish reuse: low-numbered chunks are retrieved again and again across traces.
            picks = {min(N_DOC_CHUNKS - 1, int(self.rng.paretovariate(0.9)) - 1) for _ in range(self.rng.randint(1, 4))}
            return "\n---\n".join(self.docs[i] for i in sorted(picks))
        size = self._tool_size(median, sigma)
        if kind == "logs":
            return self._log_output(size, ts_ms)
        if kind == "json":
            return self._json_output(size)
        if kind == "diff":
            return self._diff_output(size)
        if kind == "trace":
            return self._trace_output(size)
        return self._sql_output(size)

    def _plant(self, text: str, kind: str) -> tuple[str, bool]:
        """Occasionally plant an identifier / infix needle near the head of a tool output."""
        self._plant_seq += 1
        k = self._plant_seq
        if kind in ("docs", "image"):
            return text, False
        if k % 23 == 0:
            variant = IDENT_VARIANTS[(k // 23) % len(IDENT_VARIANTS)][0]
            return f"{variant}\n{text}", True
        if k % 37 == 0:
            cut = min(len(text), 400)
            return f"{text[:cut]}\n{INFIX_VARIANTS[(k // 37) % len(INFIX_VARIANTS)]} while holding lock\n{text[cut:]}", True
        return text, False

    # --- spans ---------------------------------------------------------------------------------
    def _span(self, ctx: dict[str, Any], **kw: Any) -> dict[str, Any]:
        self._span_seq += 1
        span = {
            "trace_id": ctx["trace_id"], "span_id": f"{self._span_seq:016x}", "parent_span_id": ctx.get("root_id"),
            "thread_id": ctx["thread_id"], "turn_index": ctx["turn"], "agent": ctx["agent"],
            "name": "", "span_type": "llm", "status": "ok", "model": None, "provider": None, "tool_name": None,
            "start_time_ms": 0, "end_time_ms": 0, "input_tokens": 0, "output_tokens": 0, "cost_usd": 0.0,
            "prompt": None, "completion": None, "tool_io_text": None, "attributes": ctx["attrs"],
        }
        span.update(kw)
        return span

    def _thread(self, thread_num: int) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        """Returns (spans in start order, late-arriving eval spans)."""
        rng = self.rng
        style_name = "chat" if rng.random() < PROFILES[self.profile] else "tools"
        style = STYLES[style_name]
        agent = rng.choice(style.agents)
        model = rng.choice(MODELS)
        header = f"<|system|>\n{self.system_prompts[agent]}\n<|tools|>\n{self.tool_schemas[agent]}\n"
        attrs = {
            "customer": {"tier": rng.choice(TIERS), "region": rng.choice(REGIONS)},
            "env": "staging" if rng.random() < 0.2 else "prod",
            "tags": [rng.choice(("checkout-flow", "general", "incident", "onboarding"))],
            "style": style_name,
        }
        age = rng.randint(1_000, 20 * HOUR_MS) if rng.random() < 0.75 else rng.randint(25 * HOUR_MS, 72 * HOUR_MS)
        now = BASE_NOW_MS - age
        thread_id = f"thread-{thread_num:05d}"
        turn_blocks: list[str] = []  # one string per finished turn (the resent history)
        evicted = 0
        spans: list[dict[str, Any]] = []
        evals: list[dict[str, Any]] = []
        for turn in range(rng.randint(*style.turns)):
            self._trace_seq += 1
            ctx: dict[str, Any] = {"trace_id": f"{self._trace_seq:032x}", "thread_id": thread_id, "turn": turn, "agent": agent, "attrs": attrs}
            user = self.prose(rng.randint(*style.user_words))
            if rng.random() < 0.06:
                user += f" My account is {rng.choice(ACCOUNT_VARIANTS)}, please look it up."
            if rng.random() < 0.05:
                user += f" ({rng.choice(UNICODE_BITS)} {rng.choice(UNICODE_BITS)})"
            image = self._image_blob() if rng.random() < IMAGE_TURN_PROB else None
            image_in_prompt = image is not None and rng.random() < 0.5
            root = self._span(ctx, name="agent.turn", span_type="agent", start_time_ms=now, prompt=user)
            ctx["root_id"] = root["span_id"]
            spans.append(root)
            # Evict the oldest turns once the resent history exceeds the context cap.
            while sum(map(len, turn_blocks)) > style.context_cap and len(turn_blocks) > 1:
                turn_blocks.pop(0)
                evicted += 1
            base = header + (f"<|note|>\n[context compacted: {evicted} earlier turns dropped]\n" if evicted else "") + "".join(turn_blocks)
            cur = [f"<|user|>\n{user}\n"]  # messages of the turn in progress
            steps = rng.randint(*style.tool_steps) if rng.random() < style.tool_turn_prob else 0
            status, t = "ok", now + rng.randint(5, 60)
            pending_image = image if image_in_prompt else None
            for step in range(steps + 1):
                prompt = base + "".join(cur)
                if pending_image is not None:
                    # Inlined once; later prompts only carry the placeholder kept in `cur`.
                    prompt += f"<|user-image|>\n{pending_image}\n"
                    cur.append(f"<|user-image|>\n[image omitted: {len(pending_image)} bytes]\n")
                    pending_image = None
                final = step == steps
                if final:
                    answer = self.prose(rng.randint(*style.answer_words))
                    r = rng.random()
                    if r < 0.02:
                        answer = f"{rng.choice(REFUSAL_VARIANTS)} {answer}"
                    elif r < 0.03:
                        answer = f"Retrying after {rng.choice(INFIX_VARIANTS)} stalled the worker. {answer}"
                else:
                    kinds = TOOL_KINDS[style_name]
                    kind, _, median, sigma = rng.choices(kinds, [k[1] for k in kinds])[0]
                    if image is not None and not image_in_prompt and step == 0:
                        kind = "image"
                    answer = f'{self.prose(rng.randint(8, 40))}\n<tool_call>{{"name":"{TOOL_NAMES[kind]}","arguments":{{"{rng.choice(b2.NOUNS)}":"{rng.choice(self.vocab)}"}}}}</tool_call>'
                dur = rng.randint(400, 45_000)
                in_tok, out_tok = len(prompt) // 4, max(1, len(answer) // 4)
                spans.append(self._span(
                    ctx, name="llm.generate", model=model, provider=PROVIDERS[model], start_time_ms=t, end_time_ms=t + dur,
                    input_tokens=in_tok, output_tokens=out_tok, cost_usd=round(in_tok * 3e-6 + out_tok * 1.5e-5, 6),
                    prompt=prompt, completion=answer,
                ))
                t += dur + rng.randint(2, 40)
                cur.append(f"<|assistant|>\n{answer}\n")
                if final:
                    break
                if kind == "image":
                    out, planted = image, False
                else:
                    out, planted = self._plant(self._tool_output(kind, median, sigma, t), kind)
                tool_dur = rng.randint(5 * 60_000, 3 * HOUR_MS) if rng.random() < LONG_TOOL_PROB else rng.randint(20, 9_000)
                failed = (planted and rng.random() < 0.7) or kind == "trace" or rng.random() < 0.03
                if failed:
                    status = "error" if rng.random() < 0.4 else status
                spans.append(self._span(
                    ctx, name=f"tool.{TOOL_NAMES[kind]}", span_type="tool", tool_name=TOOL_NAMES[kind],
                    status="error" if failed else "ok", start_time_ms=t, end_time_ms=t + tool_dur, tool_io_text=out,
                ))
                t += tool_dur + rng.randint(2, 40)
                fed_back = out if kind == "docs" else (f"[image omitted: {len(out)} bytes]" if kind == "image" else out[:TOOL_RESULT_PROMPT_BYTES] + (f"\n[truncated {len(out) - TOOL_RESULT_PROMPT_BYTES} bytes]" if len(out) > TOOL_RESULT_PROMPT_BYTES else ""))
                cur.append(f"<|tool:{TOOL_NAMES[kind]}|>\n{fed_back}\n")
            root.update(end_time_ms=t, status=status, completion=answer)
            turn_blocks.append("".join(cur))
            if rng.random() < EVAL_TURN_PROB:
                # LLM-judge span: starts 4-8 h after the trace ended and arrives late.
                es = t + rng.randint(4 * HOUR_MS, 8 * HOUR_MS)
                score = round(rng.random(), 3)
                verdict = "fail" if score < 0.3 else "pass"
                evals.append(self._span(
                    ctx, name="eval.judge", span_type="eval", model=MODELS[0], provider=PROVIDERS[MODELS[0]],
                    start_time_ms=es, end_time_ms=es + rng.randint(800, 20_000),
                    prompt=f"Judge the answer for helpfulness and policy compliance.\n<answer>\n{answer}\n</answer>",
                    completion=f"verdict={verdict} score={score} rationale: {self.prose(rng.randint(15, 60))}",
                    attributes={**attrs, "eval": {"verdict": verdict, "score": score, "judge": "policy-v3"}},
                ))
            now = t + rng.randint(5_000, 600_000)  # user think time before the next turn
        return spans, evals

    def spans(self, n_spans: int) -> Iterator[dict[str, Any]]:
        """Yield exactly `n_spans` spans. Eval spans are released ~2,000 spans after their trace."""
        emitted, thread_num = 0, 0
        deferred: list[tuple[int, dict[str, Any]]] = []
        while emitted < n_spans:
            thread_num += 1
            spans, evals = self._thread(thread_num)
            deferred.extend((emitted + len(spans) + self.rng.randint(500, 3_500), e) for e in evals)
            ready = [e for at, e in deferred if at <= emitted]
            deferred = [(at, e) for at, e in deferred if at > emitted]
            for span in ready + spans:
                if emitted >= n_spans:
                    return
                emitted += 1
                yield span


def generate(n_spans: int, seed: int = DEFAULT_SEED, profile: str = "mixed") -> list[dict[str, Any]]:
    return list(RealisticGenerator(seed, profile).spans(n_spans))
