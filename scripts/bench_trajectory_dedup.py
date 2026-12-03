#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["duckdb>=1.4.0", "zstandard>=0.22"]
# ///
"""How much does resent chat history cost Kura, and would "store each message once" fix it?

Generates seeded coding-agent sessions as ITEMS (system prompt, user messages, assistant messages,
tool calls, tool results) where every LLM call is given an ordered list of items: the history so
far. Long sessions compact their history into a summary and occasionally edit an old tool result,
so "previous input + new messages" does not always equal the next input.

The same sessions are then loaded into three separate local `kura --data-dir` stores:

* ``full``  - what OTel GenAI instrumentation sends today: one span per LLM call whose `prompt`
              is the whole history as JSON, plus one span per tool call.
* ``full+split`` - exactly the same input as ``full``, sent to a Kura started with
              ``--split-items``: the server stores each message once per session and rebuilds
              prompts on read. This is the engine feature; the layouts below are client-side.
* ``delta`` - same spans, but each LLM span's `prompt` holds only the items that were not in the
              previous call's input (cannot represent compaction or edits exactly).
* ``items`` - each distinct item is one span, stored once per session; each LLM call is a small
              span whose attributes hold the ordered list of item hashes it was given.
              This uses the existing engine as-is: it is a client-side reshaping, not a new format.
* ``items-global`` - as ``items``, but an item is stored once across ALL sessions (a file read
              in 40 sessions is one span, filed under the session that saw it first).

For each store it reports bytes sent, stored bytes after compaction, and search behaviour on
needles whose true number of distinct items is known. Latencies are medians on the local machine
and only indicative. Stored bytes and counts are deterministic for a given seed and Kura build.

    uv run scripts/bench_trajectory_dedup.py --sessions 120 [--seed 7] [--bin .cache/.bin/kura]
        [--results out.json]
"""

from __future__ import annotations

import argparse
import hashlib
import json
import random
import statistics
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path
from typing import Any

import zstandard

sys.path.insert(0, str(Path(__file__).resolve().parent))
import bench_complex_search as b2  # noqa: E402
import bench_realistic as br  # noqa: E402

BASE_MS = 1_780_000_000_000
CONTEXT_CAP = 400_000  # bytes of history before the agent compacts it into a summary
NEEDLE_ERR = "provideroverloadederror"  # rare error string in some tool results
MAX_BATCH_BYTES = 24 * 1024 * 1024
LAYOUTS = ("full", "full+split", "delta", "items", "items-global")


def item_hash(item: dict[str, Any]) -> str:
    return hashlib.blake2b(json.dumps(item, sort_keys=True).encode(), digest_size=8).hexdigest()


def item_bytes(item: dict[str, Any]) -> int:
    return len(item["content"].encode())


class Sessions:
    """Seeded generator of agent sessions as ordered LLM calls over content-addressed items."""

    def __init__(self, seed: int) -> None:
        self.rng = random.Random(seed)
        self.vocab = b2.build_realistic_vocab(random.Random(seed + 1), 45_000)
        self.system = {a: self._text(900) for a in ("coder", "reviewer", "researcher")}
        self.files = [(f"src/{self._word()}/{self._word()}.py", self._code(self.rng.randint(15, 320))) for _ in range(400)]

    def _word(self) -> str:
        # Log-uniform rank: a Zipf-like word frequency, so text compresses and indexes roughly
        # like prose and code rather than like uniformly random tokens.
        return self.vocab[int(len(self.vocab) ** self.rng.random()) - 1]

    def _text(self, words: int) -> str:
        return " ".join(self._word() for _ in range(words))

    def _code(self, lines: int) -> str:
        return "\n".join(f"    {self._word()} = {self._word()}({self._word()}, {self._word()})  # {self._text(4)}" for _ in range(lines))

    def session(self, num: int) -> dict[str, Any]:
        rng = self.rng
        agent = rng.choice(list(self.system))
        n_calls = max(4, min(400, int(rng.lognormvariate(3.6, 0.8))))
        history: list[dict[str, Any]] = [
            {"role": "system", "kind": "message", "content": self.system[agent]},
            {"role": "user", "kind": "message", "content": f"task {num}: {self._text(40)}"},
        ]
        needle_user = f"needle-user-{num:05d}" if num % 3 == 0 else None
        calls: list[dict[str, Any]] = []
        for i in range(n_calls):
            if needle_user and i == 2:
                history.append({"role": "user", "kind": "message", "content": f"also remember ticket {needle_user} {self._text(25)}"})
            elif i and rng.random() < 0.12:
                history.append({"role": "user", "kind": "message", "content": self._text(rng.randint(8, 60))})
            if sum(map(item_bytes, history)) > CONTEXT_CAP:  # compaction: summary replaces the middle
                history = [history[0], {"role": "user", "kind": "message", "content": f"[summary of {len(history) - 7} earlier items] {self._text(350)}"}, *history[-6:]]
            elif i > 3 and rng.random() < 0.03:  # edit: an old tool result is truncated in place
                idx = [k for k, it in enumerate(history) if it["kind"] == "tool_result"]
                if idx:
                    k = rng.choice(idx)
                    history[k] = {**history[k], "content": history[k]["content"][:200] + "\n[truncated]"}
            given = list(history)
            reply = {"role": "assistant", "kind": "message", "content": self._text(rng.randint(40, 220))}
            produced = [reply]
            tools: list[tuple[dict[str, Any], dict[str, Any]]] = []
            for _ in range(rng.choice((0, 1, 1, 1, 2, 3)) if i < n_calls - 1 else 0):
                path, body = rng.choice(self.files)
                if rng.random() < 0.35:
                    name, args, out = "bash", f"pytest {path}", self._text(rng.randint(30, 500))
                    if rng.random() < 0.04:
                        out += f"\n{NEEDLE_ERR}: upstream returned 529"
                else:
                    name, args, out = "read_file", path, body
                call = {"role": "assistant", "kind": "tool_call", "tool": name, "content": json.dumps({"name": name, "arguments": args})}
                result = {"role": "tool", "kind": "tool_result", "tool": name, "content": out}
                tools.append((call, result))
                produced += [call, result]
            calls.append({"given": given, "reply": reply, "tools": tools})
            history = history + produced
        return {"thread_id": f"sess-{num:05d}", "agent": agent, "calls": calls, "needle_user": needle_user}


def span(thread: str, agent: str, trace: int, seq: int, turn: int, t_ms: int, **kw: Any) -> dict[str, Any]:
    s = {
        "trace_id": f"{trace:032x}", "span_id": f"{seq:016x}", "parent_span_id": None, "thread_id": thread,
        "turn_index": turn, "agent": agent, "name": "", "span_type": "llm", "status": "ok", "model": "model-x",
        "provider": "prov", "tool_name": None, "start_time_ms": t_ms, "end_time_ms": t_ms + 900, "input_tokens": 0,
        "output_tokens": 0, "cost_usd": 0.0, "prompt": None, "completion": None, "tool_io_text": None, "attributes": {},
    }
    s.update(kw)
    return s


def to_spans(layout: str, sess: dict[str, Any], num: int, seq0: int, global_seen: set[str]) -> list[dict[str, Any]]:
    thread, agent, out, seq = sess["thread_id"], sess["agent"], [], seq0
    t0 = BASE_MS + num * 60_000
    seen: set[str] = global_seen if layout == "items-global" else set()
    prev: list[str] = []
    for i, call in enumerate(sess["calls"]):
        t = t0 + i * 2_000
        hashes = [item_hash(it) for it in call["given"]]
        msgs = [{"role": it["role"], "content": it["content"]} for it in call["given"]]
        if layout == "full":
            prompt, attrs = json.dumps(msgs), {}
        elif layout == "delta":
            before = set(prev)
            prompt, attrs = json.dumps([m for m, h in zip(msgs, hashes) if h not in before]), {}
        else:
            prompt, attrs = None, {"input_items": hashes}
            for it, h in zip([*call["given"], call["reply"], *[x for pair in call["tools"] for x in pair]], [*hashes, *[None] * (1 + 2 * len(call["tools"]))]):
                h = h or item_hash(it)
                if h in seen:
                    continue
                seen.add(h)
                seq += 1
                field = {"tool_result": "tool_io_text", "tool_call": "tool_io_text"}.get(it["kind"], "completion" if it["role"] == "assistant" else "prompt")
                out.append(span(thread, agent, num + 1, seq, i, t, span_type="item", name=f"{it['role']}:{it['kind']}", tool_name=it.get("tool"), attributes={"item": h}, **{field: it["content"]}))
        prev = hashes
        seq += 1
        out.append(span(thread, agent, num + 1, seq, i, t + 1, name="chat", prompt=prompt, completion=None if layout.startswith("items") else call["reply"]["content"], attributes=attrs))
        if not layout.startswith("items"):
            for call_item, result in call["tools"]:
                seq += 1
                out.append(span(thread, agent, num + 1, seq, i, t + 2, span_type="tool", name=call_item["tool"], tool_name=call_item["tool"], tool_io_text=call_item["content"] + "\n" + result["content"]))
    return out


def payload_bytes(s: dict[str, Any]) -> int:
    return sum(len(s[f].encode()) for f in br.TEXT_COLS if s[f]) + len(json.dumps(s["attributes"]))


def med(fn: Any, n: int = 5) -> tuple[float, Any]:
    times, res = [], None
    for _ in range(n):
        t = time.perf_counter()
        res = fn()
        times.append((time.perf_counter() - t) * 1000)
    return statistics.median(times), res


def start_kura(bin_path: Path, data_dir: Path, port: int, log: Path, split: bool) -> subprocess.Popen[bytes]:
    args = [str(bin_path), "--data-dir", str(data_dir), "--listen", f"127.0.0.1:{port}", "--auto-compact-wal-runs", "0"]
    with log.open("ab") as log_file:
        proc = subprocess.Popen(args + (["--split-items"] if split else []), stdout=subprocess.DEVNULL, stderr=log_file)
    b2.wait_ready(port, proc, log)
    return proc


def run_layout(layout: str, sessions: list[dict[str, Any]], bin_path: Path, queries: list[tuple[str, str]], big_thread: str) -> dict[str, Any]:
    with tempfile.TemporaryDirectory(prefix=f"kura-traj-{layout}-") as tmp:
        data_dir, log = Path(tmp) / "data", Path(tmp) / "kura.log"
        port = br.free_port()
        base = f"http://127.0.0.1:{port}"
        split = layout.endswith("+split")
        payload_layout = layout.removesuffix("+split")
        proc = start_kura(bin_path, data_dir, port, log, split)
        try:
            sent = n_spans = batch_no = seq = 0
            batch: list[dict[str, Any]] = []
            batch_bytes = 0
            t0 = time.perf_counter()

            def flush() -> None:
                nonlocal batch, batch_bytes, batch_no
                if batch:
                    br.post_json(f"{base}/v1/ingest", {"batch_id": f"{layout}-{batch_no}", "spans": batch})
                    batch, batch_bytes, batch_no = [], 0, batch_no + 1

            global_seen: set[str] = set()
            for num, sess in enumerate(sessions):
                spans = to_spans(payload_layout, sess, num, seq, global_seen)
                seq += len(spans) + 1
                for s in spans:
                    raw = payload_bytes(s)
                    if batch and (batch_bytes + raw > MAX_BATCH_BYTES or len(batch) >= 2_000):
                        flush()
                    batch.append(s)
                    batch_bytes += raw
                    sent += raw
                    n_spans += 1
            flush()
            ingest_s = time.perf_counter() - t0
            wal_bytes = b2.http_json(f"{base}/v1/stats")["total_object_bytes"]
            t0 = time.perf_counter()
            br.post_json(f"{base}/v1/compact", timeout=1800.0)
            compact_s = time.perf_counter() - t0
            stats = b2.http_json(f"{base}/v1/stats")
            stored = stats["total_object_bytes"]  # live runs only (retired WAL runs await GC on disk)
            proc.terminate()
            proc.wait(timeout=30)
            proc = start_kura(bin_path, data_dir, port, log, split)
            res: dict[str, Any] = {"layout": layout, "spans": n_spans, "sent_bytes": sent, "stored_bytes": stored, "parquet_bytes": stats["parquet_bytes"], "fts_bytes": stats["fts_bytes"], "ingest_s": round(ingest_s, 1), "compact_s": round(compact_s, 1), "queries": []}
            for label, q in queries:
                cold_t = time.perf_counter()
                first = b2.http_json(f"{base}/v1/search", {"q": q, "limit": 0, "count": "exact"})
                cold_ms = (time.perf_counter() - cold_t) * 1000
                count_ms, _ = med(lambda: b2.http_json(f"{base}/v1/search", {"q": q, "limit": 0, "count": "exact"}))

                def top() -> int:
                    req = urllib.request.Request(f"{base}/v1/search", data=json.dumps({"q": q, "limit": 20, "count": "exact"}).encode(), headers={"Content-Type": "application/json"})
                    with urllib.request.urlopen(req, timeout=120) as r:
                        return len(r.read())

                top_ms, top_bytes = med(top)
                res["queries"].append({"label": label, "q": q, "matches": first["total_matches"], "first_count_ms": round(cold_ms, 2), "count_ms": round(count_ms, 2), "top20_ms": round(top_ms, 2), "top20_response_bytes": top_bytes})

            def thread() -> int:
                with urllib.request.urlopen(f"{base}/v1/threads/{big_thread}", timeout=300) as r:
                    return len(r.read())

            th_ms, th_bytes = med(thread, 3)
            res["wal_bytes_before_compaction"] = wal_bytes
            res["thread_load"] = {"thread_id": big_thread, "ms": round(th_ms, 1), "response_bytes": th_bytes}
            return res
        finally:
            proc.terminate()
            proc.wait(timeout=30)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--sessions", type=int, default=120)
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--bin", type=Path, default=Path(".cache/.bin/kura"))
    ap.add_argument("--results", type=Path)
    ap.add_argument("--layouts", default=",".join(LAYOUTS))
    args = ap.parse_args()

    gen = Sessions(args.seed)
    sessions = [gen.session(n) for n in range(args.sessions)]
    n_calls = sum(len(s["calls"]) for s in sessions)
    input_bytes = sum(item_bytes(it) for s in sessions for c in s["calls"] for it in c["given"])
    uniq: dict[str, dict[str, Any]] = {}
    per_session_unique = 0
    for s in sessions:
        local: dict[str, dict[str, Any]] = {}
        for c in s["calls"]:
            for it in [*c["given"], c["reply"], *[x for pair in c["tools"] for x in pair]]:
                local.setdefault(item_hash(it), it)
        per_session_unique += sum(map(item_bytes, local.values()))
        uniq.update(local)
    unique_bytes = sum(map(item_bytes, uniq.values()))
    zstd_floor = len(zstandard.ZstdCompressor(level=3).compress("\n".join(it["content"] for it in uniq.values()).encode()))
    compactions = sum(1 for s in sessions for a, b in zip(s["calls"], s["calls"][1:]) if len(b["given"]) < len(a["given"]))

    # Ground truth for the search needles: how many distinct items hold each one.
    with_needle = [s for s in sessions if s["needle_user"]]
    target = max(with_needle, key=lambda s: len(s["calls"]))
    err_items = sum(1 for it in uniq.values() if NEEDLE_ERR in it["content"])
    common = gen.vocab[2000]
    common_items = sum(1 for it in uniq.values() if common in it["content"].split())
    queries = [
        (f"one user message ({target['needle_user']}); truth: 1 item", target["needle_user"]),
        (f"rare tool error; truth: {err_items} items", NEEDLE_ERR),
        (f"ordinary word `{common}`; truth: ~{common_items} items", common),
    ]
    big = max(sessions, key=lambda s: len(s["calls"]))

    print(f"sessions={len(sessions)} llm_calls={n_calls} compactions={compactions} longest_session={len(big['calls'])} calls")
    print(f"history bytes sent across all calls: {input_bytes / 1e6:.1f} MB; distinct item bytes: {unique_bytes / 1e6:.1f} MB "
          f"({100 * (1 - unique_bytes / input_bytes):.1f}% of what is sent is a repeat); zstd-3 of distinct items: {zstd_floor / 1e6:.1f} MB")

    out: dict[str, Any] = {
        "sessions": len(sessions), "llm_calls": n_calls, "compactions": compactions, "history_bytes": input_bytes,
        "distinct_item_bytes": unique_bytes, "distinct_item_bytes_per_session_scope": per_session_unique,
        "distinct_items_zstd3_bytes": zstd_floor, "layouts": [],
    }
    for layout in args.layouts.split(","):
        r = run_layout(layout, sessions, args.bin, queries, big["thread_id"])
        out["layouts"].append(r)
        print(f"\n[{layout}] spans={r['spans']} sent={r['sent_bytes'] / 1e6:.1f} MB stored={r['stored_bytes'] / 1e6:.2f} MB "
              f"(parquet {r['parquet_bytes'] / 1e6:.2f} + search index {r['fts_bytes'] / 1e6:.2f}; x{r['stored_bytes'] / zstd_floor:.2f} of floor) wal={r['wal_bytes_before_compaction'] / 1e6:.1f} MB ingest={r['ingest_s']}s compact={r['compact_s']}s")
        for q in r["queries"]:
            print(f"  {q['label']:<58} matches={q['matches']:>6} first={q['first_count_ms']:>8.2f}ms count={q['count_ms']:>7.2f}ms top20={q['top20_ms']:>8.2f}ms top20_bytes={q['top20_response_bytes']:>10}")
        print(f"  load longest session: {r['thread_load']['ms']} ms, {r['thread_load']['response_bytes'] / 1e6:.2f} MB returned")
    if args.results:
        args.results.parent.mkdir(parents=True, exist_ok=True)
        args.results.write_text(json.dumps(out, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
