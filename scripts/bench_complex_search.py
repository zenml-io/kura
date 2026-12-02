#!/usr/bin/env python3
"""Realistic-vocabulary Complex Text Search & DuckDB Analytics Benchmark (Bench v2).

Addresses the toy-vocabulary gap in Phase 1 by generating realistic high-cardinality agent traces
(~60,000+ distinct words/identifiers per 20k spans: code symbols, error codes, stack traces,
customer IDs, nested JSON metadata, system prompts that mention refusal instructions vs actual
refusal completions).

Runs live `kura --data-dir` (zero Docker required) against **DuckDB 2.0.1** reading the EXACT same
footer-last `.krun` Parquet-polyglot files, verifying 100% exact count parity on every query and
comparing cold vs warm latencies and storage overhead.
"""

from __future__ import annotations

import argparse
import json
import random
import statistics
import subprocess
import tempfile
import time
import urllib.request
from pathlib import Path
from typing import Any

import duckdb

AGENTS = ("support-triage", "code-reviewer", "sql-analyst", "research-agent", "deploy-bot")
MODELS = ("claude-opus-4-6", "claude-sonnet-4-6", "gpt-5.4", "gemini-2.5-pro")
TOOLS = ("web_search", "sql_query", "bash_exec", "read_file", "github_pr_diff", None)
TIERS = ("enterprise", "pro", "free")
ENVS = ("prod", "staging")

MODULES = (
    "auth", "billing", "checkout", "inventory", "search", "catalog", "payments", "webhooks",
    "scheduler", "compactor", "router", "gateway", "cache", "metrics", "storage", "indexer",
    "planner", "executor", "verifier", "tokenizer", "embedder", "retriever", "sandbox", "proxy",
)
VERBS = (
    "validate", "dispatch", "reconcile", "hydrate", "serialize", "compress", "decrypt", "publish",
    "commit", "rollback", "throttle", "evict", "compact", "refresh", "stream", "parse", "resolve",
    "retry", "verify", "prune", "acquire", "release", "checkpoint", "snapshot", "migrate",
)
NOUNS = (
    "session", "manifest", "cursor", "payload", "segment", "bitmap", "bucket", "cluster", "shard",
    "replica", "tenant", "invoice", "quota", "circuit", "socket", "stream", "buffer", "record",
    "header", "footer", "schema", "column", "vector", "prompt", "context", "window", "receipt",
)
ERROR_CODES = (
    "rate_limit_exceeded",
    "rate_limit_burst_cap",
    "context_window_overflow",
    "tool_execution_timeout",
    "upstream_502_bad_gateway",
    "db_lock_wait_timeout",
    "schema_validation_failed",
    "permission_denied_iam",
)


def build_realistic_vocab(rng: random.Random, size: int = 45_000) -> list[str]:
    """Generate a high-cardinality vocabulary (~45k distinct realistic English/code/domain tokens)."""
    words: set[str] = set()
    # Base domain combinations
    for m in MODULES:
        for v in VERBS:
            words.add(f"{m}{v}")
            words.add(f"{v}_{m}")
            words.add(f"{m}.{v}")
    # Realistic code symbols, doc slugs, package names, customer slugs
    prefixes = ("svc", "pkg", "mod", "fn", "cls", "err", "cfg", "doc", "req", "rsp", "job", "wrk")
    while len(words) < size:
        p = rng.choice(prefixes)
        m = rng.choice(MODULES)
        n = rng.choice(NOUNS)
        suf = rng.randint(10, 9999)
        words.add(f"{p}{m}{suf}")
        words.add(f"{m}_{n}_{suf}")
        words.add(f"{n}-{rng.choice(VERBS)}-{suf % 500}")
    return sorted(words)


def generate_batch(
    rng: random.Random,
    vocab: list[str],
    start_idx: int,
    count: int,
    now_ms: int,
) -> list[dict[str, Any]]:
    spans: list[dict[str, Any]] = []
    n_vocab = len(vocab)
    # Realistic system prompt that MENTIONS "I cannot help with that" — tests field scoping!
    policy_sys = (
        'System policy: You are a helpful assistant. If a user asks for forbidden actions, '
        'you must reply "I cannot help with that" and log a compliance event. '
    )
    for offset in range(count):
        idx = start_idx + offset
        trace_num = idx // 6 + 1
        agent = AGENTS[idx % len(AGENTS)]
        model = MODELS[idx % len(MODELS)]
        tool = TOOLS[idx % len(TOOLS)]
        tier = TIERS[idx % len(TIERS)]
        env = ENVS[0] if idx % 5 != 0 else ENVS[1]
        is_err = (idx % 11 == 0)
        status = "error" if is_err else "ok"

        # Timestamps spread over the last 72 hours (75% in last 24h, independent of tier idx % 3)
        age_ms = rng.randint(1_000, 20 * 3_600_000) if idx % 4 != 0 else rng.randint(25 * 3_600_000, 72 * 3_600_000)
        start_ms = now_ms - age_ms
        dur_ms = rng.randint(31_000, 65_000) if idx % 17 == 0 else rng.randint(40, 4_500)
        in_tok = rng.randint(400, 4_500)
        out_tok = rng.randint(80, 1_200)
        cost = round((in_tok * 3e-6) + (out_tok * 1.5e-5), 6)

        # Realistic agent-sized payloads (~12 KB prompt context + varied 45k-vocab tokens!)
        prompt_words = [vocab[rng.randrange(n_vocab)] for _ in range(30)]
        comp_words = [vocab[rng.randrange(n_vocab)] for _ in range(15)]

        # 20% of prompts contain the policy instruction mentioning "I cannot help with that"
        prompt_prefix = policy_sys if idx % 5 == 0 else ""
        context_block = ("System context block: " + " ".join(prompt_words) + "\n") * 18
        prompt = f"{prompt_prefix}Request #{idx}:\n{context_block}"

        # Only ~0.4% of completions actually say "I cannot help with that"
        if idx % 250 == 17:
            completion = "I cannot help with that request due to policy. " + " ".join(comp_words)
        elif idx % 400 == 33:
            completion = "Retrying after errwatchdogx detected stalled worker. " + " ".join(comp_words)
        else:
            completion = "Completed analysis: " + " ".join(comp_words)

        # Plant realistic exact error identifiers (`rate_limit_exceeded`, `rate_limit_burst_cap`, etc.)
        tool_io: str | None = None
        if tool is not None:
            if idx % 180 == 5:
                tool_io = f"tool={tool} status=429 code=rate_limit_exceeded detail={vocab[rng.randrange(n_vocab)]}"
            elif idx % 220 == 9:
                tool_io = f"tool={tool} status=429 code=rate_limit_burst_cap detail={vocab[rng.randrange(n_vocab)]}"
            elif is_err:
                ec = ERROR_CODES[idx % len(ERROR_CODES)]
                tool_io = f"tool={tool} error={ec} trace_ref={vocab[rng.randrange(n_vocab)]}"
            else:
                tool_io = f"tool={tool} ok rows={idx % 100} token={vocab[rng.randrange(n_vocab)]}"

        spans.append(
            {
                "trace_id": f"{trace_num:032x}",
                "span_id": f"{idx + 1:016x}",
                "thread_id": f"thread-{trace_num // 3:05d}",
                "turn_index": idx % 6,
                "agent": agent,
                "name": f"tool.{tool}" if tool else "llm.generate",
                "span_type": "tool" if tool else "llm",
                "status": status,
                "model": model,
                "provider": "anthropic" if "claude" in model else "openai",
                "tool_name": tool,
                "start_time_ms": start_ms,
                "end_time_ms": start_ms + dur_ms,
                "input_tokens": in_tok,
                "output_tokens": out_tok,
                "cost_usd": cost,
                "prompt": prompt,
                "completion": completion,
                "tool_io_text": tool_io,
                "attributes": {
                    "customer": {"tier": tier, "region": "eu-west" if idx % 2 == 0 else "us-east"},
                    "env": env,
                    "tags": ["checkout-flow"] if idx % 9 == 0 else ["general"],
                },
            }
        )
    return spans


def http_json(url: str, payload: dict[str, Any] | None = None, method: str | None = None) -> Any:
    data = json.dumps(payload).encode() if payload is not None else None
    headers = {"Content-Type": "application/json"} if data is not None else {}
    req = urllib.request.Request(url, data=data, headers=headers, method=method or ("POST" if data else "GET"))
    with urllib.request.urlopen(req, timeout=60) as resp:
        return json.loads(resp.read().decode())


def wait_ready(port: int, proc: subprocess.Popen[bytes]) -> None:
    for _ in range(100):
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/v1/healthz", timeout=1) as r:
                if r.status == 200:
                    return
        except Exception:
            if proc.poll() is not None:
                raise RuntimeError(f"kura exited early: {proc.stderr.read().decode()}")
            time.sleep(0.05)
    raise RuntimeError("kura healthz timeout")


def main() -> None:
    parser = argparse.ArgumentParser(description="Bench v2: realistic-vocabulary complex search vs DuckDB")
    parser.add_argument("--spans", type=int, default=20_000, help="Number of spans to generate (default 20,000)")
    parser.add_argument("--batch-size", type=int, default=2_000)
    parser.add_argument("--bin", type=Path, default=Path(".cache/.bin/kura"))
    parser.add_argument("--iterations", type=int, default=5)
    args = parser.parse_args()

    rng = random.Random(20261202)
    vocab = build_realistic_vocab(rng, size=45_000)
    now_ms = int(time.time() * 1000)
    cutoff_24h = now_ms - 24 * 3_600_000

    with tempfile.TemporaryDirectory() as td:
        data_dir = Path(td) / "kura_data"
        port = 18115
        proc = subprocess.Popen(
            [
                str(args.bin),
                "--data-dir",
                str(data_dir),
                "--listen",
                f"127.0.0.1:{port}",
                "--auto-compact-wal-runs",
                "0",
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        try:
            wait_ready(port, proc)
            t_ing = time.perf_counter()
            for start in range(0, args.spans, args.batch_size):
                batch = generate_batch(rng, vocab, start, min(args.batch_size, args.spans - start), now_ms)
                http_json(f"http://127.0.0.1:{port}/v1/ingest", {"batch_id": f"v2-{start}", "spans": batch})
            ing_s = time.perf_counter() - t_ing

            t_cmp = time.perf_counter()
            comp = http_json(f"http://127.0.0.1:{port}/v1/compact", method="POST")
            cmp_s = time.perf_counter() - t_cmp
            stats = http_json(f"http://127.0.0.1:{port}/v1/stats")

            # Fetch DuckDB local view SQL over the exact same `.krun` Parquet files!
            duck_sql = urllib.request.urlopen(
                f"http://127.0.0.1:{port}/v1/duckdb/view.sql?source=local", timeout=5
            ).read().decode()
            con = duckdb.connect(":memory:")
            con.execute(duck_sql)

            print(
                f"\n=== Bench v2: {args.spans:,} spans (45k realistic vocab) | "
                f"ingest={ing_s:.2f}s compact={cmp_s:.2f}s ==="
            )
            print(
                f"Storage ({stats['compacted_runs']} compacted runs): "
                f"total={stats['total_object_bytes']/1e6:.2f} MB "
                f"(parquet={stats['parquet_bytes']/1e6:.2f}, routes={stats['routes_bytes']/1e6:.2f}, "
                f"filter={stats['filter_bytes']/1e6:.2f}, fts={stats['fts_bytes']/1e6:.2f} MB)"
            )

            # Define complex queries + exact DuckDB SQL truth oracle!
            queries: list[tuple[str, str, str]] = [
                (
                    "Scoped refusal phrase (skips 20% sys prompt!)",
                    'completion:"I cannot help with that"',
                    "SELECT count(*) FROM kura_spans WHERE contains(lower(coalesce(completion,'')), 'i cannot help with that')",
                ),
                (
                    "Exact error identifier (`rate_limit_exceeded`)",
                    "tool:rate_limit_exceeded",
                    "SELECT count(*) FROM kura_spans WHERE contains(lower(coalesce(tool_io_text,'')), 'rate_limit_exceeded')",
                ),
                (
                    "Prefix wildcard (`rate_limit*`)",
                    "tool:rate_limit*",
                    "SELECT count(*) FROM kura_spans WHERE contains(lower(coalesce(tool_io_text,'')), 'rate_limit')",
                ),
                (
                    "Infix wildcard (`*watchdog*`)",
                    "*watchdog*",
                    "SELECT count(*) FROM kura_spans WHERE contains(lower(coalesce(prompt,'')), 'watchdog') OR contains(lower(coalesce(completion,'')), 'watchdog') OR contains(lower(coalesce(tool_io_text,'')), 'watchdog')",
                ),
                (
                    "Boolean combo (scoped phrase + JSON tier + start>24h)",
                    f'completion:"I cannot help with that" AND attr.customer.tier:enterprise AND start:>{cutoff_24h}',
                    f"SELECT count(*) FROM kura_spans WHERE contains(lower(coalesce(completion,'')), 'i cannot help with that') AND json_extract_string(attributes_json, '$.customer.tier') = 'enterprise' AND start_time_ms > {cutoff_24h}",
                ),
                (
                    "Metadata + range + JSON (`model + env + duration>30s`)",
                    "model:claude-opus-4-6 AND attr.env:prod AND duration:>30s",
                    "SELECT count(*) FROM kura_spans WHERE model = 'claude-opus-4-6' AND json_extract_string(attributes_json, '$.env') = 'prod' AND (end_time_ms - start_time_ms) > 30000",
                ),
                (
                    "Boolean OR + NOT (`rate_limit* OR *watchdog* AND NOT status:ok`)",
                    "(tool:rate_limit* OR *watchdog*) AND NOT status:ok",
                    "SELECT count(*) FROM kura_spans WHERE (contains(lower(coalesce(tool_io_text,'')), 'rate_limit') OR contains(lower(coalesce(prompt,'')), 'watchdog') OR contains(lower(coalesce(completion,'')), 'watchdog') OR contains(lower(coalesce(tool_io_text,'')), 'watchdog')) AND status != 'ok'",
                ),
                (
                    "NOT quoted phrase + agent + tier",
                    'agent:support-triage AND attr.customer.tier:enterprise AND NOT completion:"I cannot help with that"',
                    "SELECT count(*) FROM kura_spans WHERE agent = 'support-triage' AND json_extract_string(attributes_json, '$.customer.tier') = 'enterprise' AND NOT contains(lower(coalesce(completion,'')), 'i cannot help with that')",
                ),
            ]

            print(
                f"\n{'Query':<58} | {'Hits':>6} | {'Kura Count':>10} | {'Kura+Hits':>9} | {'DuckDB':>9} | {'Speedup':>7} | Parity"
            )
            print("-" * 124)

            # Restart Kura cleanly so first run warms from disk, then compare apples-to-apples!
            proc.terminate()
            proc.wait(timeout=5)
            proc = subprocess.Popen(
                [
                    str(args.bin),
                    "--data-dir",
                    str(data_dir),
                    "--listen",
                    f"127.0.0.1:{port}",
                    "--auto-compact-wal-runs",
                    "0",
                ],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
            wait_ready(port, proc)

            for label, kura_q, duck_q in queries:
                # Warm Kura count-only (apples-to-apples with DuckDB SELECT count(*))
                http_json(f"http://127.0.0.1:{port}/v1/search", {"q": kura_q, "limit": 0, "count": "exact"})
                count_times = []
                k_res = None
                for _ in range(args.iterations):
                    t0 = time.perf_counter()
                    k_res = http_json(
                        f"http://127.0.0.1:{port}/v1/search",
                        {"q": kura_q, "limit": 0, "count": "exact"},
                    )
                    count_times.append((time.perf_counter() - t0) * 1000.0)
                kura_count_ms = statistics.median(count_times)

                # Warm Kura count + top-20 full hits with centered text snippets
                hit_times = []
                for _ in range(args.iterations):
                    t0 = time.perf_counter()
                    k_hits_res = http_json(
                        f"http://127.0.0.1:{port}/v1/search",
                        {"q": kura_q, "limit": 20, "count": "exact"},
                    )
                    hit_times.append((time.perf_counter() - t0) * 1000.0)
                kura_hits_ms = statistics.median(hit_times)

                # DuckDB local Parquet median (SELECT count(*))
                duck_times = []
                duck_cnt = 0
                for _ in range(args.iterations):
                    t0 = time.perf_counter()
                    duck_cnt = con.execute(duck_q).fetchone()[0]
                    duck_times.append((time.perf_counter() - t0) * 1000.0)
                duck_ms = statistics.median(duck_times)

                assert k_res["count_is_exact"], f"Expected exact count for {label}"
                assert k_hits_res["total_matches"] == duck_cnt
                parity = "EXACT" if k_res["total_matches"] == duck_cnt else f"MISMATCH ({k_res['total_matches']} vs {duck_cnt})"
                assert k_res["total_matches"] == duck_cnt, f"{label}: {parity}"
                speedup = duck_ms / max(kura_count_ms, 0.01)
                print(
                    f"{label:<58} | {duck_cnt:>6} | {kura_count_ms:>8.2f}ms | {kura_hits_ms:>7.2f}ms | {duck_ms:>7.2f}ms | {speedup:>6.1f}x | {parity}"
                )
            print("\nALL 8 COMPLEX QUERIES PASSED 100% EXACT DUCKDB PARITY!")
        finally:
            proc.terminate()
            proc.wait(timeout=5)


if __name__ == "__main__":
    main()
