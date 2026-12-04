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
import re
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
            # Adversarial near-misses: token-boundary cases where naive substring matching and
            # Kura's identifier-token semantics disagree. Each branch consumes exactly one RNG draw
            # (like the branches it replaces) so the rest of the dataset stays byte-identical.
            elif idx % 260 == 71:
                # NOT `rate_limit_exceeded`, NOT `rate_limit*` (token is `xrate_limit_exceeded`)
                tool_io = f"tool={tool} status=429 code=xrate_limit_exceeded detail={vocab[rng.randrange(n_vocab)]}"
            elif idx % 260 == 72:
                # NOT `rate_limit_exceeded`, NOT `rate_limit*` (token is `pre.rate_limit_exceeded`)
                tool_io = f"tool={tool} status=429 code=pre.rate_limit_exceeded detail={vocab[rng.randrange(n_vocab)]}"
            elif idx % 260 == 73:
                # IS `rate_limit_exceeded` and `rate_limit*` (`/`-split sub-identifier)
                tool_io = f"tool={tool} status=429 upstream/rate_limit_exceeded detail={vocab[rng.randrange(n_vocab)]}"
            elif idx % 260 == 74:
                # NOT `rate_limit_exceeded` (token is `rate_limit_exceeded_v2`), IS `rate_limit*`
                tool_io = f"tool={tool} status=429 code=rate_limit_exceeded_v2 detail={vocab[rng.randrange(n_vocab)]}"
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


# --- DuckDB truth-oracle helpers ------------------------------------------------------------
# Kura matches bare words / identifiers / `prefix*` against *tokens*, not raw substrings. A
# compound identifier token is a maximal run of `[a-z0-9_.\-/:]` with leading/trailing separators
# trimmed; runs containing `/` or `:` are additionally indexed as their `/`/`:`-split parts. The
# regexes below encode that boundary rule in plain SQL so the oracle stays independent of Kura's
# code. (Kura skips identifiers longer than 64 bytes, and reads the JSON escapes `\n`, `\r`, `\t`
# as separators (`kura-engine/src/text_escape.rs`); the generator emits neither long runs nor
# backslashes, so the regexes leave both rules out.)
_IDENT_CLASS = r"a-z0-9_./:\-"
_SEP_CLASS = r"_.\-"
_LEFT_EDGE = rf"(^|[^{_IDENT_CLASS}]|[/:])[{_SEP_CLASS}]*"
_RIGHT_EDGE = rf"[{_SEP_CLASS}]*($|[^{_IDENT_CLASS}]|[/:])"


def sql_ident_token(col: str, ident: str) -> str:
    """Row contains `ident` as a whole identifier token (Kura `tool:rate_limit_exceeded`)."""
    pattern = _LEFT_EDGE + re.escape(ident.lower()) + _RIGHT_EDGE
    return f"regexp_matches(lower(coalesce({col},'')), '{pattern}')"


def sql_ident_prefix(col: str, prefix: str) -> str:
    """Row contains an identifier token starting with `prefix` (Kura `tool:rate_limit*`)."""
    pattern = _LEFT_EDGE + re.escape(prefix.lower())
    return f"regexp_matches(lower(coalesce({col},'')), '{pattern}')"


def sql_contains(col: str, needle: str) -> str:
    """Case-insensitive substring. Exact oracle for quoted phrases and for `*infix*` needles made
    only of `[a-z0-9]`: such a needle can never straddle a token boundary, so substring presence
    is equivalent to "some token contains it"."""
    return f"contains(lower(coalesce({col},'')), '{needle.lower()}')"


def sql_any_text(fn: Any, needle: str) -> str:
    return "(" + " OR ".join(fn(c, needle) for c in ("prompt", "completion", "tool_io_text")) + ")"


TOPK_COLS = (
    "span_id, trace_id, thread_id, agent, name, span_type, status, start_time_ms, end_time_ms, "
    "prompt, completion, tool_io_text"
)


def http_json(url: str, payload: dict[str, Any] | None = None, method: str | None = None) -> Any:
    data = json.dumps(payload).encode() if payload is not None else None
    headers = {"Content-Type": "application/json"} if data is not None else {}
    req = urllib.request.Request(url, data=data, headers=headers, method=method or ("POST" if data else "GET"))
    with urllib.request.urlopen(req, timeout=60) as resp:
        return json.loads(resp.read().decode())


def wait_ready(port: int, proc: subprocess.Popen[bytes], log_path: Path | None = None) -> None:
    for _ in range(100):
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/v1/healthz", timeout=1) as r:
                if r.status == 200:
                    return
        except Exception:
            if proc.poll() is not None:
                if log_path is not None and log_path.exists():
                    err = log_path.read_text(errors="replace")[-4000:]
                elif proc.stderr is not None:
                    err = proc.stderr.read().decode(errors="replace")
                else:
                    err = ""
                raise RuntimeError(f"kura exited early ({proc.returncode}): {err}")
            time.sleep(0.05)
    raise RuntimeError("kura healthz timeout")


def main() -> None:
    parser = argparse.ArgumentParser(description="Bench v2: realistic-vocabulary complex search vs DuckDB")
    parser.add_argument("--spans", type=int, default=20_000, help="Number of spans to generate (default 20,000)")
    parser.add_argument("--batch-size", type=int, default=2_000)
    parser.add_argument("--bin", type=Path, default=Path(".cache/.bin/kura"))
    parser.add_argument("--iterations", type=int, default=5)
    parser.add_argument("--results", type=Path, default=None, help="Optional JSON output path")
    args = parser.parse_args()

    rng = random.Random(20261202)
    vocab = build_realistic_vocab(rng, size=45_000)
    now_ms = int(time.time() * 1000)
    cutoff_24h = now_ms - 24 * 3_600_000

    with tempfile.TemporaryDirectory() as td:
        data_dir = Path(td) / "kura_data"
        log_path = Path(td) / "kura.stderr.log"
        port = 18115
        with log_path.open("ab") as log_file:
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
                stdout=subprocess.DEVNULL,
                stderr=log_file,
            )
        try:
            wait_ready(port, proc, log_path)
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

            # Complex queries + DuckDB SQL truth oracle (WHERE clauses). Token-level Kura matchers
            # (bare identifiers, `prefix*`) use boundary-aware regexes; phrases and alnum infixes
            # use substring `contains` (see oracle helpers above for why that is exact).
            refusal = sql_contains("completion", "I cannot help with that")
            tier_ent = "json_extract_string(attributes_json, '$.customer.tier') = 'enterprise'"
            queries: list[tuple[str, str, str]] = [
                (
                    "Scoped refusal phrase (skips 20% sys prompt!)",
                    'completion:"I cannot help with that"',
                    refusal,
                ),
                (
                    "Exact error identifier (`rate_limit_exceeded`)",
                    "tool:rate_limit_exceeded",
                    sql_ident_token("tool_io_text", "rate_limit_exceeded"),
                ),
                (
                    "Prefix wildcard (`rate_limit*`)",
                    "tool:rate_limit*",
                    sql_ident_prefix("tool_io_text", "rate_limit"),
                ),
                (
                    "Infix wildcard (`*watchdog*`)",
                    "*watchdog*",
                    sql_any_text(sql_contains, "watchdog"),
                ),
                (
                    "Boolean combo (scoped phrase + JSON tier + start>24h)",
                    f'completion:"I cannot help with that" AND attr.customer.tier:enterprise AND start:>{cutoff_24h}',
                    f"{refusal} AND {tier_ent} AND start_time_ms > {cutoff_24h}",
                ),
                (
                    "Metadata + range + JSON (`model + env + duration>30s`)",
                    "model:claude-opus-4-6 AND attr.env:prod AND duration:>30s",
                    "model = 'claude-opus-4-6' AND json_extract_string(attributes_json, '$.env') = 'prod' AND (end_time_ms - start_time_ms) > 30000",
                ),
                (
                    "Boolean OR + NOT (`rate_limit* OR *watchdog* AND NOT status:ok`)",
                    "(tool:rate_limit* OR *watchdog*) AND NOT status:ok",
                    f"({sql_ident_prefix('tool_io_text', 'rate_limit')} OR {sql_any_text(sql_contains, 'watchdog')}) AND status != 'ok'",
                ),
                (
                    "NOT quoted phrase + agent + tier",
                    'agent:support-triage AND attr.customer.tier:enterprise AND NOT completion:"I cannot help with that"',
                    f"agent = 'support-triage' AND {tier_ent} AND NOT {refusal}",
                ),
            ]

            # Sanity check that the adversarial near-miss rows exist and that the naive substring
            # oracle would have been wrong on this dataset (so the token-aware oracle is load-bearing).
            naive_exact = con.execute(
                f"SELECT count(*) FROM kura_spans WHERE {sql_contains('tool_io_text', 'rate_limit_exceeded')}"
            ).fetchone()[0]
            token_exact = con.execute(
                f"SELECT count(*) FROM kura_spans WHERE {sql_ident_token('tool_io_text', 'rate_limit_exceeded')}"
            ).fetchone()[0]
            print(
                f"Oracle check: substring('rate_limit_exceeded')={naive_exact} vs "
                f"token('rate_limit_exceeded')={token_exact} (near-miss rows planted: {naive_exact - token_exact})"
            )
            assert naive_exact > token_exact, "near-miss rows missing: token oracle not exercised"

            print(
                f"\n{'Query':<58} | {'Hits':>6} | {'Kura cnt':>9} | {'Duck cnt':>9} | "
                f"{'Kura top20':>10} | {'Duck top20':>10} | {'Cnt x':>6} | {'Top20 x':>7} | Parity"
            )
            print("-" * 150)

            # Restart Kura cleanly so first run warms from disk, then compare apples-to-apples!
            proc.terminate()
            proc.wait(timeout=5)
            with log_path.open("ab") as log_file:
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
                    stdout=subprocess.DEVNULL,
                    stderr=log_file,
                )
            wait_ready(port, proc, log_path)

            def median_ms(fn: Any) -> tuple[float, Any]:
                fn()  # warm-up
                times, out = [], None
                for _ in range(args.iterations):
                    t0 = time.perf_counter()
                    out = fn()
                    times.append((time.perf_counter() - t0) * 1000.0)
                return statistics.median(times), out

            search_url = f"http://127.0.0.1:{port}/v1/search"
            results: list[dict[str, Any]] = []
            for label, kura_q, where in queries:
                count_sql = f"SELECT count(*) FROM kura_spans WHERE {where}"
                topk_sql = (
                    f"SELECT {TOPK_COLS} FROM kura_spans WHERE {where} "
                    f"ORDER BY start_time_ms DESC, span_id ASC LIMIT 20"
                )
                # Count-only: Kura `limit=0, count=exact` vs DuckDB `SELECT count(*)`.
                kura_count_ms, k_res = median_ms(
                    lambda: http_json(search_url, {"q": kura_q, "limit": 0, "count": "exact"})
                )
                duck_count_ms, duck_cnt = median_ms(lambda: con.execute(count_sql).fetchone()[0])
                # What a UI actually needs: exact count + newest 20 hits with text.
                kura_top_ms, k_hits = median_ms(
                    lambda: http_json(search_url, {"q": kura_q, "limit": 20, "count": "exact"})
                )
                duck_top_ms, duck_rows = median_ms(lambda: con.execute(topk_sql).fetchall())

                assert k_res["count_is_exact"], f"Expected exact count for {label}"
                count_ok = k_res["total_matches"] == duck_cnt and k_hits["total_matches"] == duck_cnt
                kura_ids = [h["span_id"] for h in k_hits["hits"]]
                duck_ids = [r[0] for r in duck_rows]
                hits_ok = kura_ids == duck_ids
                parity = "EXACT" if (count_ok and hits_ok) else (
                    f"MISMATCH (count {k_res['total_matches']} vs {duck_cnt}; "
                    f"top20 ids equal={hits_ok})"
                )
                print(
                    f"{label:<58} | {duck_cnt:>6} | {kura_count_ms:>7.2f}ms | {duck_count_ms:>7.2f}ms | "
                    f"{kura_top_ms:>8.2f}ms | {duck_top_ms:>8.2f}ms | "
                    f"{duck_count_ms / max(kura_count_ms, 0.01):>5.1f}x | "
                    f"{duck_top_ms / max(kura_top_ms, 0.01):>6.1f}x | {parity}"
                )
                results.append(
                    {
                        "label": label,
                        "hits": duck_cnt,
                        "kura_count_ms": round(kura_count_ms, 3),
                        "duckdb_count_ms": round(duck_count_ms, 3),
                        "kura_top20_ms": round(kura_top_ms, 3),
                        "duckdb_top20_ms": round(duck_top_ms, 3),
                        "count_parity": count_ok,
                        "top20_parity": hits_ok,
                    }
                )
                assert count_ok and hits_ok, f"{label}: {parity}"
            if args.results:
                args.results.parent.mkdir(parents=True, exist_ok=True)
                storage = {k: stats[k] for k in ("total_object_bytes", "parquet_bytes", "fts_bytes")}
                args.results.write_text(
                    json.dumps({"spans": args.spans, "storage": storage, "queries": results}, indent=2)
                )
            print(
                f"\nALL {len(queries)} COMPLEX QUERIES PASSED EXACT DUCKDB PARITY "
                "(counts + newest-20 hit IDs and order)!"
            )
        finally:
            proc.terminate()
            proc.wait(timeout=5)


if __name__ == "__main__":
    main()
