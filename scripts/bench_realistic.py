#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["duckdb>=1.4.0"]
# ///
"""Realistic agent-trace benchmark (Bench v3): shared-context prompts, tool output, late evals.

Generates the deterministic dataset from `realistic_dataset.py` (growing conversation history
resent in every prompt, long shared system prompts and tool schemas, heavy-tailed tool outputs,
reused retrieved documents, a few 0.2-2 MB base64 blobs, long-running and late-arriving spans),
ingests it into a local `kura --data-dir` (zero Docker), compacts, and then:

* prints the storage breakdown from `/v1/stats` next to the raw payload bytes and the
  compression ratio (deterministic for a given `--spans/--seed/--profile` and Kura build);
* runs 10 `POST /v1/search` queries as count-only and as count + newest 20 hits, each verified
  for EXACT parity (count, newest-20 span IDs and order) against a token-boundary-aware DuckDB
  oracle reading the same `.krun` files through `GET /v1/duckdb/view.sql`;
* loads sampled traces (`GET /v1/traces/{id}`) and threads (`GET /v1/threads/{id}`) and checks
  span IDs, order and payload SHA-256 against DuckDB.

Exits non-zero on any parity failure. Latencies are medians over `--iterations` on whatever
machine runs this: treat them as indicative only (noisy on shared or small hosts) and re-measure
on a quiet machine before quoting them. Storage and parity results do not depend on the host.

    uv run scripts/bench_realistic.py --spans 20000 [--profile chat|tools|mixed] [--seed N]
        [--bin .cache/.bin/kura] [--iterations 3] [--results out.json] [--duckdb-threads N]
"""

from __future__ import annotations

import argparse
import hashlib
import json
import random
import socket
import statistics
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path
from typing import Any, Callable

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parent))
import realistic_dataset as rd  # noqa: E402

b2 = rd.b2  # Bench v2 helpers (http_json, wait_ready, sql_contains, TOPK_COLS, ...)

TEXT_COLS = ("prompt", "completion", "tool_io_text")
MAX_BATCH_BYTES = 24 * 1024 * 1024
MAX_BATCH_SPANS = 2_000

# --- DuckDB truth oracle ------------------------------------------------------------------------
# Same token rules as Bench v2's oracle (a compound identifier is a maximal run of
# `[a-z0-9_.\-/:]` with edge separators trimmed, also indexed as its `/`/`:`-split parts), plus
# the rule Bench v2 could ignore because its generator never triggered it: Kura does not index
# identifier runs whose trimmed length exceeds 64 bytes (deep file paths, long URLs, base64).
# Runs are enumerated explicitly so that length rule is exact; the `contains` guard keeps the
# regex off the (vast majority of) rows that cannot match. Kura also reads the JSON escapes `\n`,
# `\r`, `\t` as separators (`kura-engine/src/text_escape.rs`); this generator never emits a
# backslash (checked for all three profiles), so the oracle leaves that rule out.
_RUN = r"[a-z0-9_./:\-]+"
_TRIM = r"^[_./:\-]+|[_./:\-]+$"


def _lower(col: str) -> str:
    return f"lower(coalesce({col},''))"


def _ident_terms_match(col: str, needle: str, test: str) -> str:
    """Some indexed identifier term (whole run or `/`/`:` part) of `col` satisfies `test(term)`."""
    t = rf"regexp_replace(r, '{_TRIM}', '', 'g')"
    parts = rf"list_transform(string_split_regex({t}, '[/:]'), lambda p: regexp_replace(p, '{_TRIM}', '', 'g'))"
    return (
        f"(CASE WHEN contains({_lower(col)}, '{needle}') THEN len(list_filter("
        f"regexp_extract_all({_lower(col)}, '{_RUN}'), lambda r: len({t}) BETWEEN 3 AND 64 AND "
        f"({test.format(x=t)} OR len(list_filter({parts}, lambda q: {test.format(x='q')})) > 0))) > 0 "
        f"ELSE false END)"
    )


def sql_ident_token(col: str, ident: str) -> str:
    """Kura `field:ident` for an identifier containing a separator (exact token match)."""
    return _ident_terms_match(col, ident.lower(), f"{{x}} = '{ident.lower()}'")


def sql_ident_prefix(col: str, prefix: str) -> str:
    """Kura `field:prefix*` for a prefix containing a separator (so only identifier terms match)."""
    return _ident_terms_match(col, prefix.lower(), f"starts_with({{x}}, '{prefix.lower()}')")


def sql_naive_token(col: str, ident: str) -> str:
    """Bench v2's boundary regex, i.e. the same token rule WITHOUT the 64-byte limit."""
    return b2.sql_ident_token(col, ident)


def sql_phrase(col: str, phrase: str) -> str:
    return b2.sql_contains(col, phrase.replace("'", "''"))


def any_text(fn: Callable[[str, str], str], needle: str) -> str:
    return "(" + " OR ".join(fn(c, needle) for c in TEXT_COLS) + ")"


def build_queries() -> list[tuple[str, str, str]]:
    """(label, Kura query, DuckDB WHERE clause)."""
    cutoff_24h = rd.BASE_NOW_MS - 24 * rd.HOUR_MS
    refusal = sql_phrase("completion", rd.REFUSAL)
    ident = sql_ident_token("tool_io_text", rd.NEEDLE_IDENT)
    prefix = sql_ident_prefix("tool_io_text", rd.NEEDLE_PREFIX)
    infix = any_text(b2.sql_contains, rd.NEEDLE_INFIX)
    tier_ent = "json_extract_string(attributes_json, '$.customer.tier') = 'enterprise'"
    env_prod = "json_extract_string(attributes_json, '$.env') = 'prod'"
    return [
        ("Token: exact error identifier in tool output", f"tool:{rd.NEEDLE_IDENT}", ident),
        ("Token: account id in any field (rides the history)", rd.NEEDLE_ACCOUNT, any_text(sql_ident_token, rd.NEEDLE_ACCOUNT)),
        ("Prefix: `upstream_idle*` in tool output", f"tool:{rd.NEEDLE_PREFIX}*", prefix),
        ("Phrase: refusal scoped to completion", f'completion:"{rd.REFUSAL}"', refusal),
        ("Phrase: traceback in tool output + agent + status", f'tool:"{rd.NEEDLE_TRACEBACK}" AND agent:code-reviewer AND status:error', f"{sql_phrase('tool_io_text', rd.NEEDLE_TRACEBACK)} AND agent = 'code-reviewer' AND status = 'error'"),
        ("Infix: `*deadlock*` in any field", f"*{rd.NEEDLE_INFIX}*", infix),
        ("Boolean: refusal + JSON tier + start > 24h ago", f'completion:"{rd.REFUSAL}" AND attr.customer.tier:enterprise AND start:>{cutoff_24h}', f"{refusal} AND {tier_ent} AND start_time_ms > {cutoff_24h}"),
        ("Metadata: long-running prod tool spans (>10m)", "span_type:tool AND tool_name:bash_exec AND attr.env:prod AND duration:>10m", f"span_type = 'tool' AND tool_name = 'bash_exec' AND {env_prod} AND (end_time_ms - start_time_ms) > 600000"),
        ("Boolean: (prefix OR infix) AND NOT status:ok", f"(tool:{rd.NEEDLE_PREFIX}* OR *{rd.NEEDLE_INFIX}*) AND NOT status:ok", f"({prefix} OR {infix}) AND status != 'ok'"),
        ("Late evals: failed judge verdicts, not refusals", f'span_type:eval AND attr.eval.verdict:fail AND NOT prompt:"{rd.REFUSAL}"', f"span_type = 'eval' AND json_extract_string(attributes_json, '$.eval.verdict') = 'fail' AND NOT {sql_phrase('prompt', rd.REFUSAL)}"),
    ]


# --- Kura process + ingest ------------------------------------------------------------------------
def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def start_kura(bin_path: Path, data_dir: Path, port: int, log_path: Path) -> subprocess.Popen[bytes]:
    with log_path.open("ab") as log_file:
        proc = subprocess.Popen(
            [str(bin_path), "--data-dir", str(data_dir), "--listen", f"127.0.0.1:{port}", "--auto-compact-wal-runs", "0"],
            stdout=subprocess.DEVNULL,
            stderr=log_file,
        )
    for _ in range(100):
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/v1/healthz", timeout=1) as r:
                if r.status == 200:
                    return proc
        except Exception:
            if proc.poll() is not None:
                tail = log_path.read_text(errors="replace")[-4000:] if log_path.exists() else ""
                raise RuntimeError(f"kura exited early ({proc.returncode}): {tail}")
            time.sleep(0.05)
    proc.terminate()
    raise RuntimeError("kura healthz timeout")


def post_json(url: str, payload: dict[str, Any] | None = None, timeout: float = 600.0) -> Any:
    data = b"" if payload is None else json.dumps(payload).encode()
    headers = {"Content-Type": "application/json"} if payload is not None else {}
    req = urllib.request.Request(url, data=data, headers=headers, method="POST")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode())


def get_ndjson(url: str) -> list[dict[str, Any]]:
    with urllib.request.urlopen(url, timeout=120) as resp:
        return [json.loads(line) for line in resp.read().splitlines() if line]


def ingest(base: str, gen: rd.RealisticGenerator, n_spans: int) -> dict[str, Any]:
    """Stream spans into `POST /v1/ingest` in size-bounded batches; return dataset accounting."""
    info: dict[str, Any] = {
        "raw_bytes": 0, "field_bytes": dict.fromkeys(TEXT_COLS, 0), "span_types": {}, "image_blobs": 0,
        "trace_spans": {}, "thread_spans": {}, "id_bytes": {}, "max_payload_bytes": 0,
    }
    batch: list[dict[str, Any]] = []
    batch_bytes = batch_no = 0

    def flush() -> None:
        nonlocal batch, batch_bytes, batch_no
        if batch:
            post_json(f"{base}/v1/ingest", {"batch_id": f"realistic-{batch_no}", "spans": batch})
            batch, batch_bytes, batch_no = [], 0, batch_no + 1

    for span in gen.spans(n_spans):
        raw = rd.raw_payload_bytes(span)
        info["raw_bytes"] += raw
        info["max_payload_bytes"] = max(info["max_payload_bytes"], raw)
        for f in TEXT_COLS:
            if span[f] is not None:
                info["field_bytes"][f] += len(span[f].encode())
                info["image_blobs"] += "data:image/png;base64," in span[f][-rd.MAX_IMAGE_BYTES - 64 :] and len(span[f]) > rd.MIN_IMAGE_BYTES
        info["span_types"][span["span_type"]] = info["span_types"].get(span["span_type"], 0) + 1
        for key, ident in (("trace_spans", span["trace_id"]), ("thread_spans", span["thread_id"])):
            info[key][ident] = info[key].get(ident, 0) + 1
            info["id_bytes"][ident] = info["id_bytes"].get(ident, 0) + raw
        if batch and (batch_bytes + raw > MAX_BATCH_BYTES or len(batch) >= MAX_BATCH_SPANS):
            flush()
        batch.append(span)
        batch_bytes += raw
    flush()
    info["batches"] = batch_no
    return info


def payload_sha(prompt: str | None, completion: str | None, tool_io: str | None) -> str:
    h = hashlib.sha256()
    for part in (prompt, completion, tool_io):
        h.update(b"\x00" if part is None else b"\x01" + part.encode())
    return h.hexdigest()


def main() -> int:
    parser = argparse.ArgumentParser(description="Realistic agent-trace benchmark vs a DuckDB oracle")
    parser.add_argument("--spans", type=int, default=20_000)
    parser.add_argument("--seed", type=int, default=rd.DEFAULT_SEED)
    parser.add_argument("--profile", choices=sorted(rd.PROFILES), default="mixed", help="chat = history-heavy, tools = tool-output-heavy, mixed = both (default)")
    parser.add_argument("--bin", type=Path, default=Path(".cache/.bin/kura"))
    parser.add_argument("--iterations", type=int, default=3)
    parser.add_argument("--results", type=Path, default=None, help="Optional JSON output path")
    parser.add_argument("--duckdb-threads", type=int, default=0, help="Cap DuckDB threads (0 = DuckDB default)")
    parser.add_argument("--samples", type=int, default=5, help="Traces and threads sampled for load parity")
    args = parser.parse_args()

    def median_ms(fn: Callable[[], Any]) -> tuple[float, Any]:
        out = fn()  # warm-up
        times = []
        for _ in range(args.iterations):
            t0 = time.perf_counter()
            out = fn()
            times.append((time.perf_counter() - t0) * 1000.0)
        return statistics.median(times), out

    failures: list[str] = []
    gen = rd.RealisticGenerator(args.seed, args.profile)
    with tempfile.TemporaryDirectory() as td:
        data_dir, port, log_path = Path(td) / "kura_data", free_port(), Path(td) / "kura.stderr.log"
        base = f"http://127.0.0.1:{port}"
        proc = start_kura(args.bin, data_dir, port, log_path)
        try:
            t0 = time.perf_counter()
            info = ingest(base, gen, args.spans)
            ing_s = time.perf_counter() - t0
            t0 = time.perf_counter()
            post_json(f"{base}/v1/compact", timeout=600.0)
            cmp_s = time.perf_counter() - t0
            stats = b2.http_json(f"{base}/v1/stats")

            # Restart so reads start from disk, exactly like Bench v2.
            proc.terminate()
            proc.wait(timeout=30)
            proc = start_kura(args.bin, data_dir, port, log_path)

            con = duckdb.connect(":memory:")
            if args.duckdb_threads > 0:
                con.execute(f"PRAGMA threads={args.duckdb_threads}")
            con.execute(urllib.request.urlopen(f"{base}/v1/duckdb/view.sql?source=local", timeout=10).read().decode())

            raw, total = info["raw_bytes"], stats["total_object_bytes"]
            storage = {k: stats[k] for k in ("total_object_bytes", "parquet_bytes", "fts_bytes", "filter_bytes", "routes_bytes")}
            print(f"\n=== Bench realistic: {args.spans:,} spans | profile={args.profile} seed={args.seed} | ingest={ing_s:.1f}s ({info['batches']} batches) compact={cmp_s:.1f}s ===")
            print(
                f"Dataset: {len(info['thread_spans']):,} threads, {len(info['trace_spans']):,} traces, span types {info['span_types']}, "
                f"{info['image_blobs']} base64 blobs, largest span payload {info['max_payload_bytes'] / 1e6:.2f} MB"
            )
            print("Raw payload: {:.2f} MB (prompt={:.2f}, completion={:.2f}, tool_io_text={:.2f} MB + attributes JSON)".format(raw / 1e6, *(info["field_bytes"][f] / 1e6 for f in TEXT_COLS)))
            print(
                f"Storage ({stats['compacted_runs']} compacted runs): total={total / 1e6:.2f} MB (parquet={stats['parquet_bytes'] / 1e6:.2f}, "
                f"fts={stats['fts_bytes'] / 1e6:.2f}, filter={stats['filter_bytes'] / 1e6:.2f}, routes={stats['routes_bytes'] / 1e6:.2f} MB)"
            )
            print(f"Compression ratio: {raw / total:.2f}x raw payload / total stored ({raw / stats['parquet_bytes']:.2f}x vs parquet only); indexes add {(total - stats['parquet_bytes']) / raw * 100:.2f}% of raw")

            n_rows = con.execute("SELECT count(*) FROM kura_spans").fetchone()[0]
            if n_rows != args.spans:
                failures.append(f"row count: DuckDB sees {n_rows} spans, generator emitted {args.spans}")

            # Oracle sanity: the near-miss rows exist, and the 64-byte identifier limit is exercised.
            def cnt(where: str) -> int:
                return con.execute(f"SELECT count(*) FROM kura_spans WHERE {where}").fetchone()[0]

            sub = cnt(b2.sql_contains("tool_io_text", rd.NEEDLE_IDENT))
            naive = cnt(sql_naive_token("tool_io_text", rd.NEEDLE_IDENT))
            exact = cnt(sql_ident_token("tool_io_text", rd.NEEDLE_IDENT))
            print(
                f"Oracle check (`tool:{rd.NEEDLE_IDENT}`): substring={sub}, token-boundary={naive}, Kura rule (runs <= 64 bytes)={exact}. "
                f"{naive - exact} tool spans hold the identifier only inside a longer-than-64-byte URL and are not matched by design."
            )
            if args.spans >= 5_000 and not sub > naive > exact > 0:
                failures.append("oracle check: planted near-miss / long-run rows missing")

            print(
                f"\n{'Query':<52} | {'Hits':>6} | {'Kura cnt':>9} | {'Duck cnt':>9} | {'Kura top20':>10} | {'Duck top20':>10} | Parity"
                f"\n{'-' * 132}"
            )
            search_url = f"{base}/v1/search"
            results: list[dict[str, Any]] = []
            for label, kura_q, where in build_queries():
                count_sql = f"SELECT count(*) FROM kura_spans WHERE {where}"
                topk_sql = f"SELECT {b2.TOPK_COLS} FROM kura_spans WHERE {where} ORDER BY start_time_ms DESC, span_id ASC LIMIT 20"
                kura_count_ms, k_res = median_ms(lambda: b2.http_json(search_url, {"q": kura_q, "limit": 0, "count": "exact"}))
                duck_count_ms, duck_cnt = median_ms(lambda: con.execute(count_sql).fetchone()[0])
                kura_top_ms, k_hits = median_ms(lambda: b2.http_json(search_url, {"q": kura_q, "limit": 20, "count": "exact"}))
                duck_top_ms, duck_rows = median_ms(lambda: con.execute(topk_sql).fetchall())
                count_ok = bool(k_res["count_is_exact"]) and k_res["total_matches"] == duck_cnt == k_hits["total_matches"]
                kura_ids = [h["span_id"] for h in k_hits["hits"]]
                hits_ok = kura_ids == [r[0] for r in duck_rows]
                parity = "EXACT" if count_ok and hits_ok else f"MISMATCH (count {k_res['total_matches']}/{k_hits['total_matches']} vs {duck_cnt}; top20 equal={hits_ok})"
                print(f"{label:<52} | {duck_cnt:>6} | {kura_count_ms:>7.2f}ms | {duck_count_ms:>7.2f}ms | {kura_top_ms:>8.2f}ms | {duck_top_ms:>8.2f}ms | {parity}")
                if not (count_ok and hits_ok):
                    failures.append(f"search {kura_q!r}: {parity}")
                results.append({
                    "label": label, "q": kura_q, "hits": duck_cnt, "kura_count_ms": round(kura_count_ms, 3), "duckdb_count_ms": round(duck_count_ms, 3),
                    "kura_top20_ms": round(kura_top_ms, 3), "duckdb_top20_ms": round(duck_top_ms, 3), "count_parity": count_ok, "top20_parity": hits_ok,
                })

            # Trace load + thread reconstruct for the largest and a few seeded-random IDs.
            pick = random.Random(args.seed)
            loads: list[dict[str, Any]] = []
            print(f"\n{'Load':<52} | {'Spans':>6} | {'MB':>7} | {'Kura':>9} | {'DuckDB':>9} | Parity\n{'-' * 104}")
            for kind, counts, order in (("trace", info["trace_spans"], "start_time_ms, span_id"), ("thread", info["thread_spans"], "turn_index, start_time_ms, span_id")):
                ids = sorted(counts)
                biggest = max(ids, key=lambda i: (info["id_bytes"][i], i))
                others = [i for i in ids if i != biggest]
                for ident in [biggest] + pick.sample(others, min(args.samples - 1, len(others))):
                    kura_ms, k_spans = median_ms(lambda: get_ndjson(f"{base}/v1/{kind}s/{ident}"))
                    # Kura returns canonical (ULID) IDs; look the same rows up in DuckDB by them.
                    key = k_spans[0][f"{kind}_id"] if k_spans else ident
                    sql = f"SELECT span_id, prompt, completion, tool_io_text FROM kura_spans WHERE {kind}_id = ? ORDER BY {order}"
                    duck_ms, rows = median_ms(lambda: con.execute(sql, [key]).fetchall())
                    got = [(s["span_id"], payload_sha(s.get("prompt"), s.get("completion"), s.get("tool_io_text"))) for s in k_spans]
                    want = [(r[0], payload_sha(r[1], r[2], r[3])) for r in rows]
                    ok = got == want and len(got) == counts[ident]
                    mb = sum(len(x or "") for r in rows for x in r[1:]) / 1e6
                    label = f"{kind} {ident}" + (" (largest)" if ident == biggest else "")
                    print(f"{label:<52} | {len(got):>6} | {mb:>7.2f} | {kura_ms:>7.2f}ms | {duck_ms:>7.2f}ms | {'EXACT' if ok else 'MISMATCH'}")
                    if not ok:
                        failures.append(f"{kind} load {ident}: kura={len(got)} duckdb={len(want)} generated={counts[ident]} spans, payload/order equal={got == want}")
                    loads.append({"kind": kind, "id": ident, "spans": len(got), "payload_mb": round(mb, 3), "kura_ms": round(kura_ms, 3), "duckdb_ms": round(duck_ms, 3), "parity": ok})

            if args.results:
                args.results.parent.mkdir(parents=True, exist_ok=True)
                args.results.write_text(json.dumps({
                    "spans": args.spans, "seed": args.seed, "profile": args.profile, "iterations": args.iterations,
                    "threads": len(info["thread_spans"]), "traces": len(info["trace_spans"]), "span_types": info["span_types"],
                    "image_blobs": info["image_blobs"], "raw_payload_bytes": raw, "raw_field_bytes": info["field_bytes"],
                    "storage": storage, "compacted_runs": stats["compacted_runs"], "compression_ratio": round(raw / total, 3),
                    "oracle_check": {"substring": sub, "token_boundary": naive, "kura_rule": exact},
                    "queries": results, "loads": loads, "failures": failures,
                    "latency_note": "medians on the host that ran this; indicative only",
                }, indent=2))
        finally:
            proc.terminate()
            proc.wait(timeout=30)

    if failures:
        print(f"\nPARITY FAILURES ({len(failures)}):")
        for f in failures:
            print(f"  - {f}")
        return 1
    print(f"\nALL {len(results)} SEARCH QUERIES AND {len(loads)} TRACE/THREAD LOADS PASSED EXACT DUCKDB PARITY (latencies are indicative only).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
