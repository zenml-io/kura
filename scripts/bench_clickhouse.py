#!/usr/bin/env python3
# /// script
# requires-python = ">=3.11"
# dependencies = ["duckdb>=1.4.0", "chdb>=4.0", "chdb-core>=26.2"]
# ///
"""Bench v2 + ClickHouse: Kura vs ClickHouse (full-text `text` index) vs DuckDB on the same spans.

Generates the exact Bench v2 dataset (same seed and generator as `bench_complex_search.py`),
ingests it into a local `kura --data-dir`, then loads the *same* rows (read from Kura's own
footer-last `.krun` Parquet files) into an embedded ClickHouse (`chdb`, ClickHouse 26.x) MergeTree
table with GA `text` (inverted) indexes on lowercased `prompt`, `completion`, and `tool_io_text`.

Every engine answers the 8 Bench v2 queries; ClickHouse and Kura must match the DuckDB truth
oracle exactly on counts and on the newest-20 hit IDs/order. ClickHouse queries are written the
way a ClickHouse user would for speed: `hasAllTokens(...)` lets the text index prune granules,
then an exact `match(...)` / `position(...)` predicate (the same token-boundary regex / substring
as the DuckDB oracle) verifies rows. `*infix*` has no index help (plain `LIKE`).

All engines run on the same machine; DuckDB and ClickHouse run in-process, Kura over local HTTP.

    uv run scripts/bench_clickhouse.py --spans 20000 [--bin .cache/.bin/kura] [--results out.json]
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import random
import shutil
import statistics
import subprocess
import tempfile
import time
import urllib.request
from pathlib import Path
from typing import Any, Callable

import duckdb
from chdb import session as chdb_session

HERE = Path(__file__).resolve().parent
_spec = importlib.util.spec_from_file_location("bench_v2", HERE / "bench_complex_search.py")
b2 = importlib.util.module_from_spec(_spec)
assert _spec.loader is not None
_spec.loader.exec_module(b2)

TEXT_COLS = ("prompt", "completion", "tool_io_text")


def ch_l(col: str) -> str:
    """The exact expression each ClickHouse text index is built on (queries must reuse it)."""
    return f"lower(ifNull({col}, ''))"


def ch_tokens(col: str, *tokens: str) -> str:
    arr = ", ".join(f"'{t}'" for t in tokens)
    return f"hasAllTokens({ch_l(col)}, [{arr}])"


def ch_regex(col: str, pattern: str) -> str:
    # Same RE2 pattern as the DuckDB oracle (ClickHouse `match` is RE2 too).
    return f"match({ch_l(col)}, '{pattern}')"


def ch_contains(col: str, needle: str) -> str:
    return f"position({ch_l(col)}, '{needle.lower()}') > 0"


def ch_ident_token(col: str, ident: str) -> str:
    parts = [p for p in ident.lower().replace(".", "_").replace("-", "_").split("_") if p]
    pattern = b2._LEFT_EDGE + b2.re.escape(ident.lower()) + b2._RIGHT_EDGE
    return f"({ch_tokens(col, *parts)} AND {ch_regex(col, pattern)})"


def ch_ident_prefix(col: str, prefix: str) -> str:
    # Only the complete leading token can be required from the index (`rate` for `rate_limit*`).
    first = prefix.lower().replace("-", "_").replace(".", "_").split("_")[0]
    pattern = b2._LEFT_EDGE + b2.re.escape(prefix.lower())
    return f"({ch_tokens(col, first)} AND {ch_regex(col, pattern)})"


def ch_phrase(col: str, phrase: str) -> str:
    words = [w for w in "".join(c if c.isalnum() else " " for c in phrase.lower()).split() if w]
    return f"({ch_tokens(col, *words)} AND {ch_contains(col, phrase)})"


def ch_infix_any(needle: str) -> str:
    return "(" + " OR ".join(f"{ch_l(c)} LIKE '%{needle}%'" for c in TEXT_COLS) + ")"


def build_queries(cutoff_24h: int) -> list[tuple[str, str, str, str]]:
    """(label, kura_q, duckdb_where, clickhouse_where)."""
    tier_duck = "json_extract_string(attributes_json, '$.customer.tier') = 'enterprise'"
    tier_ch = "JSONExtractString(attributes_json, 'customer', 'tier') = 'enterprise'"
    refusal_duck = b2.sql_contains("completion", "I cannot help with that")
    refusal_ch = ch_phrase("completion", "I cannot help with that")
    rl_prefix_duck = b2.sql_ident_prefix("tool_io_text", "rate_limit")
    rl_prefix_ch = ch_ident_prefix("tool_io_text", "rate_limit")
    wd_duck = b2.sql_any_text(b2.sql_contains, "watchdog")
    wd_ch = ch_infix_any("watchdog")
    return [
        (
            "Scoped refusal phrase",
            'completion:"I cannot help with that"',
            refusal_duck,
            refusal_ch,
        ),
        (
            "Exact error identifier",
            "tool:rate_limit_exceeded",
            b2.sql_ident_token("tool_io_text", "rate_limit_exceeded"),
            ch_ident_token("tool_io_text", "rate_limit_exceeded"),
        ),
        ("Prefix wildcard (rate_limit*)", "tool:rate_limit*", rl_prefix_duck, rl_prefix_ch),
        ("Infix wildcard (*watchdog*)", "*watchdog*", wd_duck, wd_ch),
        (
            "Boolean combo (phrase + tier + >24h)",
            f'completion:"I cannot help with that" AND attr.customer.tier:enterprise AND start:>{cutoff_24h}',
            f"{refusal_duck} AND {tier_duck} AND start_time_ms > {cutoff_24h}",
            f"{refusal_ch} AND {tier_ch} AND start_time_ms > {cutoff_24h}",
        ),
        (
            "Metadata + range + JSON",
            "model:claude-opus-4-6 AND attr.env:prod AND duration:>30s",
            "model = 'claude-opus-4-6' AND json_extract_string(attributes_json, '$.env') = 'prod' AND (end_time_ms - start_time_ms) > 30000",
            "model = 'claude-opus-4-6' AND JSONExtractString(attributes_json, 'env') = 'prod' AND (end_time_ms - start_time_ms) > 30000",
        ),
        (
            "Boolean OR + NOT",
            "(tool:rate_limit* OR *watchdog*) AND NOT status:ok",
            f"({rl_prefix_duck} OR {wd_duck}) AND status != 'ok'",
            f"({rl_prefix_ch} OR {wd_ch}) AND status != 'ok'",
        ),
        (
            "NOT phrase + agent + tier",
            'agent:support-triage AND attr.customer.tier:enterprise AND NOT completion:"I cannot help with that"',
            f"agent = 'support-triage' AND {tier_duck} AND NOT {refusal_duck}",
            f"agent = 'support-triage' AND {tier_ch} AND NOT {refusal_ch}",
        ),
    ]


def median_ms(fn: Callable[[], Any], iterations: int) -> tuple[float, Any]:
    fn()  # warm-up
    times, out = [], None
    for _ in range(iterations):
        t0 = time.perf_counter()
        out = fn()
        times.append((time.perf_counter() - t0) * 1000.0)
    return statistics.median(times), out


def dir_bytes(path: Path) -> int:
    return sum(p.stat().st_size for p in path.rglob("*") if p.is_file())


def main() -> None:
    parser = argparse.ArgumentParser(description="Bench v2 + ClickHouse text-index baseline")
    parser.add_argument("--spans", type=int, default=20_000)
    parser.add_argument("--batch-size", type=int, default=2_000)
    parser.add_argument("--bin", type=Path, default=Path(".cache/.bin/kura"))
    parser.add_argument("--iterations", type=int, default=5)
    parser.add_argument("--index-granularity", type=int, default=1024)
    parser.add_argument("--results", type=Path, default=None)
    args = parser.parse_args()

    rng = random.Random(20261202)
    vocab = b2.build_realistic_vocab(rng, size=45_000)
    now_ms = int(time.time() * 1000)
    cutoff_24h = now_ms - 24 * 3_600_000

    with tempfile.TemporaryDirectory() as td:
        data_dir = Path(td) / "kura_data"
        ch_dir = Path(td) / "chdb"
        port = 18117
        proc = subprocess.Popen(
            [str(args.bin), "--data-dir", str(data_dir), "--listen", f"127.0.0.1:{port}",
             "--auto-compact-wal-runs", "0"],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )
        try:
            b2.wait_ready(port, proc)
            for start in range(0, args.spans, args.batch_size):
                batch = b2.generate_batch(rng, vocab, start, min(args.batch_size, args.spans - start), now_ms)
                b2.http_json(f"http://127.0.0.1:{port}/v1/ingest", {"batch_id": f"v2-{start}", "spans": batch})
            b2.http_json(f"http://127.0.0.1:{port}/v1/compact", method="POST")
            stats = b2.http_json(f"http://127.0.0.1:{port}/v1/stats")
            duck_sql = urllib.request.urlopen(
                f"http://127.0.0.1:{port}/v1/duckdb/view.sql?source=local", timeout=5
            ).read().decode()
            con = duckdb.connect(":memory:")
            con.execute(duck_sql)
            # The view SQL lists the live .krun paths; reuse them for ClickHouse.
            krun_files = [line.strip().strip(",").strip("'") for line in duck_sql.splitlines()
                          if line.strip().startswith("'") and ".krun" in line]
            assert krun_files, "no live .krun files found in view SQL"

            # --- ClickHouse (embedded chdb) ----------------------------------------------------
            ch = chdb_session.Session(str(ch_dir))
            src = " UNION ALL ".join(f"SELECT * FROM file('{f}', Parquet)" for f in krun_files)
            t_load = time.perf_counter()
            ch.query("DROP TABLE IF EXISTS spans")
            ch.query(
                "CREATE TABLE spans ENGINE = MergeTree ORDER BY (start_time_ms, span_id) "
                f"SETTINGS index_granularity = {args.index_granularity} EMPTY AS {src}"
            )
            for col in TEXT_COLS:
                ch.query(
                    f"ALTER TABLE spans ADD INDEX idx_{col} {ch_l(col)} "
                    "TYPE text(tokenizer = splitByNonAlpha) GRANULARITY 1"
                )
            ch.query(f"INSERT INTO spans {src}")
            ch.query("OPTIMIZE TABLE spans FINAL")
            ch_load_s = time.perf_counter() - t_load
            ch_rows = int(ch.query("SELECT count() FROM spans", "CSV").bytes().decode().strip())
            assert ch_rows == args.spans, f"ClickHouse loaded {ch_rows} rows"
            ch_parts = ch.query(
                "SELECT sum(data_compressed_bytes), sum(secondary_indices_compressed_bytes), "
                "sum(bytes_on_disk) FROM system.parts WHERE table = 'spans' AND active",
                "CSV",
            ).bytes().decode().strip().split(",")
            ch_data_mb, ch_idx_mb, ch_disk_mb = (int(x) / 1e6 for x in ch_parts)

            def ch_rows_of(sql: str) -> list[list[Any]]:
                out = ch.query(sql, "JSONCompact").bytes()
                return json.loads(out)["data"]

            print(
                f"\n=== Bench v2 + ClickHouse {ch.query('SELECT version()', 'CSV').bytes().decode().strip()} "
                f"| {args.spans:,} spans ==="
            )
            print(
                f"Storage: Kura {stats['total_object_bytes'] / 1e6:.2f} MB "
                f"(parquet {stats['parquet_bytes'] / 1e6:.2f} + sidecars) | "
                f"ClickHouse {ch_disk_mb:.2f} MB on disk (data {ch_data_mb:.2f} + text indexes {ch_idx_mb:.2f}), "
                f"load+index {ch_load_s:.1f}s"
            )

            # Restart Kura so its caches warm from disk like the other engines.
            proc.terminate()
            proc.wait(timeout=5)
            proc = subprocess.Popen(
                [str(args.bin), "--data-dir", str(data_dir), "--listen", f"127.0.0.1:{port}",
                 "--auto-compact-wal-runs", "0"],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            )
            b2.wait_ready(port, proc)

            print(
                f"\n{'Query':<38} | {'Hits':>5} | {'Kura cnt':>9} | {'CH cnt':>9} | {'Duck cnt':>9} | "
                f"{'Kura top20':>10} | {'CH top20':>9} | {'Duck top20':>10} | Parity"
            )
            print("-" * 136)
            url = f"http://127.0.0.1:{port}/v1/search"
            results = []
            for label, kura_q, duck_where, ch_where in build_queries(cutoff_24h):
                order = "ORDER BY start_time_ms DESC, span_id ASC LIMIT 20"
                duck_cnt_ms, duck_cnt = median_ms(
                    lambda: con.execute(f"SELECT count(*) FROM kura_spans WHERE {duck_where}").fetchone()[0],
                    args.iterations,
                )
                duck_top_ms, duck_top = median_ms(
                    lambda: con.execute(
                        f"SELECT {b2.TOPK_COLS} FROM kura_spans WHERE {duck_where} {order}"
                    ).fetchall(),
                    args.iterations,
                )
                ch_cnt_ms, ch_cnt = median_ms(
                    lambda: ch_rows_of(f"SELECT count() FROM spans WHERE {ch_where}")[0][0], args.iterations
                )
                ch_top_ms, ch_top = median_ms(
                    lambda: ch_rows_of(f"SELECT {b2.TOPK_COLS} FROM spans WHERE {ch_where} {order}"),
                    args.iterations,
                )
                k_cnt_ms, k_cnt = median_ms(
                    lambda: b2.http_json(url, {"q": kura_q, "limit": 0, "count": "exact"}), args.iterations
                )
                k_top_ms, k_top = median_ms(
                    lambda: b2.http_json(url, {"q": kura_q, "limit": 20, "count": "exact"}), args.iterations
                )
                duck_ids = [r[0] for r in duck_top]
                ch_ids = [r[0] for r in ch_top]
                k_ids = [h["span_id"] for h in k_top["hits"]]
                ok = (
                    int(ch_cnt) == duck_cnt == k_cnt["total_matches"] == k_top["total_matches"]
                    and ch_ids == duck_ids == k_ids
                )
                parity = "EXACT" if ok else (
                    f"MISMATCH (kura {k_cnt['total_matches']}, ch {ch_cnt}, duck {duck_cnt}; "
                    f"ids kura={k_ids == duck_ids} ch={ch_ids == duck_ids})"
                )
                print(
                    f"{label:<38} | {duck_cnt:>5} | {k_cnt_ms:>7.2f}ms | {ch_cnt_ms:>7.2f}ms | "
                    f"{duck_cnt_ms:>7.2f}ms | {k_top_ms:>8.2f}ms | {ch_top_ms:>7.2f}ms | "
                    f"{duck_top_ms:>8.2f}ms | {parity}"
                )
                results.append({
                    "label": label, "hits": duck_cnt,
                    "kura_count_ms": round(k_cnt_ms, 3), "clickhouse_count_ms": round(ch_cnt_ms, 3),
                    "duckdb_count_ms": round(duck_cnt_ms, 3), "kura_top20_ms": round(k_top_ms, 3),
                    "clickhouse_top20_ms": round(ch_top_ms, 3), "duckdb_top20_ms": round(duck_top_ms, 3),
                    "parity": ok,
                })
                assert ok, f"{label}: {parity}"
            if args.results:
                args.results.parent.mkdir(parents=True, exist_ok=True)
                args.results.write_text(json.dumps({
                    "spans": args.spans,
                    "storage_mb": {
                        "kura_total": round(stats["total_object_bytes"] / 1e6, 2),
                        "clickhouse_on_disk": round(ch_disk_mb, 2),
                        "clickhouse_text_indexes": round(ch_idx_mb, 2),
                    },
                    "queries": results,
                }, indent=2))
            print("\nALL QUERIES: Kura, ClickHouse and DuckDB agree exactly (counts + newest-20 IDs/order).")
            ch.close()
        finally:
            proc.terminate()
            proc.wait(timeout=5)
            shutil.rmtree(ch_dir, ignore_errors=True)


if __name__ == "__main__":
    main()
