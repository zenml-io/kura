#!/usr/bin/env python3
"""A/B regression gate: run Bench v2 and Phase 1 local with two Kura binaries on this machine.

Both binaries are measured on the same machine in alternating rounds, so the comparison does not
depend on how fast the machine is. The gate fails when the new binary

- stores more than `--max-storage-pct` (default 5%) more bytes on either dataset, or
- is more than `--max-latency-pct` (default 15%) slower on any query, and by more than
  `--latency-floor-ms` (default 2 ms; sub-millisecond queries jitter by more than 15%), or
- loses exact DuckDB parity (the benchmark scripts assert it and exit non-zero).

Latency per query is the best median across rounds, which is robust to a noisy neighbour.

    uv run scripts/bench_regression.py --base-bin base/kura --new-bin .cache/.bin/kura \\
        --dataset-dir .data/medium --summary summary.md
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SUBPROCESS_TIMEOUT_SECS = 600


def bench_env() -> dict[str, str]:
    """Keep logging symmetric across pre- and post-#28 binaries (`kura::access=off`)."""
    env = dict(os.environ)
    env.setdefault("RUST_LOG", "warn,kura::access=off")
    return env


def run_once(
    bin_path: Path,
    dataset_dir: Path,
    spans: int,
    out_dir: Path,
    tag: str = "run",
) -> tuple[dict[str, float], dict[str, tuple[int, list[str]]]]:
    """Run both benchmarks with one binary; return `(metrics, phase1_parity)`."""
    v2, p1 = out_dir / f"v2_{tag}.json", out_dir / f"p1_{tag}.json"
    env = bench_env()
    for cmd in (
        ["scripts/bench_complex_search.py", "--spans", str(spans), "--bin", str(bin_path), "--results", str(v2)],
        ["scripts/bench_phase1_local.py", "--dataset-dir", str(dataset_dir), "--bin", str(bin_path), "--results", str(p1)],
    ):
        res = subprocess.run(
            ["uv", "run", *cmd],
            cwd=ROOT,
            env=env,
            capture_output=True,
            text=True,
            timeout=SUBPROCESS_TIMEOUT_SECS,
        )
        if res.returncode != 0:
            sys.stderr.write(res.stdout[-4000:])
            sys.stderr.write(res.stderr[-4000:])
            raise subprocess.CalledProcessError(res.returncode, res.args)
    v2_data, p1_data = json.loads(v2.read_text()), json.loads(p1.read_text())
    return flatten(v2_data, p1_data), phase1_answers(p1_data)


def phase1_answers(p1: dict) -> dict[str, tuple[int, list[str]]]:
    """Extract `{keyword: (matches, newest_hit_ids)}` so base and new binaries must agree."""
    return {
        str(q["keyword"]): (int(q["matches"]), list(q["newest_hit_ids"]))
        for q in p1["queries"]
    }


def check_phase1_parity(
    base: dict[str, tuple[int, list[str]]],
    new: dict[str, tuple[int, list[str]]],
) -> list[str]:
    """Return human-readable mismatch descriptions (empty list means exact parity)."""
    mismatches: list[str] = []
    for kw in sorted(set(base) | set(new)):
        b, n = base.get(kw), new.get(kw)
        if b != n:
            mismatches.append(f"phase1/{kw}: base={b!r} vs new={n!r}")
    return mismatches


def flatten(v2: dict, p1: dict) -> dict[str, float]:
    m: dict[str, float] = {
        "storage_bytes/bench_v2": float(v2["storage"]["total_object_bytes"]),
        "storage_bytes/phase1": float(p1["total_mb"]) * 1024 * 1024,
    }
    for q in v2["queries"]:
        m[f"ms/bench_v2/count/{q['label']}"] = float(q["kura_count_ms"])
        m[f"ms/bench_v2/top20/{q['label']}"] = float(q["kura_top20_ms"])
    for q in p1["queries"]:
        m[f"ms/phase1/count/{q['keyword']}"] = float(q["count_ms"])
        m[f"ms/phase1/top20/{q['keyword']}"] = float(q["count_top20_ms"])
    return m


def best(rounds: list[dict[str, float]]) -> dict[str, float]:
    return {k: min(r[k] for r in rounds) for k in rounds[0]}


def compare(
    base: dict[str, float],
    new: dict[str, float],
    max_storage_pct: float,
    max_latency_pct: float,
    latency_floor_ms: float,
) -> list[dict]:
    """One row per metric with `pct` change and `regressed`. A metric missing on one side fails."""
    rows = []
    for name in sorted(set(base) | set(new)):
        b, n = base.get(name), new.get(name)
        if b is None or n is None:
            rows.append({"metric": name, "base": b, "new": n, "pct": None, "regressed": True})
            continue
        pct = (n - b) / b * 100.0 if b > 0 else (0.0 if n == 0 else float("inf"))
        if name.startswith("storage_bytes/"):
            regressed = pct > max_storage_pct
        else:
            regressed = pct > max_latency_pct and (n - b) > latency_floor_ms
        rows.append({"metric": name, "base": b, "new": n, "pct": pct, "regressed": regressed})
    return rows


def render(rows: list[dict]) -> str:
    def fmt(name: str, v: float | None) -> str:
        if v is None:
            return "missing"
        return f"{v / 1e6:.3f} MB" if name.startswith("storage_bytes/") else f"{v:.2f} ms"

    lines = ["| metric | base | new | change | |", "|---|---:|---:|---:|---|"]
    for r in rows:
        pct = "n/a" if r["pct"] is None else f"{r['pct']:+.1f}%"
        flag = "REGRESSION" if r["regressed"] else ""
        lines.append(f"| {r['metric']} | {fmt(r['metric'], r['base'])} | {fmt(r['metric'], r['new'])} | {pct} | {flag} |")
    return "\n".join(lines)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--base-bin", type=Path, required=True)
    ap.add_argument("--new-bin", type=Path, required=True)
    ap.add_argument("--dataset-dir", type=Path, default=Path(".data/medium"))
    ap.add_argument("--spans", type=int, default=20_000, help="Bench v2 span count")
    ap.add_argument("--rounds", type=int, default=3)
    ap.add_argument("--max-storage-pct", type=float, default=5.0)
    ap.add_argument("--max-latency-pct", type=float, default=15.0)
    ap.add_argument("--latency-floor-ms", type=float, default=2.0)
    ap.add_argument("--summary", type=Path, default=None, help="Append the Markdown table to this file")
    args = ap.parse_args()
    if args.rounds < 1:
        ap.error("--rounds must be >= 1")

    runs: dict[str, list[dict[str, float]]] = {"base": [], "new": []}
    parity: dict[str, dict[str, tuple[int, list[str]]]] = {}
    parity_errors: list[str] = []
    bins = {"base": args.base_bin.resolve(), "new": args.new_bin.resolve()}
    with tempfile.TemporaryDirectory(prefix="kura-regress-") as tmp:
        for i in range(args.rounds):
            for side in ("base", "new"):
                print(f"round {i + 1}/{args.rounds}: {side}", flush=True)
                metrics, answers = run_once(
                    bins[side], args.dataset_dir.resolve(), args.spans, Path(tmp), tag=f"r{i + 1}_{side}"
                )
                runs[side].append(metrics)
                if side not in parity:
                    parity[side] = answers
                else:
                    parity_errors.extend(check_phase1_parity(parity[side], answers))
    parity_errors.extend(check_phase1_parity(parity["base"], parity["new"]))

    rows = compare(best(runs["base"]), best(runs["new"]), args.max_storage_pct, args.max_latency_pct, args.latency_floor_ms)
    table = render(rows)
    failed = [r["metric"] for r in rows if r["regressed"]]
    reasons: list[str] = []
    if failed:
        reasons.append(f"{len(failed)} regression(s): {', '.join(failed)}")
    if parity_errors:
        reasons.append(f"{len(parity_errors)} Phase 1 parity mismatch(es): {'; '.join(parity_errors)}")
    verdict = f"FAILED: {' | '.join(reasons)}" if reasons else "OK: no regression"
    print(table + "\n\n" + verdict)
    if args.summary:
        with args.summary.open("a", encoding="utf-8") as f:
            f.write(f"## Kura benchmark regression gate\n\n{table}\n\n{verdict}\n")
    return 1 if reasons else 0


if __name__ == "__main__":
    sys.exit(main())
