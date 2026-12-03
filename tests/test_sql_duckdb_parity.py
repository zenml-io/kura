"""DuckDB parity for Kura's embedded SQL endpoint (`POST /v1/sql`, `--features sql`, issue #14).

One real Kura binary built with `--features sql` runs on a temporary `--data-dir`. The test
writes spans (including re-sent copies of the same span), annotations (including a label
overwritten twice), and promoted attributes over runs with different schemas, then erases one
trace with `POST /v1/admin/delete`. It then runs the same SQL through Kura and through stock
DuckDB 2.0.1 reading the same live `.krun` files (`GET /v1/duckdb/view.sql?source=local`) plus
`/v1/annotations.parquet`, and requires identical answers.

Set `KURA_SQL_BIN` to the binary (CI builds it); without it the test is skipped, and with it set
to a missing file the test fails. A default-build binary answers `501` and fails the test too.
"""

from __future__ import annotations

import math
import os
import socket
import subprocess
import tempfile
import time
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import duckdb
import httpx
import pytest

READ = "parity-read-0001"
ADMIN = "parity-admin-0002"
BASE_MS = 1_760_000_000_000
CROCKFORD = "0123456789ABCDEFGHJKMNPQRSTVWXYZ"


def sql_binary() -> Path:
    path = Path(os.environ["KURA_SQL_BIN"])
    # Set but wrong is a failure, never a skip: CI must not pass by skipping the parity check.
    assert path.is_file() and os.access(path, os.X_OK), f"KURA_SQL_BIN={path} is not an executable file"
    return path


pytestmark = pytest.mark.skipif("KURA_SQL_BIN" not in os.environ, reason="KURA_SQL_BIN (a `--features sql` Kura binary) not set")


def ulid(n: int) -> str:
    """26-character Crockford ULID text for the 128-bit integer `n`."""
    return "".join(CROCKFORD[(n >> (5 * i)) & 31] for i in reversed(range(26)))


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@contextmanager
def kura(data_dir: str, *extra: str) -> Generator[str]:
    binary = sql_binary()
    port = free_port()
    args = [str(binary), "--data-dir", data_dir, "--listen", f"127.0.0.1:{port}", "--read-token", READ,
            "--admin-token", ADMIN, "--auto-compact-wal-runs", "0", *extra]
    proc = subprocess.Popen(args, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    url = f"http://127.0.0.1:{port}"
    try:
        for _ in range(400):
            try:
                if httpx.get(f"{url}/v1/readyz", timeout=1).status_code == 200:
                    break
            except httpx.HTTPError:
                pass
            time.sleep(0.05)
        else:
            raise RuntimeError("Kura did not become ready")
        yield url
    finally:
        proc.terminate()
        proc.wait(timeout=20)


def post(url: str, path: str, body: Any, token: str = ADMIN) -> httpx.Response:
    resp = httpx.post(f"{url}{path}", json=body, headers={"Authorization": f"Bearer {token}"}, timeout=60)
    assert resp.status_code == 200, f"{path}: {resp.status_code} {resp.text}"
    return resp


AGENTS = ["planner", "retriever", "writer", "critic"]
STATUSES = ["ok", "ok", "ok", "error", "timeout", "OK"]


def make_span(trace: int, i: int, attrs: dict[str, Any], completion: str | None = None, status: str | None = None) -> dict[str, Any]:
    start = BASE_MS + trace * 10_000 + i * 37
    return {
        "trace_id": ulid(10_000 + trace),
        "span_id": ulid(1_000_000 + trace * 100 + i),
        "parent_span_id": None if i == 0 else ulid(1_000_000 + trace * 100),
        "thread_id": "" if trace % 9 == 8 else f"th-{trace % 5}",
        "turn_index": trace % 3,
        "agent": AGENTS[(trace + i) % len(AGENTS)],
        "name": f"step-{i % 3}",
        "span_type": ["llm", "tool", "retrieval"][i % 3],
        "status": status or STATUSES[(trace * 7 + i) % len(STATUSES)],
        "model": None if i % 4 == 3 else ["m-small", "m-large"][trace % 2],
        "provider": "p1",
        "tool_name": "search" if i % 3 == 1 else None,
        "start_time_ms": start,
        "end_time_ms": start + 20 + (trace * 13 + i * 7) % 900,
        "input_tokens": 10 + (trace * 31 + i) % 500,
        "output_tokens": 5 + (trace * 17 + i) % 300,
        "cost_usd": round(((trace * 13 + i * 5) % 97) / 97.0, 6),
        "prompt": f"prompt {trace}/{i}",
        "completion": completion or ("please process the refund" if (trace + i) % 6 == 0 else f"answer {trace}/{i}"),
        "attributes": attrs,
    }


def batch(spans: list[dict[str, Any]]) -> dict[str, Any]:
    return {"spans": spans}


def tie_spans() -> list[dict[str, Any]]:
    """Spans whose "first span" is decided only by `span_id`: trace 30's first two spans start at the
    same millisecond in different threads, and threads `th-tie` gets two traces whose first spans
    tie too. The larger span id is sent first, so insertion order would pick the wrong one."""
    def at(trace: int, span: int, start: int, thread: str, agent: str, status: str) -> dict[str, Any]:
        s = make_span(trace, 0, {})
        s.update(span_id=ulid(9_000_000 + span), parent_span_id=None, start_time_ms=start, end_time_ms=start + 5,
                 thread_id=thread, agent=agent, status=status)
        return s
    t0 = BASE_MS + 900_000
    return [
        at(30, 9, t0, "th-z", "writer", "error"),
        at(30, 1, t0, "th-y", "critic", "ok"),
        at(30, 5, t0 + 1, "th-x", "planner", "ok"),
        at(31, 8, t0 + 50, "th-tie", "late-id", "ok"),
        at(32, 2, t0 + 50, "th-tie", "early-id", "ok"),
    ]


def build_store(data_dir: str) -> tuple[str, str]:
    """Write the dataset across three server starts; return (victim trace id, annotated trace id)."""
    victim = ulid(10_000 + 3)
    # Start 1: no promoted attributes. Two WAL runs; the second re-sends 12 spans with new content.
    with kura(data_dir) as url:
        post(url, "/v1/ingest", batch([make_span(t, i, {"lat": t * 10 + i, "Customer": {"Tier": "gold" if t % 2 else "free"}})
                                       for t in range(0, 12) for i in range(6)]))
        time.sleep(0.01)
        post(url, "/v1/ingest", batch([make_span(t, i, {"lat": 0.5 + t}, completion=f"re-sent {t}/{i}", status="error")
                                       for t in range(0, 12, 3) for i in range(0, 6, 2)]))
    # Start 2: `lat` promoted as f64 (stored column in these runs only), plus one compaction of nothing.
    with kura(data_dir, "--promote-attr", "lat:f64,customer.tier:string") as url:
        post(url, "/v1/ingest", batch([make_span(t, i, {"LAT": t + i / 4, "customer.tier": "silver"}) for t in range(12, 20) for i in range(5)]))
        post(url, "/v1/ingest", batch([make_span(t, i, {"lat": "slow"}) for t in range(20, 22) for i in range(4)]))
    # Start 3: same promotion; annotations (latest wins) and the GDPR erasure of `victim`.
    with kura(data_dir, "--promote-attr", "lat:f64,customer.tier:string") as url:
        anns = []
        for t in range(0, 22, 2):
            anns.append({"trace_id": ulid(10_000 + t), "key": "helpfulness", "score": (t % 7) / 7, "source": "judge"})
        for label in ["first", "second", "final"]:
            anns.append({"trace_id": ulid(10_000 + 5), "key": "Triage", "label": label, "source": "Human"})
            post(url, "/v1/annotations", anns)
            anns = []
        post(url, "/v1/annotations", [{"thread_id": "th-1", "key": "frustrated", "label": "yes", "source": "judge"},
                                      {"trace_id": victim, "key": "helpfulness", "score": 0.1, "source": "judge"}])
        post(url, "/v1/admin/delete", {"trace_id": victim})
        post(url, "/v1/ingest", batch(tie_spans()))
    return victim, ulid(10_000 + 5)


def duckdb_conn(url: str, tmp: Path) -> duckdb.DuckDBPyConnection:
    headers = {"Authorization": f"Bearer {READ}"}
    view = httpx.get(f"{url}/v1/duckdb/view.sql", params={"source": "local"}, headers=headers, timeout=60)
    assert view.status_code == 200, view.text
    ann = httpx.get(f"{url}/v1/annotations.parquet", headers=headers, timeout=60)
    assert ann.status_code == 200
    ann_path = tmp / "annotations.parquet"
    ann_path.write_bytes(ann.content)
    con = duckdb.connect()
    con.execute(view.text)
    con.execute(f"CREATE OR REPLACE VIEW kura_annotations AS SELECT * FROM read_parquet('{ann_path}')")
    return con


def kura_sql(url: str, sql: str) -> tuple[list[str], list[list[Any]]]:
    rows: list[list[Any]] = []
    cursor = None
    while True:
        body: dict[str, Any] = {"sql": sql, "limit": 1000}
        if cursor:
            body["cursor"] = cursor
        page = post(url, "/v1/sql", body, token=READ).json()
        rows += page["rows"]
        cursor = page.get("next_cursor")
        if not cursor:
            return [c["name"] for c in page["columns"]], rows


def same(a: Any, b: Any) -> bool:
    if isinstance(a, bool) or isinstance(b, bool):
        return a == b
    if isinstance(a, (int, float)) and isinstance(b, (int, float)):
        if isinstance(a, float) or isinstance(b, float):
            return math.isclose(float(a), float(b), rel_tol=1e-9, abs_tol=1e-12)
        return a == b
    return a == b


def assert_parity(url: str, con: duckdb.DuckDBPyConnection, sql: str, duck_sql: str | None = None) -> list[list[Any]]:
    cols, got = kura_sql(url, sql)
    cur = con.execute(duck_sql or sql)
    want = [list(r) for r in cur.fetchall()]
    assert cols == [d[0] for d in cur.description], sql
    assert len(got) == len(want), f"{sql}: {len(got)} rows from Kura, {len(want)} from DuckDB"
    for g, w in zip(got, want, strict=True):
        assert len(g) == len(w) and all(same(x, y) for x, y in zip(g, w, strict=True)), f"{sql}:\nkura   {g}\nduckdb {w}"
    return got


# Same SQL text on both engines (DataFusion's DuckDB dialect accepts all of these).
QUERIES = [
    "SELECT count(*) AS n FROM kura_spans",
    "SELECT count(*) AS n, count(DISTINCT trace_id) AS traces, count(DISTINCT span_id) AS spans FROM kura_spans",
    "SELECT agent, model, count(*) AS n, sum(input_tokens) AS tin, sum(cost_usd) AS cost FROM kura_spans "
    "GROUP BY agent, model ORDER BY agent, model NULLS FIRST",
    "SELECT trace_id, span_id, status, completion, arrival_time_ms > 0 AS arrived FROM kura_spans ORDER BY trace_id, span_id",
    "SELECT s.agent, a.key, count(*) AS n, avg(a.score) AS avg_score FROM kura_spans s "
    "JOIN kura_annotations a ON a.trace_id = s.trace_id GROUP BY s.agent, a.key ORDER BY s.agent, a.key",
    "SELECT * FROM kura_traces ORDER BY trace_id",
    "SELECT * FROM kura_threads ORDER BY thread_id",
    "SELECT * FROM kura_annotations ORDER BY id",
    "SELECT trace_id, count(*) AS n FROM kura_spans WHERE completion LIKE '%refund%' GROUP BY trace_id ORDER BY trace_id",
    "SELECT trace_id, span_id, row_number() OVER (PARTITION BY trace_id ORDER BY start_time_ms, span_id) AS rn "
    "FROM kura_spans ORDER BY trace_id, rn",
    "SELECT CASE WHEN cost_usd > 0.5 THEN 'high' ELSE 'low' END AS bucket, count(*) AS n, max(end_time_ms - start_time_ms) AS longest "
    "FROM kura_spans GROUP BY bucket HAVING count(*) > 0 ORDER BY bucket",
    "SELECT t.root_agent, count(*) AS traces, sum(t.total_cost_usd) AS cost FROM kura_traces t "
    "LEFT JOIN kura_annotations a ON a.trace_id = t.trace_id AND a.key = 'helpfulness' "
    "WHERE a.score IS NULL OR a.score < 0.5 GROUP BY t.root_agent ORDER BY t.root_agent",
    'SELECT span_id, "attr.lat", "attr.customer.tier" FROM kura_spans ORDER BY span_id',
    'SELECT "attr.customer.tier" AS tier, count(*) AS n, sum("attr.lat") AS lat FROM kura_spans GROUP BY tier ORDER BY tier NULLS FIRST',
]


def test_sql_endpoint_matches_duckdb_on_the_same_live_runs() -> None:
    with tempfile.TemporaryDirectory() as data_dir, tempfile.TemporaryDirectory() as tmp:
        victim, triaged = build_store(data_dir)
        with kura(data_dir, "--promote-attr", "lat:f64,customer.tier:string") as url:
            con = duckdb_conn(url, Path(tmp))
            for sql in QUERIES:
                assert_parity(url, con, sql)
            # Span dedup: 72 + 40 + 8 stored originals minus the erased trace's 6, plus the 5 tie spans;
            # re-sent copies count once.
            assert kura_sql(url, "SELECT count(*) FROM kura_spans")[1] == [[119]]
            # Ties on start_time_ms (and a trace across threads) break by span_id in both engines.
            ties = assert_parity(url, con, "SELECT trace_id, thread_id, root_agent, root_status FROM kura_traces "
                                 f"WHERE trace_id IN ('{ulid(10_030)}', '{ulid(10_031)}', '{ulid(10_032)}') ORDER BY trace_id")
            assert ties == [[ulid(10_030), "th-y", "critic", "ok"], [ulid(10_031), "th-tie", "late-id", "ok"],
                            [ulid(10_032), "th-tie", "early-id", "ok"]]
            assert assert_parity(url, con, "SELECT agent, trace_count FROM kura_threads WHERE thread_id = 'th-tie'") == [["early-id", 2]]
            resent = assert_parity(url, con, "SELECT completion FROM kura_spans WHERE completion LIKE 're-sent %' ORDER BY completion")
            assert len(resent) == 9  # 4 traces x 3 spans re-sent, minus the erased trace's 3
            # Latest-wins annotations.
            assert kura_sql(url, f"SELECT label FROM kura_annotations WHERE trace_id = '{triaged}' AND lower(key) = 'triage'")[1] == [["final"]]
            # GDPR: the erased trace is gone from every table, in both engines.
            for table in ["kura_spans", "kura_traces", "kura_annotations"]:
                rows = assert_parity(url, con, f"SELECT count(*) AS n FROM {table} WHERE trace_id = '{victim}'")
                assert rows == [[0]], table
            # Arbitrary SQL can never become a write or a file read.
            for bad in ["DROP TABLE kura_spans", f"SELECT * FROM '{data_dir}/CURRENT'", "SELECT 1; SELECT 2"]:
                resp = httpx.post(f"{url}/v1/sql", json={"sql": bad}, headers={"Authorization": f"Bearer {READ}"}, timeout=30)
                assert resp.status_code == 400, (bad, resp.text)
            assert kura_sql(url, "SELECT count(*) FROM kura_spans")[1] == [[119]]
