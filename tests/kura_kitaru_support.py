"""Shared helpers for the Kura -> Kitaru importer tests.

- `load_importer()` imports `examples/kura_kitaru_importer.py` the way a Kitaru worker does.
- `canonical_batch()` / `otlp_batch()` are the spans behind `tests/fixtures/kura_export.jsonl`.
- `RealKura` runs the Kura binary on a temporary `--data-dir` with read/admin tokens.
- `MockKura` is a small threaded HTTP server that speaks the export/changes/threads/annotations API.

Regenerate the fixture from a real Kura binary with:

    uv run --extra dev python tests/kura_kitaru_support.py [path/to/kura]
"""

from __future__ import annotations

import importlib.util
import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import ModuleType
from typing import Any
from urllib.parse import parse_qs, unquote, urlparse

import httpx

ROOT = Path(__file__).resolve().parent.parent
SCRIPT = ROOT / "examples" / "kura_kitaru_importer.py"
FIXTURE = ROOT / "tests" / "fixtures" / "kura_export.jsonl"
READ_TOKEN = "test-read-token"
ADMIN_TOKEN = "test-admin-token"
ANNOTATE_TOKEN = "test-annotate-token"
RULES_TOKEN = "test-rules-token"
THREAD_A, THREAD_B = "thread-trip-001", "thread-misc-002"
BASE_MS = 1_764_770_000_000


def load_importer() -> ModuleType:
    spec = importlib.util.spec_from_file_location("kura_kitaru_importer", SCRIPT)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def ulid(kind: int, n: int) -> str:
    """A valid, readable ULID: `01JF` + kind + zeros + counter (digits only)."""
    return f"01JF{kind:02d}{'0' * 16}{n:04d}"


def fixture_bytes() -> bytes:
    return FIXTURE.read_bytes()


def fixture_rows() -> list[dict[str, Any]]:
    return [json.loads(line) for line in FIXTURE.read_text().splitlines() if line.strip()]


def to_jsonl(rows: list[dict[str, Any]]) -> bytes:
    # Unescaped non-ASCII, as Kura's serde_json writes it (U+2028 stays a raw character).
    return ("\n".join(json.dumps(r, ensure_ascii=False) for r in rows) + "\n").encode()


# ------------------------------------------------------------------- source spans

T1, T3 = ulid(10, 1), ulid(10, 3)
MISSING_PARENT = ulid(99, 1)
T2_HEX = "0f" * 15 + "a2"


def _span(trace: str, n: int, parent: int | None, **fields: Any) -> dict[str, Any]:
    span = {"trace_id": trace, "span_id": ulid(20 + int(trace[-1]), n),
            "parent_span_id": ulid(20 + int(trace[-1]), parent) if parent else None,
            "turn_index": 0, "status": "ok", "input_tokens": 0, "output_tokens": 0, "cost_usd": 0.0}
    span.update(fields)
    return span


def canonical_batch() -> dict[str, Any]:
    """Thread A turn 0 (nested sub-agent) and thread B (unknown values, missing parent)."""
    a = {"thread_id": THREAD_A, "agent": "planner"}
    b = {"thread_id": THREAD_B, "agent": "summarizer"}
    spans = [
        _span(T1, 1, None, **a, name="agent.run", span_type="agent", start_time_ms=BASE_MS,
              end_time_ms=BASE_MS + 9000, arrival_time_ms=BASE_MS + 9100,
              prompt="Plan a 3-day trip to Delft.", completion="Day 1: canals. Day 2: museums. Day 3: markets.",
              attributes={"service.name": "trip-agent", "deployment.environment": "test"}),
        _span(T1, 2, 1, **a, name="chat", span_type="llm", model="example-model-1", provider="example-provider",
              start_time_ms=BASE_MS + 100, end_time_ms=BASE_MS + 2100, arrival_time_ms=BASE_MS + 9100,
              input_tokens=1200, output_tokens=300, cost_usd=0.0042,
              prompt="system: You plan trips.\nuser: Plan a 3-day trip to Delft.",
              completion="I will search hotels, then ask the researcher.",
              attributes={"gen_ai.operation.name": "chat", "gen_ai.request.temperature": 0.2}),
        _span(T1, 3, 1, **a, name="execute_tool search_hotels", span_type="tool", tool_name="search_hotels",
              start_time_ms=BASE_MS + 2200, end_time_ms=BASE_MS + 2900, arrival_time_ms=BASE_MS + 9100,
              tool_io_text='args: {"city": "Delft"}\nresult: [{"name": "Canal View", "price": 120}]',
              attributes={"gen_ai.operation.name": "execute_tool"}),
        _span(T1, 4, 1, thread_id=THREAD_A, agent="researcher", name="agent.handoff", span_type="agent",
              start_time_ms=BASE_MS + 3000, end_time_ms=BASE_MS + 8000, arrival_time_ms=BASE_MS + 9100,
              prompt="Find three museums in Delft.", completion="Prinsenhof, Vermeer Centre, Royal Delft."),
        _span(T1, 5, 4, thread_id=THREAD_A, agent="researcher", name="chat", span_type="llm",
              model="example-model-2", provider="example-provider", start_time_ms=BASE_MS + 3100,
              end_time_ms=BASE_MS + 7900, arrival_time_ms=BASE_MS + 9100, input_tokens=400, output_tokens=90,
              cost_usd=0.0011, prompt="Find three museums in Delft.",
              completion="Prinsenhof, Vermeer Centre, Royal Delft."),
        _span(T3, 1, None, **b, name="agent.run", span_type="agent", start_time_ms=BASE_MS + 60_000,
              end_time_ms=BASE_MS + 64_000, arrival_time_ms=BASE_MS + 64_100,
              prompt="Summarise the attached report.", completion="The report covers three findings."),
        _span(T3, 2, 1, **b, name="retrieve chunks", span_type="retriever", status="cancelled",
              start_time_ms=BASE_MS + 60_100, end_time_ms=BASE_MS + 60_400, arrival_time_ms=BASE_MS + 64_100,
              attributes={"retrieval.top_k": 5}),
        {**_span(T3, 3, None, **b, name="late eval", span_type="evaluator", start_time_ms=BASE_MS + 63_000,
                 end_time_ms=BASE_MS + 63_500, arrival_time_ms=BASE_MS + 64_100,
                 completion="score=0.8"), "parent_span_id": MISSING_PARENT},
    ]
    return {"batch_id": "kitaru-importer-fixture", "spans": spans}


def _attr(key: str, value: Any) -> dict[str, Any]:
    kind = "intValue" if isinstance(value, int) else "stringValue"
    return {"key": key, "value": {kind: str(value) if kind == "intValue" else value}}


def otlp_batch() -> dict[str, Any]:
    """Thread A turn 1 through OTLP/JSON: a failed tool call with a real `exception` event."""
    ns = lambda ms: str(ms * 1_000_000)  # noqa: E731
    start = BASE_MS + 30_000
    common = [_attr("gen_ai.conversation.id", THREAD_A), _attr("turn_index", 1), _attr("gen_ai.agent.name", "planner")]
    root = {"traceId": T2_HEX, "spanId": "00000000000000b1", "name": "agent.run",
            "startTimeUnixNano": ns(start), "endTimeUnixNano": ns(start + 5000),
            "attributes": [*common, _attr("gen_ai.prompt", "Book the Canal View hotel."),
                           _attr("gen_ai.completion", "Sorry, booking failed.")],
            "status": {"code": 2, "message": "tool failed"}}
    tool = {"traceId": T2_HEX, "spanId": "00000000000000b2", "parentSpanId": "00000000000000b1",
            "name": "execute_tool book_hotel", "startTimeUnixNano": ns(start + 500),
            "endTimeUnixNano": ns(start + 4500),
            "attributes": [*common, _attr("gen_ai.tool.name", "book_hotel"),
                           _attr("gen_ai.tool.call.arguments", '{"hotel": "Canal View", "nights": 3}')],
            "events": [{"name": "exception", "timeUnixNano": ns(start + 4400),
                        "attributes": [_attr("exception.type", "TimeoutError"),
                                       _attr("exception.message", "booking API timed out after 4s")]}],
            "status": {"code": 2}}
    return {"resourceSpans": [{"resource": {"attributes": [_attr("service.name", "trip-agent")]},
                               "scopeSpans": [{"scope": {"name": "fixture"}, "spans": [root, tool]}]}]}


# ------------------------------------------------------------------- real binary


def kura_binary() -> Path | None:
    env = os.environ.get("KURA_BIN")
    candidates = [Path(env)] if env else [ROOT / ".cache" / ".bin" / "kura"]
    return next((c for c in candidates if c.is_file() and os.access(c, os.X_OK)), None)


def _free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@contextmanager
def real_kura(binary: Path, extra_args: tuple[str, ...] = ()) -> Iterator[str]:
    """Run Kura on a temp `--data-dir` with read and admin tokens (plus `extra_args`); yield its base URL."""
    port = _free_port()
    with tempfile.TemporaryDirectory() as data_dir:
        proc = subprocess.Popen([str(binary), "--data-dir", data_dir, "--listen", f"127.0.0.1:{port}",
                                 "--read-token", READ_TOKEN, "--admin-token", ADMIN_TOKEN, *extra_args],
                                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        url = f"http://127.0.0.1:{port}"
        try:
            for _ in range(200):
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
            proc.wait(timeout=10)


def ingest_fixture_spans(url: str, extra_spans: list[dict[str, Any]] | None = None) -> None:
    headers = {"Authorization": f"Bearer {ADMIN_TOKEN}"}
    batch = canonical_batch()
    batch["spans"] += extra_spans or []
    httpx.post(f"{url}/v1/ingest", json=batch, headers=headers, timeout=30).raise_for_status()
    httpx.post(f"{url}/v1/traces", json=otlp_batch(), headers=headers, timeout=30).raise_for_status()


def export_all(url: str) -> bytes:
    response = httpx.post(f"{url}/v1/export", json={"q": "start:>=0", "limit": 2000},
                          headers={"Authorization": f"Bearer {READ_TOKEN}"}, timeout=30)
    response.raise_for_status()
    return response.content


# ------------------------------------------------------------------- mock server


class MockKura:
    """Threaded HTTP server serving fixture rows through Kura's read API.

    Export pages hold `limit` traces in `(thread_id, turn_index, trace_id)` order;
    the change feed hands out one position per span in `rows` order. `canned` maps a
    path to `(status, body, headers)` replies served (and used up) before the real ones.
    """

    def __init__(self, rows: list[dict[str, Any]], token: str | None = READ_TOKEN,
                 annotations: list[dict[str, Any]] | None = None, rate_limit_first: int = 0,
                 canned: dict[str, list[tuple[int, bytes, dict[str, str]]]] | None = None) -> None:
        self.rows, self.token, self.annotations = rows, token, annotations or []
        self.canned = canned or {}
        self.rate_limit_left = rate_limit_first
        self.requests: list[dict[str, Any]] = []
        self.feed = [(f"p1.{BASE_MS + 100_000 + i}.{r['trace_id']}.{r['span_id']}", r) for i, r in enumerate(rows)]
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), self._handler())
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"

    def __enter__(self) -> MockKura:
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        return self

    def __exit__(self, *exc: object) -> None:
        self.server.shutdown()
        self.server.server_close()

    def _traces(self, trace_ids: list[str] | None) -> list[str]:
        order = sorted({(r["thread_id"], r["turn_index"], r["trace_id"]) for r in self.rows})
        ids = [t for _, _, t in order]
        return [t for t in ids if t in trace_ids] if trace_ids else ids

    def _rows_for(self, trace_ids: list[str]) -> list[dict[str, Any]]:
        return [r for r in self.rows if r["trace_id"] in trace_ids]

    def _handler(self) -> type[BaseHTTPRequestHandler]:
        mock = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args: object) -> None:
                pass

            def _send(self, status: int, body: bytes, headers: dict[str, str] | None = None) -> None:
                self.send_response(status)
                for key, value in (headers or {}).items():
                    self.send_header(key, value)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def _gate(self, body: Any) -> bool:
                parsed = urlparse(self.path)
                mock.requests.append({"method": self.command, "path": parsed.path,
                                      "query": parse_qs(parsed.query), "body": body,
                                      "auth": self.headers.get("Authorization")})
                if mock.token and self.headers.get("Authorization") != f"Bearer {mock.token}":
                    self._send(401, b'{"error":"missing or unknown bearer token"}')
                    return False
                if mock.rate_limit_left > 0:
                    mock.rate_limit_left -= 1
                    self._send(429, b'{"error":"busy"}', {"Retry-After": "0"})
                    return False
                if mock.canned.get(parsed.path):
                    self._send(*mock.canned[parsed.path].pop(0))
                    return False
                return True

            def do_POST(self) -> None:  # noqa: N802
                body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or b"{}")
                if not self._gate(body):
                    return
                ids = mock._traces(body.get("trace_ids") or None)
                start = int(body.get("cursor") or 0)
                page = ids[start:start + int(body.get("limit", 100))]
                headers = {"Content-Type": "application/x-ndjson"}
                if start + len(page) < len(ids):
                    headers["X-Kura-Next-Cursor"] = str(start + len(page))
                self._send(200, to_jsonl(mock._rows_for(page)) if page else b"", headers)

            def do_GET(self) -> None:  # noqa: N802
                if not self._gate(None):
                    return
                parsed, query = urlparse(self.path), parse_qs(urlparse(self.path).query)
                if parsed.path == "/v1/changes":
                    after, limit = query.get("after", [""])[0], int(query.get("limit", ["100"])[0])
                    after_ms = int(after.split(".")[1]) if after else -1
                    pending = [(p, r) for p, r in mock.feed if (int(p.split(".")[1]), p) > (after_ms, after)]
                    page = pending[:limit]
                    body = {"changes": [{"position": p, **r} for p, r in page],
                            "next_position": page[-1][0] if page else after, "has_more": len(pending) > limit,
                            "horizon_ms": BASE_MS + 10**7, "held_back_traces": 0}
                    self._send(200, json.dumps(body).encode(), {"Content-Type": "application/json"})
                elif parsed.path.startswith("/v1/threads/"):
                    thread = unquote(parsed.path.removeprefix("/v1/threads/"))
                    self._send(200, to_jsonl([r for r in mock.rows if r["thread_id"] == thread]))
                elif parsed.path == "/v1/annotations":
                    trace, thread = query.get("trace_id", [None])[0], query.get("thread_id", [None])[0]
                    found = [a for a in mock.annotations if (trace and a.get("trace_id") == trace)
                             or (thread and a.get("thread_id") == thread)]
                    self._send(200, json.dumps(found).encode(), {"Content-Type": "application/json"})
                else:
                    self._send(404, b"not found")

        return Handler


def regenerate(binary: Path) -> None:
    with real_kura(binary) as url:
        ingest_fixture_spans(url)
        FIXTURE.parent.mkdir(parents=True, exist_ok=True)
        FIXTURE.write_bytes(export_all(url))
    print(f"wrote {FIXTURE} ({len(fixture_rows())} spans)")


if __name__ == "__main__":
    found = Path(sys.argv[1]) if len(sys.argv) > 1 else kura_binary()
    if found is None:
        sys.exit("no Kura binary: pass a path or set KURA_BIN")
    regenerate(found)
