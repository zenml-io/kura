"""Transparent S3 reverse proxy with wire-level byte counting, latency, and fault injection.

Preserves Host and AWS SigV4 headers verbatim so boto3, DuckDB httpfs, Vortex object_store,
and Zenith object_store work unmodified through the proxy.
"""

from __future__ import annotations

import asyncio
import random
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Any

from aiohttp import ClientSession, ClientTimeout, web


@dataclass
class ProxyConfig:
    latency_ms: float = 0.0
    latency_jitter_ms: float = 0.0
    fail_puts_after: int | None = None
    fail_puts_count: int = 0
    fail_mode: str = "http_500"  # "http_500" | "drop_connection"


@dataclass
class ProxyStats:
    requests_by_method: dict[str, int] = field(default_factory=dict)
    bytes_read: int = 0
    bytes_written: int = 0
    put_seen: int = 0
    errors_injected: int = 0
    upstream_errors: int = 0
    total_latency_injected_ms: float = 0.0
    recent_ops: deque[dict[str, Any]] = field(default_factory=lambda: deque(maxlen=100))

    def to_dict(self) -> dict[str, Any]:
        return {
            "requests_by_method": dict(self.requests_by_method),
            "bytes_read": self.bytes_read,
            "bytes_written": self.bytes_written,
            "put_seen": self.put_seen,
            "errors_injected": self.errors_injected,
            "upstream_errors": self.upstream_errors,
            "total_latency_injected_ms": round(self.total_latency_injected_ms, 2),
            "recent_ops": list(self.recent_ops),
        }


class S3Proxy:
    """HTTP reverse proxy in front of an S3-compatible server (e.g. MinIO)."""

    def __init__(self, upstream_url: str, host: str = "127.0.0.1", port: int = 9100) -> None:
        self.upstream_url = upstream_url.rstrip("/")
        self.host = host
        self.port = port
        self.config = ProxyConfig()
        self.stats = ProxyStats()
        self._rng = random.Random(42)
        self._session: ClientSession | None = None
        self._runner: web.AppRunner | None = None
        self._site: web.TCPSite | None = None

    def _build_app(self) -> web.Application:
        app = web.Application(client_max_size=2 * 1024 * 1024 * 1024)
        app.router.add_get("/__kura_control/stats", self._handle_stats)
        app.router.add_post("/__kura_control/reset", self._handle_reset)
        app.router.add_post("/__kura_control/config", self._handle_config)
        app.router.add_route("*", "/{tail:.*}", self._handle_proxy)
        return app

    async def start(self) -> None:
        timeout = ClientTimeout(total=300, connect=10)
        self._session = ClientSession(timeout=timeout, auto_decompress=False)
        self._runner = web.AppRunner(self._build_app(), access_log=None)
        await self._runner.setup()
        self._site = web.TCPSite(self._runner, self.host, self.port)
        await self._site.start()

    async def stop(self) -> None:
        if self._runner is not None:
            await self._runner.cleanup()
            self._runner = None
        if self._session is not None:
            await self._session.close()
            self._session = None

    async def _handle_stats(self, _request: web.Request) -> web.Response:
        return web.json_response(
            {
                "stats": self.stats.to_dict(),
                "config": {
                    "latency_ms": self.config.latency_ms,
                    "latency_jitter_ms": self.config.latency_jitter_ms,
                    "fail_puts_after": self.config.fail_puts_after,
                    "fail_puts_count": self.config.fail_puts_count,
                    "fail_mode": self.config.fail_mode,
                },
            }
        )

    async def _handle_reset(self, request: web.Request) -> web.Response:
        body: dict[str, Any] = {}
        if request.can_read_body:
            raw = await request.read()
            if raw:
                body = await request.json()
        self.stats = ProxyStats()
        if not body.get("keep_config", False):
            self.config = ProxyConfig()
        return web.json_response({"ok": True})

    async def _handle_config(self, request: web.Request) -> web.Response:
        body = await request.json()
        if "latency_ms" in body:
            self.config.latency_ms = float(body["latency_ms"])
        if "latency_jitter_ms" in body:
            self.config.latency_jitter_ms = float(body["latency_jitter_ms"])
        if "fail_puts_after" in body:
            val = body["fail_puts_after"]
            self.config.fail_puts_after = None if val is None else int(val)
        if "fail_puts_count" in body:
            self.config.fail_puts_count = int(body["fail_puts_count"])
        if "fail_mode" in body:
            self.config.fail_mode = str(body["fail_mode"])
        return web.json_response({"ok": True})

    def _should_fail_put(self, method: str) -> bool:
        if method != "PUT":
            return False
        self.stats.put_seen += 1
        after = self.config.fail_puts_after
        if after is None or self.config.fail_puts_count <= 0:
            return False
        return after < self.stats.put_seen <= after + self.config.fail_puts_count

    async def _inject_latency(self) -> float:
        base = self.config.latency_ms
        if base <= 0:
            return 0.0
        jitter = self.config.latency_jitter_ms
        delay_ms = max(0.0, base + (self._rng.uniform(-jitter, jitter) if jitter > 0 else 0.0))
        if delay_ms > 0:
            await asyncio.sleep(delay_ms / 1000.0)
            self.stats.total_latency_injected_ms += delay_ms
        return delay_ms

    async def _handle_proxy(self, request: web.Request) -> web.StreamResponse:
        assert self._session is not None
        t0 = time.perf_counter()
        method = request.method
        self.stats.requests_by_method[method] = self.stats.requests_by_method.get(method, 0) + 1

        req_body = await request.read()
        if method in ("PUT", "POST"):
            self.stats.bytes_written += len(req_body)

        await self._inject_latency()

        if self._should_fail_put(method):
            self.stats.errors_injected += 1
            self.stats.recent_ops.append(
                {
                    "method": method,
                    "path": request.path_qs,
                    "status": 500 if self.config.fail_mode == "http_500" else -1,
                    "bytes": len(req_body),
                    "injected_fault": self.config.fail_mode,
                    "duration_ms": round((time.perf_counter() - t0) * 1000, 2),
                }
            )
            if self.config.fail_mode == "drop_connection":
                transport = request.transport
                if transport is not None:
                    transport.close()
                raise web.HTTPInternalServerError(text="injected connection drop")
            return web.Response(
                status=500,
                content_type="application/xml",
                text=(
                    '<?xml version="1.0" encoding="UTF-8"?>'
                    "<Error><Code>InternalError</Code>"
                    "<Message>Injected S3 PUT failure by kura S3Proxy</Message></Error>"
                ),
            )

        target_url = f"{self.upstream_url}{request.raw_path}"
        # Preserve Host and SigV4 headers verbatim; strip hop-by-hop headers only.
        hop_by_hop = {"connection", "keep-alive", "proxy-authenticate", "proxy-authorization", "te", "trailers", "transfer-encoding", "upgrade"}
        forward_headers = [
            (k, v) for k, v in request.raw_headers
            if k.decode("latin-1").lower() not in hop_by_hop
        ]
        # aiohttp expects str headers; preserve exact casing/values including Host
        headers_dict = {k.decode("latin-1"): v.decode("latin-1") for k, v in forward_headers}

        async with self._session.request(
            method=method,
            url=target_url,
            headers=headers_dict,
            data=req_body if req_body else None,
            allow_redirects=False,
        ) as upstream_resp:
            resp_body = await upstream_resp.read()
            if method == "GET" and upstream_resp.status < 400:
                self.stats.bytes_read += len(resp_body)
            if upstream_resp.status >= 500:
                self.stats.upstream_errors += 1

            resp_headers = {
                k: v
                for k, v in upstream_resp.headers.items()
                if k.lower() not in hop_by_hop
                and (method == "HEAD" or k.lower() != "content-length")
            }
            self.stats.recent_ops.append(
                {
                    "method": method,
                    "path": request.path_qs,
                    "status": upstream_resp.status,
                    "bytes": len(resp_body) if method == "GET" else len(req_body),
                    "duration_ms": round((time.perf_counter() - t0) * 1000, 2),
                }
            )
            if method == "HEAD":
                stream_resp = web.StreamResponse(status=upstream_resp.status, headers=resp_headers)
                await stream_resp.prepare(request)
                await stream_resp.write_eof()
                return stream_resp
            return web.Response(
                status=upstream_resp.status,
                headers=resp_headers,
                body=resp_body,
            )


async def run_proxy_forever(upstream_url: str, host: str = "127.0.0.1", port: int = 9100) -> None:
    proxy = S3Proxy(upstream_url=upstream_url, host=host, port=port)
    await proxy.start()
    try:
        while True:
            await asyncio.sleep(3600)
    finally:
        await proxy.stop()
