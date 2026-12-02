"""Tests for the transparent S3 reverse proxy (byte counting, latency, fault injection)."""

from __future__ import annotations

import asyncio
import time

import httpx
from aiohttp import web

from kura_bench.s3_proxy import S3Proxy


def test_s3_proxy_counts_bytes_preserves_host_and_injects_faults() -> None:
    async def run() -> None:
        seen_hosts: list[str] = []
        store: dict[str, bytes] = {}

        async def handle_upstream(request: web.Request) -> web.Response:
            seen_hosts.append(request.headers.get("Host", ""))
            key = request.path
            if request.method == "PUT":
                store[key] = await request.read()
                return web.Response(status=200, text="ok")
            if request.method == "GET":
                if key not in store:
                    return web.Response(status=404)
                return web.Response(status=200, body=store[key])
            if request.method == "HEAD":
                if key not in store:
                    return web.Response(status=404)
                return web.Response(status=200, headers={"Content-Length": str(len(store[key]))})
            return web.Response(status=405)

        upstream_app = web.Application()
        upstream_app.router.add_route("*", "/{tail:.*}", handle_upstream)
        upstream_runner = web.AppRunner(upstream_app, access_log=None)
        await upstream_runner.setup()
        upstream_site = web.TCPSite(upstream_runner, "127.0.0.1", 0)
        await upstream_site.start()
        upstream_port = upstream_site._server.sockets[0].getsockname()[1]

        proxy = S3Proxy(
            upstream_url=f"http://127.0.0.1:{upstream_port}",
            host="127.0.0.1",
            port=0,
        )
        await proxy.start()
        proxy_port = proxy._site._server.sockets[0].getsockname()[1]
        base = f"http://127.0.0.1:{proxy_port}"

        try:
            async with httpx.AsyncClient() as client:
                payload = b"hello-agent-trace-" * 100
                r_put = await client.put(f"{base}/bucket/obj1", content=payload)
                assert r_put.status_code == 200
                assert seen_hosts[-1] == f"127.0.0.1:{proxy_port}"

                # Configure 25ms latency and read back
                await client.post(
                    f"{base}/__kura_control/config",
                    json={"latency_ms": 25.0},
                )
                t0 = time.perf_counter()
                r_get = await client.get(f"{base}/bucket/obj1")
                elapsed_ms = (time.perf_counter() - t0) * 1000
                assert r_get.status_code == 200
                assert r_get.content == payload
                assert elapsed_ms >= 20.0

                r_head = await client.head(f"{base}/bucket/obj1")
                assert r_head.status_code == 200
                assert int(r_head.headers["content-length"]) == len(payload)

                stats = (await client.get(f"{base}/__kura_control/stats")).json()["stats"]
                assert stats["bytes_written"] == len(payload)
                assert stats["bytes_read"] == len(payload)
                assert stats["requests_by_method"]["PUT"] == 1
                assert stats["requests_by_method"]["GET"] == 1
                assert stats["requests_by_method"]["HEAD"] == 1

                # Reset counters and test PUT fault injection (fail 2nd PUT)
                await client.post(f"{base}/__kura_control/reset", json={"keep_config": False})
                await client.post(
                    f"{base}/__kura_control/config",
                    json={"fail_puts_after": 1, "fail_puts_count": 1, "fail_mode": "http_500"},
                )
                assert (await client.put(f"{base}/bucket/a", content=b"1")).status_code == 200
                assert (await client.put(f"{base}/bucket/b", content=b"2")).status_code == 500
                assert (await client.put(f"{base}/bucket/c", content=b"3")).status_code == 200

                stats2 = (await client.get(f"{base}/__kura_control/stats")).json()["stats"]
                assert stats2["errors_injected"] == 1
                assert "/bucket/b" not in store
                assert "/bucket/c" in store
        finally:
            await proxy.stop()
            await upstream_runner.cleanup()

    asyncio.run(run())
