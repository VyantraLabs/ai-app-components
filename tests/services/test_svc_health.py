from __future__ import annotations

import asyncio
import logging
import socket
import time

import httpx
from fastapi import FastAPI

from aiplane.services.compose import Resources
from aiplane.services.health import (
    READY_TIMEOUT_S,
    VERSION,
    add_health_routes,
    liveness,
    readiness,
    serve_health,
)
from aiplane.services.serve import serve_app
from aiplane.services.settings import Settings

PG_URL = "postgresql://svc:pw-leaky@db.internal/aiplane"


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def resources_with_failing_and_hanging_checks() -> Resources:
    res = Resources(Settings(mode="dev", pg_url=PG_URL))

    async def failing() -> None:
        raise ConnectionError(f"could not connect to {PG_URL}")

    async def hanging() -> None:
        await asyncio.sleep(60)

    async def fine() -> None:
        return None

    res.checks.update({"pg": failing, "temporal": hanging, "redis": fine})
    return res


async def test_readiness_reports_failed_and_hung_checks_within_the_bound_without_the_error_text(caplog):
    res = resources_with_failing_and_hanging_checks()
    started = time.monotonic()
    with caplog.at_level(logging.WARNING, logger="aiplane.services.health"):
        code, body = await readiness(res)
    assert time.monotonic() - started < READY_TIMEOUT_S + 1
    assert code == 503
    assert body["status"] == "not_ready" and body["checks"] == {"pg": "failed", "temporal": "timeout", "redis": "ok"}
    assert "could not connect" not in str(body) and "pw-leaky" not in str(body)
    assert "ConnectionError" in caplog.text and "pw-leaky" not in caplog.text  # the log keeps the type, not the secret


async def test_readiness_is_ready_when_every_check_passes_and_when_there_are_none():
    res = Resources(Settings(mode="dev"))
    assert await readiness(res) == (200, {"status": "ready", "checks": {}, "mode": "dev", "in_memory": [], "events_durability": "jetstream"})

    async def fine() -> None:
        return None

    res.checks["redis"] = fine
    assert (await readiness(res))[1]["checks"] == {"redis": "ok"}


def test_liveness_checks_nothing_external_but_follows_the_alive_probes():
    res = resources_with_failing_and_hanging_checks()
    res.stand_in("redis")
    assert liveness(res) == (200, {"status": "ok", "version": VERSION, "mode": "dev", "in_memory": ["redis"]})
    res.alive.append(lambda: False)
    assert liveness(res)[0] == 503


async def test_routes_on_a_fastapi_app():
    app, res = FastAPI(), resources_with_failing_and_hanging_checks()
    add_health_routes(app, res)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://svc") as client:
        assert (await client.get("/healthz")).status_code == 200
        ready = await client.get("/readyz")
    assert ready.status_code == 503 and ready.json()["checks"]["temporal"] == "timeout"


async def test_probe_server_for_workers_and_the_bridge_answers_over_a_socket():
    res = Resources(Settings(mode="dev"))
    port, stop = free_port(), asyncio.Event()
    serving = asyncio.create_task(serve_health(res, port, stop))
    async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}") as client:
        for _ in range(50):
            try:
                live = await client.get("/healthz")
                break
            except httpx.TransportError:
                await asyncio.sleep(0.05)
        assert live.status_code == 200 and live.json()["status"] == "ok"
        assert (await client.get("/readyz")).json()["status"] == "ready"
        assert (await client.get("/nope")).status_code == 404
        res.alive.append(lambda: False)  # a crashed worker task
        assert (await client.get("/healthz")).status_code == 503
    stop.set()
    await asyncio.wait_for(serving, 5)


async def test_serve_app_serves_until_stopped_and_returns_so_the_caller_can_close_resources():
    app, res = FastAPI(), Resources(Settings(mode="dev"))
    add_health_routes(app, res)
    port, stop = free_port(), asyncio.Event()
    serving = asyncio.create_task(serve_app(app, port, stop))
    async with httpx.AsyncClient(base_url=f"http://127.0.0.1:{port}") as client:
        for _ in range(100):
            try:
                reply = await client.get("/healthz")
                break
            except httpx.TransportError:
                await asyncio.sleep(0.05)
        assert reply.status_code == 200
    stop.set()
    await asyncio.wait_for(serving, 10)
