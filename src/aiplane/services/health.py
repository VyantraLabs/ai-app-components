"""Liveness and readiness, shared by the HTTP APIs and by the processes that only serve probes.

Why: liveness answers "restart me?" and so checks nothing external; an outage of PostgreSQL or
the gateway must never restart pods. Readiness answers "send me traffic?" and runs every
registered check. Response bodies carry check names and outcomes only: exception text can echo
a connection string, so it goes to the log, with known secret values replaced.
"""
from __future__ import annotations

import asyncio
import json
import logging
from importlib.metadata import PackageNotFoundError, version
from typing import TYPE_CHECKING, Any

from .compose import Resources

if TYPE_CHECKING:
    from fastapi import FastAPI

log = logging.getLogger("aiplane.services.health")

try:
    VERSION = version("aiplane")
except PackageNotFoundError:  # run from a source tree that was never installed
    VERSION = "unknown"
READY_TIMEOUT_S = 2.0
_REASONS = {200: "OK", 404: "Not Found", 503: "Service Unavailable"}


def liveness(res: Resources) -> tuple[int, dict[str, Any]]:
    healthy = all(probe() for probe in res.alive)
    return (200 if healthy else 503), {
        "status": "ok" if healthy else "unhealthy", "version": VERSION, "mode": res.settings.mode, "in_memory": res.in_memory,
    }


async def readiness(res: Resources) -> tuple[int, dict[str, Any]]:
    async def run(name: str, check: Any) -> str:
        try:
            await asyncio.wait_for(check(), READY_TIMEOUT_S)
        except TimeoutError:
            log.warning("readiness check %s timed out", name)
            return "timeout"
        except Exception as exc:  # noqa: BLE001 - any failure of a check means "not ready"
            log.warning("readiness check %s failed: %s", name, res.settings.redact(f"{type(exc).__name__}: {exc}"))
            return "failed"
        return "ok"

    names = list(res.checks)
    outcomes = dict(zip(names, await asyncio.gather(*(run(n, res.checks[n]) for n in names)), strict=True))
    ready = all(outcome == "ok" for outcome in outcomes.values())
    return (200 if ready else 503), {
        "status": "ready" if ready else "not_ready", "checks": outcomes,
        "mode": res.settings.mode, "in_memory": res.in_memory, "events_durability": res.settings.events_durability,
    }


def add_health_routes(app: FastAPI, res: Resources) -> None:
    from fastapi.responses import JSONResponse

    @app.get("/healthz")
    async def healthz() -> JSONResponse:
        code, body = liveness(res)
        return JSONResponse(body, status_code=code)

    @app.get("/readyz")
    async def readyz() -> JSONResponse:
        code, body = await readiness(res)
        return JSONResponse(body, status_code=code)


async def serve_health(res: Resources, port: int, stop: asyncio.Event) -> None:
    """Probe server for workers and the bridge. Plain asyncio, because their images carry no web framework."""

    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            request_line = await asyncio.wait_for(reader.readline(), 5)
            parts = request_line.split()
            path = parts[1].decode("ascii", "replace") if len(parts) >= 2 else ""
            if path == "/healthz":
                code, body = liveness(res)
            elif path == "/readyz":
                code, body = await readiness(res)
            else:
                code, body = 404, {"status": "not_found"}
            payload = json.dumps(body).encode()
            head = (
                f"HTTP/1.1 {code} {_REASONS[code]}\r\nContent-Type: application/json\r\n"
                f"Content-Length: {len(payload)}\r\nConnection: close\r\n\r\n"
            )
            writer.write(head.encode() + payload)
            await writer.drain()
        except (TimeoutError, ConnectionError):
            pass  # a probe that went away or never sent a request line needs no answer
        finally:
            writer.close()

    server = await asyncio.start_server(handle, host="0.0.0.0", port=port)
    async with server:
        await stop.wait()
