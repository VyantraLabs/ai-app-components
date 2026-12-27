"""Process plumbing shared by the entrypoints: logging, signals, uvicorn, exit on bad configuration."""
from __future__ import annotations

import asyncio
import contextlib
import logging
import signal
from collections.abc import Awaitable, Callable, Coroutine
from typing import TYPE_CHECKING, Any

from ..core.correlation import CorrelationFilter, JsonFormatter, RedactFilter
from .compose import Resources
from .settings import Settings, SettingsError, StartupError, env_name, load_settings

if TYPE_CHECKING:
    from fastapi import FastAPI


def configure_logging(settings: Settings, service: str = "aiplane") -> None:
    level = settings.log_level.upper()
    if level not in logging.getLevelNamesMapping():
        raise SettingsError(f"{env_name('log_level')} must be a logging level such as INFO or DEBUG")
    logging.basicConfig(level=level, format="%(asctime)s %(levelname)s %(name)s [%(correlation_id)s] %(message)s")
    as_json = (settings.log_format or ("json" if settings.mode == "production" else "text")) == "json"
    for handler in logging.getLogger().handlers:
        handler.addFilter(CorrelationFilter())
        handler.addFilter(RedactFilter(settings.redact))
        if as_json:
            handler.setFormatter(JsonFormatter(service, settings.redact))


def stop_on_signal() -> asyncio.Event:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    return stop


async def built_unless_stopped(build: Awaitable[Any], stop: asyncio.Event) -> Any:
    """Result of `build`, or None if a stop signal came first: an unreachable dependency must not outlast SIGTERM."""
    building = asyncio.ensure_future(build)
    stopping = asyncio.create_task(stop.wait())
    try:
        await asyncio.wait({building, stopping}, return_when=asyncio.FIRST_COMPLETED)
    finally:
        stopping.cancel()
        if not building.done():
            building.cancel()
            await asyncio.gather(building, return_exceptions=True)  # lets the build close what it opened
    return building.result() if not building.cancelled() else None


async def serve_app(app: FastAPI, port: int, stop: asyncio.Event) -> None:
    import uvicorn

    server = uvicorn.Server(uvicorn.Config(app, host="0.0.0.0", port=port, log_config=None))
    # uvicorn re-raises a captured SIGTERM after it stops, which would kill the process before
    # the caller closes its resources; the caller owns signal handling instead.
    server.capture_signals = contextlib.nullcontext  # type: ignore[method-assign]
    serving = asyncio.create_task(server.serve())
    stopping = asyncio.create_task(stop.wait())
    await asyncio.wait({serving, stopping}, return_when=asyncio.FIRST_COMPLETED)
    server.should_exit = True
    stopping.cancel()
    await serving


async def run_api(build_app: Callable[[Settings], Awaitable[tuple[FastAPI, Resources]]], service: str) -> None:
    settings = load_settings()
    configure_logging(settings, service)
    stop = stop_on_signal()
    app, res = await build_app(settings)
    try:
        await serve_app(app, settings.http_port, stop)
    finally:
        await res.aclose()


def run_main(coro: Coroutine[Any, Any, None]) -> None:
    try:
        asyncio.run(coro)
    except SettingsError as exc:
        raise SystemExit(f"aiplane: configuration error: {exc}") from None
    except StartupError as exc:
        raise SystemExit(f"aiplane: startup failed: {exc}") from None
