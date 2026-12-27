"""A stop signal during startup (NATS unreachable) ends the process promptly instead of waiting for the connect."""
from __future__ import annotations

import asyncio

import pytest

from aiplane.services import bridge, worker


async def test_a_stop_during_build_cancels_it_and_returns_nothing():
    from aiplane.services.serve import built_unless_stopped

    cancelled = asyncio.Event()

    async def hangs():
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled.set()
            raise

    stop = asyncio.Event()
    asyncio.get_running_loop().call_later(0.05, stop.set)
    assert await asyncio.wait_for(built_unless_stopped(hangs(), stop), 2) is None
    assert cancelled.is_set()


@pytest.mark.parametrize("entry", ["bridge", "worker"])
async def test_a_process_told_to_stop_while_connecting_exits(monkeypatch, dev_settings, entry):
    async def hangs(*_):
        await asyncio.Event().wait()

    stop = asyncio.Event()
    stop.set()
    module = bridge if entry == "bridge" else worker
    monkeypatch.setattr(module, "load_settings", lambda: dev_settings())
    monkeypatch.setattr(module, "stop_on_signal", lambda: stop)
    monkeypatch.setattr(module, "build", hangs)
    await asyncio.wait_for(module._serve() if entry == "bridge" else module._serve("bulk"), 5)
