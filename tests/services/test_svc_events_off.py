"""AIPLANE_EVENTS=off: job events go to a logged no-op sink, so a install without a bridge needs no NATS."""
from __future__ import annotations

import logging

import pytest

from aiplane.services import compose, worker
from aiplane.services.compose import Resources
from aiplane.services.settings import Settings, SettingsError, load_settings


def test_events_default_on_and_only_on_or_off_are_accepted():
    assert load_settings({}).events == "on"
    assert load_settings({"AIPLANE_EVENTS": "off"}).events == "off"
    with pytest.raises(SettingsError, match="AIPLANE_EVENTS"):
        load_settings({"AIPLANE_EVENTS": "maybe"})


async def test_off_gives_a_no_op_bus_even_in_production_and_says_so_once(caplog):
    res = Resources(Settings(events="off"))
    with caplog.at_level(logging.WARNING):
        bus = await compose.connect_bus(res)
        await bus.publish("job.completed", {"tenant_id": "t"})
    assert res.in_memory == []
    assert [r.getMessage() for r in caplog.records].count("job events disabled: no bus configured") == 1


async def test_on_without_a_bus_is_still_refused_in_production():
    with pytest.raises(SettingsError, match="nats"):
        await compose.connect_bus(Resources(Settings()))


async def test_a_worker_needs_no_nats_url_when_events_are_off(dev_settings):
    with pytest.raises(SettingsError) as raised:
        await worker.build(Settings(events="off"), "interactive")
    assert "AIPLANE_NATS_URL" not in str(raised.value) and "AIPLANE_PG_URL" in str(raised.value)
    with pytest.raises(SettingsError, match="AIPLANE_NATS_URL"):
        await worker.build(Settings(), "interactive")


async def test_the_worker_deps_publish_job_events_as_a_no_op_without_nats(dev_settings):
    res = Resources(dev_settings(events="off"))
    deps = await compose.build_genflow_deps(res)
    await deps.bus.publish("job.completed", {"tenant_id": "t"})
    assert "nats (event bus)" not in res.in_memory
    await res.aclose()


async def test_the_bridge_refuses_to_run_with_events_off():
    from aiplane.services import bridge

    with pytest.raises(SettingsError, match="AIPLANE_EVENTS"):
        await bridge.build(Settings(events="off"))
