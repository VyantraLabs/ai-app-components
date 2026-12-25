"""Bus-to-realtime bridge process: job events on NATS become notifications for the user who asked.

Run with `python -m aiplane.services.bridge`. Replicas share one NATS queue group, so each event
is delivered to exactly one of them.
"""
from __future__ import annotations

import logging
from functools import partial

from ..core import durable
from ..core.bus import NatsBus
from ..realtime import BusToRealtimeBridge
from . import compose, jobwatch
from .compose import Resources
from .health import serve_health
from .serve import configure_logging, run_main, stop_on_signal
from .settings import Settings, SettingsError, StartupError, load_settings

log = logging.getLogger(__name__)

REQUIRED = ("nats_url", "redis_url", "centrifugo_api_url", "centrifugo_api_key")
QUEUE_GROUP = "aiplane-bridge"


async def _nobody(tenant_id: str, job_id: str) -> list[str]:
    return []


async def build(settings: Settings) -> tuple[BusToRealtimeBridge, Resources]:
    """Builds the bridge and subscribes it to the bus."""
    if settings.events == "off":  # a bridge on a dropped stream would look healthy and deliver nothing
        raise SettingsError("AIPLANE_EVENTS=off: the bridge consumes job events; leave events on or do not run it")
    if settings.mode == "production":
        settings.require(*REQUIRED)
    res = Resources(settings)
    compose.load_packs(settings)
    async with compose.closes_on_error(res):
        ports = await compose.build_host_ports(res, compose.build_secret_store(res))
        redis = compose.open_redis(res)
        bus = await compose.connect_bus(res)
        publisher = compose.build_publisher(res)
        subscribe = bus.subscribe  # type: ignore[attr-defined]
        if isinstance(bus, NatsBus):
            subscribe = partial(bus.subscribe, queue=QUEUE_GROUP)
            res.alive.append(lambda: not bus.closed)
        stream = isinstance(bus, NatsBus) and settings.events_durability == "jetstream"
        bridge = BusToRealtimeBridge(
            subscribe, publisher, jobwatch.lookup(redis, ports.session_context) if redis is not None else _nobody,
            durable_kinds=durable.DURABLE_JOB_KINDS if stream else (),
        )
        if stream:
            js = bus.jetstream()
            try:
                await durable.ensure_stream(js)
            except durable.DurableStreamError as exc:
                raise StartupError(str(exc)) from None
            consumer = durable.DurableConsumer(js, partial(bridge.handle, strict=True))
            await consumer.start()
            res.on_close(consumer.close)
            res.alive.append(lambda: consumer.running)
        log.info("bridge started, events durability %s", "jetstream" if stream else "core")
        await bridge.start()
    return bridge, res


async def _serve() -> None:
    settings = load_settings()
    configure_logging(settings)
    stop = stop_on_signal()
    _, res = await build(settings)
    try:
        await serve_health(res, settings.health_port, stop)
    finally:
        await res.aclose()


def main() -> None:
    run_main(_serve())


if __name__ == "__main__":
    main()
