"""Bus-to-realtime bridge process: job events on NATS become notifications for the user who asked.

Run with `python -m aiplane.services.bridge`. Replicas share one NATS queue group, so each event
is delivered to exactly one of them.
"""
from __future__ import annotations

import inspect
import logging
from functools import partial
from typing import Any

from ..core import correlation, durable
from ..core.bus import NatsBus
from ..core.events import job_subject
from ..realtime import BusToRealtimeBridge
from . import compose, jobwatch
from .compose import Resources
from .health import serve_health
from .jobwatch_pg import PostgresJobWatch
from .serve import built_unless_stopped, configure_logging, run_main, stop_on_signal
from .settings import Settings, SettingsError, StartupError, load_settings

log = logging.getLogger(__name__)

REQUIRED = ("nats_url", "redis_url", "centrifugo_api_url", "centrifugo_api_key")
QUEUE_GROUP = "aiplane-bridge"


def job_prefix(bus: Any) -> str:
    """What the bridge subscribes to: `ai.*.job.` on NATS (any tenant), whose wildcard the in-memory bus does not match."""
    root, _, kind, *_ = job_subject("t", "j", "k").split(".")
    return ".".join([root, "*", kind] if isinstance(bus, NatsBus) else [root]) + "."


def _per_message(bridge: BusToRealtimeBridge) -> Any:
    """`bridge.handle` run under the message's correlation id and tenant, which are gone again afterwards."""

    async def handle(subject: str, payload: dict[str, Any], **options: Any) -> None:
        cid = payload.get("correlation_id")
        tenant = payload.get("tenant_id")
        tokens = (
            correlation.current.set(cid if isinstance(cid, str) and correlation.valid(cid) else None),
            correlation.tenant.set(tenant if isinstance(tenant, str) else None),
        )
        try:
            await bridge.handle(subject, payload, **options)
        finally:
            correlation.current.reset(tokens[0])
            correlation.tenant.reset(tokens[1])

    return handle


async def _nobody(tenant_id: str, job_id: str) -> list[str]:
    return []


async def build(settings: Settings) -> tuple[BusToRealtimeBridge, Resources]:
    """Builds the bridge and subscribes it to the bus."""
    if settings.events == "off":  # a bridge on a dropped stream would look healthy and deliver nothing
        raise SettingsError("AIPLANE_EVENTS=off: the bridge consumes job events; leave events on or do not run it")
    if settings.mode == "production":
        settings.require(*REQUIRED)
    res = Resources(settings, service="bridge")
    compose.load_packs(settings)
    async with compose.closes_on_error(res):
        ports = await compose.build_host_ports(res, compose.build_secret_store(res))
        redis = compose.open_redis(res)
        pool = (res.pg_pool or await compose.open_pg_pool(res)) if settings.pg_url is not None else None
        store = PostgresJobWatch(pool.connection) if pool is not None else None
        bus = await compose.connect_bus(res)
        publisher = compose.build_publisher(res)
        subscribe = bus.subscribe  # type: ignore[attr-defined]
        if isinstance(bus, NatsBus):
            subscribe = partial(bus.subscribe, queue=QUEUE_GROUP)
            res.alive.append(lambda: not bus.closed)
        stream = isinstance(bus, NatsBus) and settings.events_durability == "jetstream"
        bridge = BusToRealtimeBridge(
            subscribe, publisher, jobwatch.lookup(redis, ports.session_context, store) if redis is not None else _nobody,
            durable_kinds=durable.DURABLE_JOB_KINDS if stream else (),
        )
        handle = _per_message(bridge)
        if stream:
            consumer = durable.DurableConsumer(bus.jetstream(), partial(handle, strict=True))
            try:
                await consumer.start()
            except durable.DurableStreamError as exc:
                raise StartupError(str(exc)) from None
            res.on_close(consumer.close)
            res.alive.append(lambda: consumer.running)
        log.info("bridge started, events durability %s", "jetstream" if stream else "core")
        started = subscribe(job_prefix(bus), handle)
        if inspect.isawaitable(started):
            await started
    return bridge, res


async def _serve() -> None:
    settings = load_settings()
    configure_logging(settings, "bridge")
    stop = stop_on_signal()
    built = await built_unless_stopped(build(settings), stop)
    if built is None:
        return
    _, res = built
    try:
        await serve_health(res, settings.health_port, stop)
    finally:
        await res.aclose()


def main() -> None:
    run_main(_serve())


if __name__ == "__main__":
    main()
