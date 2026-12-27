"""Genflow worker process. Run with `python -m aiplane.services.worker interactive|bulk|ingest|parse|all`.

Every pool builds the same dependencies; the pool selects which task queues it polls.
"""
from __future__ import annotations

import asyncio
import importlib.util
import logging
import os
import sys
from collections.abc import Callable
from datetime import timedelta
from typing import TYPE_CHECKING, Any

from temporalio.client import Client
from temporalio.worker import Worker

from ..genflow.policies import (
    ALL_QUEUES,
    BULK_QUEUE,
    INGEST_QUEUE,
    INTERACTIVE_QUEUE,
    PARSE_QUEUE,
)
from ..genflow.source_sweep import (
    SourceSweepWorkflow,
    ensure_sweep_schedule,
    source_sweep_activities,
)
from ..genflow.source_sync import SourceSyncWorkflow, source_sync_activities
from ..genflow.worker import build_workers
from . import compose
from .compose import Resources
from .health import serve_health
from .serve import built_unless_stopped, configure_logging, run_main, stop_on_signal
from .settings import Settings, SettingsError, load_settings

if TYPE_CHECKING:
    from ..connectors.harness import DefaultConnectorHarness
    from ..core.ports import DocumentSource
    from ..genflow.deps import GenflowDeps
    from ..retrieval.service import RetrievalService
    from ..retrieval.sources import IdentityMap, SourceStore
    from ..retrieval.sources.staging import SyncStagingStore

log = logging.getLogger("aiplane.services.worker")

UNSAFE_NON_LINUX_ENV = "AIPLANE_PARSE_SANDBOX_UNSAFE_NON_LINUX"

POOLS = {
    "interactive": (INTERACTIVE_QUEUE,),
    "bulk": (BULK_QUEUE,),
    "ingest": (INGEST_QUEUE,),
    "parse": (PARSE_QUEUE,),
    "all": ALL_QUEUES,
}
REQUIRED = ("config_path", "host_ports_path", "pg_url", "redis_url", "temporal_address", "nats_url", "gateway_url")


def graceful_shutdown_timeout(settings: Settings, pool: str) -> timedelta:
    """How long a pool lets running activities finish after SIGTERM. `all` takes the longest of its pools."""
    seconds = {
        "interactive": settings.worker_graceful_shutdown_interactive_s,
        "bulk": settings.worker_graceful_shutdown_bulk_s,
        "ingest": settings.worker_graceful_shutdown_ingest_s,
        "parse": settings.parse_timeout_s + 20,  # one whole parse, then storing its result
    }
    return timedelta(seconds=max(seconds.values()) if pool == "all" else seconds[pool])


def source_sync(
    harness: DefaultConnectorHarness | None, store: SourceStore, retrieval: RetrievalService,
    documents: DocumentSource, identity_map: IdentityMap, staging: SyncStagingStore | None = None,
    concurrency: int = 4,
) -> tuple[list[type], list[Callable[..., Any]]]:
    """Workflows and activities the ingest queue adds for scheduled source sync and the orphan sweep; none without connectors.
    The parse step is not here: it runs on the parse queue and needs no connectors."""
    if harness is None:
        return [], []
    from ..wiring import SourceServiceSyncer, build_source_service

    service = build_source_service(harness.scheduled_view(), store, retrieval, documents, identity_map, staging)
    syncer = SourceServiceSyncer(service, store)
    return [SourceSyncWorkflow, SourceSweepWorkflow], [*source_sync_activities(syncer, concurrency), *source_sweep_activities(syncer)]


def _build_source_sync(res: Resources, deps: GenflowDeps) -> tuple[list[type], list[Callable[..., Any]]]:
    connectors = res.connectors
    if connectors is None:
        return [], []
    from ..retrieval.sources import InMemorySourceStore, NamespacedIdentityMap

    # With PostgreSQL the staging store is also the source store (one class, one connection pool).
    store = res.staging if res.pg_pool else InMemorySourceStore()
    return source_sync(
        connectors.harness, store, deps.retriever, deps.documents, NamespacedIdentityMap(), res.staging,
        res.settings.source_sync_concurrency,
    )


async def _check_mcp(connectors: compose.Connectors, settings: Settings) -> None:
    from ..connectors.bindings import mcp

    while True:
        try:
            await mcp.sweep(connectors.manifests, connectors.approvals, connectors.secrets)
        except Exception as exc:  # noqa: BLE001 - a failed pass is retried next interval
            log.warning("checking MCP manifests failed: %s", settings.redact(f"{type(exc).__name__}: {exc}"))
        await asyncio.sleep(settings.connector_mcp_check_interval_s)


async def _require_parse_sandbox(settings: Settings) -> None:
    """Production parses untrusted documents only inside the sandbox, so a pod that cannot make it stops."""
    if sys.platform != "linux":
        # Development only: honoured off Linux, ignored on Linux where the sandbox stays mandatory.
        if os.environ.get(UNSAFE_NON_LINUX_ENV) == "1":
            log.warning("%s is set: parse workers run WITHOUT the parse sandbox on %s. Development only; never use with real documents",
                        UNSAFE_NON_LINUX_ENV, sys.platform)
            return
        raise SettingsError("production workers that parse documents need Linux: the parse sandbox is Linux only")
    from ..retrieval.isolated import ParseLimits, ParseSandboxUnavailable, check_sandbox

    limits = ParseLimits(settings.parse_timeout_s, settings.parse_memory_mib * 1024**2, settings.parse_slots)
    try:
        layers = await check_sandbox(limits)
    except ParseSandboxUnavailable as exc:
        raise SettingsError(str(exc)) from None
    if not layers["seccomp"] or (layers["landlock_required"] and not layers["landlock"]):
        raise SettingsError("the parse sandbox is not fully active: " + ", ".join(
            f"{name} {'on' if layers[name] else 'off'}" for name in ("seccomp", "landlock")))


async def build(settings: Settings, pool: str, *, temporal: Client | None = None) -> tuple[list[Worker], Resources]:
    """`temporal` is the one test seam: Temporal has no in-memory stand-in."""
    if pool not in POOLS:
        raise SettingsError(f"unknown worker pool {pool!r}; choose one of {', '.join(POOLS)}")
    if settings.mode == "production":
        settings.require(*(f for f in REQUIRED if f != "nats_url" or settings.events == "on"))
    if PARSE_QUEUE in POOLS[pool] and importlib.util.find_spec("docling") is None:
        raise SettingsError(f"pool {pool!r} parses documents and this image has no docling; use the aiplane-worker-parse image")
    if PARSE_QUEUE in POOLS[pool] and settings.mode == "production":
        await _require_parse_sandbox(settings)
    res = Resources(settings, service=f"worker-{pool}")
    async with compose.closes_on_error(res):
        deps = await compose.build_genflow_deps(res)
        client = temporal if temporal is not None else await compose.connect_temporal(res, lazy=False)
        workflows, activities = [], []
        if INGEST_QUEUE in POOLS[pool]:
            workflows, activities = _build_source_sync(res, deps)
            if SourceSweepWorkflow in workflows:  # every ingest worker does this: create-or-update by one id
                await ensure_sweep_schedule(client)
        grace = graceful_shutdown_timeout(settings, pool)
        workers = []
        if queues := tuple(q for q in POOLS[pool] if q != PARSE_QUEUE):
            workers += build_workers(
                client, deps, queues, settings.worker_max_concurrent_activities, grace, workflows, activities,
            )
        if PARSE_QUEUE in POOLS[pool]:  # no more activities than parse children, so none waits in a pod
            workers += build_workers(client, deps, (PARSE_QUEUE,), settings.parse_slots, grace)
        if INGEST_QUEUE in POOLS[pool]:
            if res.connectors is None:
                log.warning("no connectors are configured: MCP manifests are not checked for drift")
            else:
                checker = asyncio.create_task(_check_mcp(res.connectors, settings))
                res.on_close(lambda: compose._cancel(checker))
    return workers, res


def _log_when_stopped(settings: Settings) -> Callable[[asyncio.Task[None]], None]:
    def report(task: asyncio.Task[None]) -> None:
        if not task.cancelled() and (exc := task.exception()) is not None:
            log.error("a worker stopped: %s", settings.redact(f"{type(exc).__name__}: {exc}"))

    return report


async def _serve(pool: str) -> None:
    settings = load_settings()
    configure_logging(settings, f"worker-{pool}")
    stop = stop_on_signal()
    built = await built_unless_stopped(build(settings, pool), stop)
    if built is None:
        return
    workers, res = built
    running = [asyncio.create_task(w.run()) for w in workers]
    for task in running:
        task.add_done_callback(_log_when_stopped(settings))
    res.alive.append(lambda: all(not task.done() for task in running))  # a crashed worker means restart the pod
    health = asyncio.create_task(serve_health(res, settings.health_port, stop))
    try:
        await stop.wait()
    finally:
        await asyncio.gather(*(w.shutdown() for w in workers), return_exceptions=True)
        await asyncio.gather(*running, return_exceptions=True)
        stop.set()
        await health
        await res.aclose()


def main() -> None:
    if len(sys.argv) != 2:
        raise SystemExit(f"usage: python -m aiplane.services.worker {'|'.join(POOLS)}")
    run_main(_serve(sys.argv[1]))


if __name__ == "__main__":
    main()
