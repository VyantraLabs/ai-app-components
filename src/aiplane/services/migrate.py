"""Schema migration job, run as the owner role. Run with `python -m aiplane.services.migrate`.

Services never create schema; they run as roles that cannot. Each component's schema module is
imported when the job runs, not when this module loads, so an image missing one component's extra
fails with a message naming that extra, before any DDL runs.
"""
from __future__ import annotations

import importlib
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from types import ModuleType

from . import compose
from .grants import apply_grants
from .serve import configure_logging, run_main
from .settings import Settings, SettingsError, StartupError, env_name, load_settings

log = logging.getLogger("aiplane.services.migrate")

REQUIRED = ("pg_migrate_url", "embedding_dim")


@dataclass(frozen=True)
class Step:
    module: str
    extra: str  # the pyproject extra whose packages that module needs
    apply: Callable[[ModuleType, str, Settings], Awaitable[None]]


async def _chunks(mod: ModuleType, url: str, settings: Settings) -> None:
    await mod.PostgresChunkStore(url).create_schema(settings.embedding_dim)


async def _sources(mod: ModuleType, url: str, settings: Settings) -> None:
    await mod.PostgresSourceStore(url).create_schema()


async def _activity_cache(mod: ModuleType, url: str, settings: Settings) -> None:
    from psycopg_pool import AsyncConnectionPool

    async with AsyncConnectionPool(url, min_size=1, max_size=1, open=False) as pool:
        await mod.PostgresActivityCache(pool).ensure_schema()


async def _trees(mod: ModuleType, url: str, settings: Settings) -> None:
    await mod.PostgresTreeStore(url).create_schema()


async def _conversations(mod: ModuleType, url: str, settings: Settings) -> None:
    await mod.PostgresConversationStore(url).create_schema()


async def _connectors(mod: ModuleType, url: str, settings: Settings) -> None:
    await mod.create_schema(url)


async def _segments(mod: ModuleType, url: str, settings: Settings) -> None:
    await mod.PostgresSegmentStore(url).create_schema()


STEPS = (
    Step("aiplane.retrieval.pgstore", "retrieval", _chunks),
    Step("aiplane.retrieval.sources.pgstore", "retrieval", _sources),
    Step("aiplane.genflow.cache", "genflow", _activity_cache),
    Step("aiplane.genflow.pgstore", "genflow", _trees),
    Step("aiplane.agents.pgstore", "agents", _conversations),
    Step("aiplane.connectors.pgstores", "connectors", _connectors),
    Step("aiplane.speech.pgstore", "speech", _segments),
    Step("aiplane.services.jobwatch_pg", "genflow", _connectors),  # same shape: a module-level create_schema(url)
)


def _load(step: Step) -> ModuleType:
    try:
        return importlib.import_module(step.module)
    except ImportError as exc:
        raise SettingsError(
            f"migrate cannot load {step.module}: the migrate image needs the {step.extra!r} extra "
            f"(missing package: {exc.name})"
        ) from None


async def run(settings: Settings) -> None:
    """Idempotent. There is no dev stand-in for a migration, so the settings are required in every mode."""
    settings.require(*REQUIRED)
    compose.load_packs(settings)  # a pack that cannot load stops the rollout here, before any DDL
    import psycopg

    modules = [_load(step) for step in STEPS]  # every extra is checked before any DDL runs
    url = settings.pg_migrate_url.get_secret_value()  # type: ignore[union-attr]
    try:
        for step, module in zip(STEPS, modules, strict=True):
            await step.apply(module, url, settings)
        await apply_grants(url)
    except psycopg.OperationalError:  # its text carries the host and user from the DSN
        raise StartupError(f"cannot connect to PostgreSQL at {env_name('pg_migrate_url')}") from None
    log.info("schema is up to date")


async def _serve() -> None:
    settings = load_settings()
    configure_logging(settings)
    await run(settings)


def main() -> None:
    run_main(_serve())


if __name__ == "__main__":
    main()
