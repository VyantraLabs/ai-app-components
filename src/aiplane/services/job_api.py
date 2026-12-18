"""Job API process: start, inspect and cancel generation jobs. Run with `python -m aiplane.services.job_api`."""
from __future__ import annotations

from fastapi import FastAPI
from temporalio.client import Client

from ..genflow.api import create_app
from . import compose, jobwatch
from .compose import Resources
from .health import add_health_routes
from .serve import run_api, run_main
from .settings import Settings

REQUIRED = ("host_ports_path", "temporal_address", "redis_url")


async def build_app(settings: Settings, *, temporal: Client | None = None) -> tuple[FastAPI, Resources]:
    """`temporal` is the one test seam: Temporal has no in-memory stand-in."""
    if settings.mode == "production":
        settings.require(*REQUIRED)
    res = Resources(settings)
    async with compose.closes_on_error(res):
        secrets = compose.build_secret_store(res)
        ports = await compose.build_host_ports(res, secrets)
        redis = compose.open_redis(res)
        client = temporal if temporal is not None else await compose.connect_temporal(res)
        on_created = jobwatch.remember(redis) if redis is not None else None
        app = create_app(client, ports.token_verifier, on_job_created=on_created)
        add_health_routes(app, res)
    return app, res


def main() -> None:
    run_main(run_api(build_app))


if __name__ == "__main__":
    main()
