"""Retrieval API process: hybrid search and outlines over HTTP. Run with `python -m aiplane.services.retrieval_api`."""
from __future__ import annotations

from fastapi import FastAPI

from ..retrieval.api import create_app
from . import compose
from .compose import Resources
from .correlation import add_correlation
from .health import add_health_routes
from .serve import run_api, run_main
from .settings import Settings

REQUIRED = ("config_path", "host_ports_path", "pg_url", "gateway_url")


async def build_app(settings: Settings) -> tuple[FastAPI, Resources]:
    if settings.mode == "production":
        settings.require(*REQUIRED)
    res = Resources(settings, service="retrieval-api")
    async with compose.closes_on_error(res):
        secrets = compose.build_secret_store(res)
        config = compose.load_platform_config(res)
        ports = await compose.build_host_ports(res, secrets)
        pool = await compose.open_pg_pool(res)
        llm = compose.build_llm(res)
        app = create_app(compose.build_retrieval(res, config, llm, pool, ports), ports.token_verifier)
        add_health_routes(app, res)
        add_correlation(app, "retrieval-api")
    return app, res


def main() -> None:
    run_main(run_api(build_app, "retrieval-api"))


if __name__ == "__main__":
    main()
