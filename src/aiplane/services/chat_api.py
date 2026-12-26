"""Chat API process: agent turns with in-process retrieval. Run with `python -m aiplane.services.chat_api`."""
from __future__ import annotations

from fastapi import FastAPI

from ..agents.api import create_app
from . import compose
from .compose import Resources
from .correlation import add_correlation
from .health import add_health_routes
from .serve import run_api, run_main
from .settings import Settings

REQUIRED = ("config_path", "host_ports_path", "pg_url", "redis_url", "gateway_url")


async def build_app(settings: Settings) -> tuple[FastAPI, Resources]:
    if settings.mode == "production":
        settings.require(*REQUIRED)
    res = Resources(settings, service="chat-api")
    async with compose.closes_on_error(res):
        secrets = compose.build_secret_store(res)
        config = compose.load_platform_config(res)
        ports = await compose.build_host_ports(res, secrets)
        pool = await compose.open_pg_pool(res)
        limiter = compose.build_limiter(res, compose.open_redis(res))
        llm = compose.build_llm(res)
        retrieval = compose.build_retrieval(res, config, llm, pool, ports)
        connectors = await compose.build_connectors(res, secrets, pool)
        publisher = compose.build_publisher(res) if settings.centrifugo_api_url else None
        runtime = compose.build_agent_runtime(res, config, llm, limiter, retrieval, ports, connectors, publisher, pool)
        app = create_app(runtime, ports.token_verifier)
        add_health_routes(app, res)
        add_correlation(app, "chat-api")
    return app, res


def main() -> None:
    run_main(run_api(build_app, "chat-api"))


if __name__ == "__main__":
    main()
