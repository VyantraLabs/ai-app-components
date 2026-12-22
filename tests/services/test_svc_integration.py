"""Wiring against real services. Each test skips cleanly when its service is absent."""
from __future__ import annotations

import asyncio
import logging
import os
import shutil
import socket
import subprocess
import time
from collections.abc import Iterator

import httpx
import pytest
from pydantic import SecretStr
from support.pg import pg_admin_conninfo, pg_app_conninfo  # noqa: F401

from aiplane.agents.pgstore import PostgresConversationStore
from aiplane.core.bus import NatsBus
from aiplane.core.models import Identity
from aiplane.genflow.cache import PostgresActivityCache
from aiplane.genflow.pgstore import PostgresTreeStore
from aiplane.limiter import RedisTokenLimiter
from aiplane.services import chat_api, compose, jobwatch, migrate, retrieval_api
from aiplane.services.compose import Resources
from aiplane.services.health import readiness
from aiplane.services.settings import Settings

pytestmark = pytest.mark.integration
BEARER = {"Authorization": "Bearer dev-token"}


def client_for(app) -> httpx.AsyncClient:
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://svc")


# ------------------------------------------------------------------ PostgreSQL

@pytest.fixture(scope="module")
def migrated(pg_app_conninfo) -> str:  # noqa: F811
    settings = Settings(mode="dev", pg_migrate_url=SecretStr(pg_app_conninfo), embedding_dim=64)
    asyncio.run(migrate.run(settings))
    asyncio.run(migrate.run(settings))  # idempotent
    return pg_app_conninfo


async def test_migrate_creates_every_store_the_services_use(migrated):
    import psycopg

    async with await psycopg.AsyncConnection.connect(migrated) as conn:
        rows = await (await conn.execute("SELECT tablename FROM pg_tables WHERE schemaname = 'public'")).fetchall()
    tables = {r[0] for r in rows}
    assert {"ai_chunks", "ai_activity_cache", "ai_document_trees", "ai_conversations", "ai_connections",
            "ai_manifest_approvals", "ai_connector_audit", "ai_segments"} <= tables


async def test_retrieval_api_searches_real_postgres_and_reports_it_ready(dev_settings, migrated):
    app, res = await retrieval_api.build_app(dev_settings(pg_url=SecretStr(migrated)))
    async with client_for(app) as client:
        ready = await client.get("/readyz")
        assert ready.status_code == 200 and ready.json()["checks"] == {"pg": "ok"}
        assert not any(name.startswith("postgres") for name in ready.json()["in_memory"])
        found = await client.post("/v1/search", json={"query": "budget"}, headers=BEARER)
        assert found.status_code == 200 and found.json() == []
    await res.aclose()


@pytest.mark.usefixtures("session_member")
async def test_chat_api_persists_the_conversation_in_postgres(dev_settings, migrated):
    app, res = await chat_api.build_app(dev_settings(pg_url=SecretStr(migrated)))
    turn = {"conversation_id": "c-it", "session_id": "s1", "message": "what is the budget?", "persona_id": "risk"}
    async with client_for(app) as client:
        assert (await client.post("/v1/chat/turns", json=turn, headers=BEARER)).status_code == 200
    state = await PostgresConversationStore(migrated).load("t1", "u1", "c-it")
    assert [t.role for t in state.turns] == ["user", "assistant"]
    await res.aclose()


async def test_worker_deps_use_the_postgres_stores(dev_settings, migrated):
    res = Resources(dev_settings(pg_url=SecretStr(migrated)))
    deps = await compose.build_genflow_deps(res)
    assert isinstance(deps.cache, PostgresActivityCache) and isinstance(deps.trees, PostgresTreeStore)
    await deps.cache.put("svc-it-key", {"tenant_id": "t1", "v": 1})
    assert await deps.cache.get("svc-it-key") == {"tenant_id": "t1", "v": 1}
    assert await deps.transcripts.corrected_segments("t1", "s1") == []
    await res.aclose()


async def test_connector_stores_are_the_postgres_ones_and_isolate_tenants(dev_settings, migrated, m365_manifests):
    from aiplane.connectors.contracts import Connection
    from aiplane.connectors.pgstores import PostgresConnectionStore

    res = Resources(dev_settings(pg_url=SecretStr(migrated), connector_manifest_dir=m365_manifests))
    pool = await compose.open_pg_pool(res)
    connectors = await compose.build_connectors(res, compose.build_secret_store(res), pool)
    assert isinstance(connectors.connections, PostgresConnectionStore)
    mine = Connection(connection_id="c1", tenant_id="t-conn", connector="m365", version="1", secret_ref="ref/c1")
    await connectors.connections.put(mine)
    assert await connectors.connections.list("t-conn") == [mine]
    assert await connectors.connections.list("other-tenant") == []
    await res.aclose()


async def test_an_unreachable_postgres_does_not_stop_startup_and_readiness_reports_it(dev_settings, caplog):
    url = "postgresql://svc:pw-leaky@127.0.0.1:1/aiplane"
    app, res = await retrieval_api.build_app(dev_settings(pg_url=SecretStr(url)))
    async with client_for(app) as client:
        assert (await client.get("/healthz")).status_code == 200
        started = time.monotonic()
        ready = await client.get("/readyz")
    assert time.monotonic() - started < 4
    assert ready.status_code == 503 and ready.json()["checks"] == {"pg": "timeout"}
    await res.aclose()
    assert "pw-leaky" not in caplog.text and "pw-leaky" not in ready.text


# ------------------------------------------------------------------ Redis

@pytest.fixture(scope="module")
def redis_url() -> Iterator[str]:
    server = os.environ.get("AIPLANE_TEST_REDIS_URL")
    if server:
        yield server
        return
    binary = shutil.which("redis-server")
    if binary is None:
        pytest.skip("no redis-server available")
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    proc = subprocess.Popen(
        [binary, "--port", str(port), "--bind", "127.0.0.1", "--save", "", "--appendonly", "no"],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    try:
        for _ in range(50):
            try:
                socket.create_connection(("127.0.0.1", port), timeout=0.2).close()
                break
            except OSError:
                time.sleep(0.1)
        else:
            pytest.skip("redis-server did not start")
        yield f"redis://127.0.0.1:{port}/0"
    finally:
        proc.terminate()
        proc.wait(timeout=5)


async def test_redis_is_checked_for_readiness_and_backs_the_limiter_and_job_watch(dev_settings, redis_url):
    res = Resources(dev_settings(redis_url=SecretStr(redis_url)))
    client = compose.open_redis(res)
    assert (await readiness(res))[1]["checks"] == {"redis": "ok"} and res.in_memory == []
    limiter = compose.build_limiter(res, client)
    assert isinstance(limiter, RedisTokenLimiter) and await limiter.reserve("t1", "m", 10) == 0
    class Members:
        async def audience(self, tenant_id, session_id):
            return ["u1"]  # u2 left the session

    remember = jobwatch.remember(client)
    await remember(Identity(tenant_id="t1", user_id="u1"), "t1:agenda:k1", "start-1")
    assert await jobwatch.lookup(client, Members())("t1", "t1:agenda:k1") == ["u1"]  # a personal job: all watchers
    await remember(Identity(tenant_id="t1", user_id="u1", session_id="s1"), "t1:agenda:k2", "start-2")
    await remember(Identity(tenant_id="t1", user_id="u2", session_id="s1"), "t1:agenda:k2", "start-2")
    assert await jobwatch.lookup(client, Members())("t1", "t1:agenda:k2") == ["u1"]  # u2 filtered out
    assert await jobwatch.lookup(client, None)("t1", "t1:agenda:k2") == []
    await res.aclose()


async def test_the_server_flavour_is_reported_and_the_job_watch_keys_share_one_slot(dev_settings, redis_url, caplog):
    from redis.crc import key_slot

    res = Resources(dev_settings(redis_url=SecretStr(redis_url)))
    client = compose.open_redis(res)
    info = await client.info("server")
    flavour = "valkey" if "valkey_version" in info else "redis"
    version = info["valkey_version"] if flavour == "valkey" else info["redis_version"]
    with caplog.at_level("INFO"):
        logging.getLogger(__name__).info("redis-compatible server under test: %s %s", flavour, version)
    assert f"server under test: {flavour} {version}" in caplog.text
    key = jobwatch._key("t1", "t1:agenda:k1")
    assert key_slot(key.encode()) == key_slot(f"{key}:start".encode()) == key_slot(f"{key}:session".encode())
    await res.aclose()


async def test_an_unreachable_redis_is_reported_by_readiness_not_by_startup(dev_settings):
    res = Resources(dev_settings(redis_url=SecretStr("redis://:pw-leaky@127.0.0.1:1/0")))
    compose.open_redis(res)
    code, body = await readiness(res)
    assert code == 503 and body["checks"] == {"redis": "failed"} and "pw-leaky" not in str(body)
    await res.aclose()


# ------------------------------------------------------------------ NATS and Temporal

async def test_nats_queue_group_delivers_each_message_to_one_replica(dev_settings):
    url = os.environ.get("AIPLANE_TEST_NATS_URL")
    if not url:
        pytest.skip("set AIPLANE_TEST_NATS_URL to run against a NATS server")
    res = Resources(dev_settings(nats_url=SecretStr(url)))
    publisher = await compose.connect_bus(res)
    assert isinstance(publisher, NatsBus) and (await readiness(res))[1]["checks"] == {"nats": "ok"}
    replicas, got = [await NatsBus.connect(url) for _ in range(2)], []

    async def handler(subject, payload):
        got.append(payload["n"])

    for replica in replicas:
        await replica.subscribe("ai.", handler, queue="aiplane-bridge-it")
    for replica in replicas:
        await replica.flush(1.0)
    for n in range(10):
        await publisher.publish(f"ai.t1.job.j{n}.progress", {"n": n})
    await publisher.flush(1.0)
    await asyncio.sleep(0.5)
    assert sorted(got) == list(range(10))  # shared, not duplicated
    for replica in replicas:
        await replica.close()
    await res.aclose()


async def test_temporal_readiness_against_a_real_server(dev_settings):
    address = os.environ.get("AIPLANE_TEST_TEMPORAL_ADDRESS")
    if not address:
        pytest.skip("set AIPLANE_TEST_TEMPORAL_ADDRESS to run against a Temporal server")
    res = Resources(dev_settings(temporal_address=address))
    await compose.connect_temporal(res)
    assert (await readiness(res))[1]["checks"] == {"temporal": "ok"}
