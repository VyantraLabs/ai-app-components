"""The 'who asked' record outlives a cache restart: it is also written to a durable store and read back on a cache miss."""
from __future__ import annotations

import fakeredis

from aiplane.core.models import Identity
from aiplane.services import jobwatch


class MemoryStore:
    """Stands in for the PostgreSQL store: rows keyed by tenant, a lookup never crosses tenants."""

    def __init__(self):
        self.rows: dict[tuple[str, str], dict] = {}

    async def put(self, identity, job_id, start):
        row = self.rows.setdefault((identity.tenant_id, job_id), {"users": set(), "start": "", "session": ""})
        if start and row["start"] != start:
            row["users"].clear()
            row["start"] = start
        row["users"].add(identity.user_id)
        row["session"] = identity.session_id or ""

    async def get(self, tenant_id, job_id):
        row = self.rows.get((tenant_id, job_id))
        return None if row is None else (sorted(row["users"]), row["session"])


async def test_a_job_watched_before_the_cache_was_emptied_still_names_its_user():
    cache, store = fakeredis.FakeAsyncRedis(), MemoryStore()
    await jobwatch.remember(cache, store)(Identity(tenant_id="t1", user_id="u1"), "j1", "s")
    await cache.flushall()  # the cache restarted without its data
    assert await jobwatch.lookup(cache, None, store)("t1", "j1") == ["u1"]


async def test_a_record_is_only_resolved_with_its_own_tenant():
    cache, store = fakeredis.FakeAsyncRedis(), MemoryStore()
    await jobwatch.remember(cache, store)(Identity(tenant_id="t1", user_id="u1"), "j1", None)
    await cache.flushall()
    assert await jobwatch.lookup(cache, None, store)("t2", "j1") == []


async def test_a_session_job_read_from_the_store_is_still_cut_to_the_audience():
    cache, store = fakeredis.FakeAsyncRedis(), MemoryStore()
    for user in ("u1", "u2"):
        await jobwatch.remember(cache, store)(Identity(tenant_id="t1", user_id=user, session_id="s1"), "j1", None)
    await cache.flushall()

    class Audience:
        async def audience(self, tenant_id, session_id):
            return ["u2"]

    assert await jobwatch.lookup(cache, Audience(), store)("t1", "j1") == ["u2"]


async def test_without_a_store_behaviour_is_unchanged():
    cache = fakeredis.FakeAsyncRedis()
    await jobwatch.remember(cache)(Identity(tenant_id="t1", user_id="u1"), "j1", None)
    await cache.flushall()
    assert await jobwatch.lookup(cache, None)("t1", "j1") == []


async def test_watchers_the_cache_lost_are_merged_with_the_new_ones_from_the_store():
    cache, store = fakeredis.FakeAsyncRedis(), MemoryStore()
    await jobwatch.remember(cache, store)(Identity(tenant_id="t1", user_id="u1"), "j1", None)
    await cache.flushall()  # restart: the cache forgot u1
    await jobwatch.remember(cache, store)(Identity(tenant_id="t1", user_id="u2"), "j1", None)  # u2 submits the same key
    assert await jobwatch.lookup(cache, None, store)("t1", "j1") == ["u1", "u2"]
