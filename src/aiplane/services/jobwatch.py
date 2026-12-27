"""Who asked for which job, so the bridge can tell the right user.

Why: `JobEvent` carries no user, and adding one would change a fixed contract. The job API is the
one place that knows who asked, so it records the requester in Redis and the bridge reads it back.
"""
from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable
from typing import Any

from ..core.models import Identity, content_hash
from ..core.ports import SessionAudience

log = logging.getLogger(__name__)

TTL_S = 7 * 24 * 3600

# One script, so no request sees the set between the token check and the SADD, and no key lacks a TTL.
# A new token means a new run of a reused job id: the watchers left by the earlier one go.
_RECORD = """
if ARGV[2] ~= '' and redis.call('GET', KEYS[2]) ~= ARGV[2] then
    redis.call('DEL', KEYS[1])
    redis.call('SET', KEYS[2], ARGV[2])
end
redis.call('SADD', KEYS[1], ARGV[1])
redis.call('SET', KEYS[3], ARGV[4])
redis.call('EXPIRE', KEYS[1], ARGV[3])
redis.call('EXPIRE', KEYS[2], ARGV[3])
redis.call('EXPIRE', KEYS[3], ARGV[3])
"""


def _key(tenant_id: str, job_id: str) -> str:
    # The hash tag puts this key and its ":start" sibling in one Redis Cluster slot. It is a digest
    # because an opaque id holding braces would otherwise change which part is hashed.
    return f"aiplane:jobwatch:{{{content_hash(tenant_id, job_id)[:32]}}}:{tenant_id}:{job_id}"


def remember(redis: Any, store: Any = None) -> Callable[[Identity, str, str | None], Awaitable[None]]:
    """`store` (optional, see `jobwatch_pg`) keeps the record durably; the cache alone loses it on a restart."""

    async def record(identity: Identity, job_id: str, start: str | None) -> None:
        if store is not None:  # first: if it fails the request fails and is retried whole
            await store.put(identity, job_id, start)
        key = _key(identity.tenant_id, job_id)
        # the identity's session is the job's session; "" marks a personal job
        await redis.eval(
            _RECORD, 3, key, f"{key}:start", f"{key}:session",
            identity.user_id, start or "", TTL_S, identity.session_id or "",
        )

    return record


def lookup(redis: Any, sessions: SessionAudience | None, store: Any = None) -> Callable[[str, str], Awaitable[list[str]]]:
    """Watchers of a job. A session job's watchers are cut to the session's audience now, so a
    member removed since the job began is told nothing; if that cannot be read, nobody is."""

    async def users(tenant_id: str, job_id: str) -> list[str]:
        key = _key(tenant_id, job_id)
        members = await redis.smembers(key)
        watchers = sorted(m.decode() if isinstance(m, bytes) else m for m in members)
        session = await redis.get(f"{key}:session")
        if store is not None:  # the cache may have lost part of the record (restart, eviction): merge the store's, same tenant
            found = await store.get(tenant_id, job_id)
            if found is not None:
                watchers = sorted({*watchers, *found[0]})
                session = found[1] if session is None else session
        if session is None:  # a job recorded before sessions were: its audience is unknown
            return []
        session = session.decode() if isinstance(session, bytes) else session
        if not session:
            return watchers
        if sessions is None:
            return []
        try:
            current = set(await sessions.audience(tenant_id, session))
        except Exception as exc:  # noqa: BLE001 - the host's port; its message may hold anything
            log.warning("job watchers not read tenant=%s error=%s", tenant_id, type(exc).__name__)
            return []
        return [u for u in watchers if u in current]

    return users
