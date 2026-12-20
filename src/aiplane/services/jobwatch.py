"""Who asked for which job, so the bridge can tell the right user.

Why: `JobEvent` carries no user, and adding one would change a fixed contract. The job API is the
one place that knows who asked, so it records the requester in Redis and the bridge reads it back.
"""
from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any

from ..core.models import Identity, content_hash

TTL_S = 7 * 24 * 3600

# One script, so no request sees the set between the token check and the SADD, and no key lacks a TTL.
# A new token means a new run of a reused job id: the watchers left by the earlier one go.
_RECORD = """
if ARGV[2] ~= '' and redis.call('GET', KEYS[2]) ~= ARGV[2] then
    redis.call('DEL', KEYS[1])
    redis.call('SET', KEYS[2], ARGV[2])
end
redis.call('SADD', KEYS[1], ARGV[1])
redis.call('EXPIRE', KEYS[1], ARGV[3])
redis.call('EXPIRE', KEYS[2], ARGV[3])
"""


def _key(tenant_id: str, job_id: str) -> str:
    # The hash tag puts this key and its ":start" sibling in one Redis Cluster slot. It is a digest
    # because an opaque id holding braces would otherwise change which part is hashed.
    return f"aiplane:jobwatch:{{{content_hash(tenant_id, job_id)[:32]}}}:{tenant_id}:{job_id}"


def remember(redis: Any) -> Callable[[Identity, str, str | None], Awaitable[None]]:
    async def record(identity: Identity, job_id: str, start: str | None) -> None:
        key = _key(identity.tenant_id, job_id)
        await redis.eval(_RECORD, 2, key, f"{key}:start", identity.user_id, start or "", TTL_S)

    return record


def lookup(redis: Any) -> Callable[[str, str], Awaitable[list[str]]]:
    async def users(tenant_id: str, job_id: str) -> list[str]:
        members = await redis.smembers(_key(tenant_id, job_id))
        return sorted(m.decode() if isinstance(m, bytes) else m for m in members)

    return users
