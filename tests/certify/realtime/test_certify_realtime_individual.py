"""Individual use: the real-time path alone (shape C: bridge, Centrifugo, NATS, cache) is enough.

Every check in this suite ran with only those four configured: no PostgreSQL, Temporal, MinIO, model gateway or job API URL.
This check states it: one job event goes from NATS to a WebSocket client with nothing else in the configuration."""
import pytest
from realtime_kit import Client, Producer, run, seq_of

from aiplane.certify import ensure

pytestmark = pytest.mark.certify("individual")
NOT_NEEDED = ("postgres", "temporal", "minio", "jobs", "retrieval", "chat", "gateway")


def test_delivery_needs_only_nats_the_cache_and_centrifugo(wire, cfg, ids):
    ensure(not [k for k in {*cfg.urls, *cfg.options} if any(w in k for w in NOT_NEEDED)], "the configuration names a component this shape does not need")

    async def go():
        tenant, user, job = ids.new("t"), ids.new("u"), ids.new("j")
        async with Producer(wire) as prod:
            await prod.watch(tenant, job, user)
            c = Client(wire, user)
            await c.listen(tenant)
            await prod.emit(tenant, job, "completed", 100, seq=1)
            pub = (await c.take(1))[0]
            await c.close()
        return pub
    pub = run(go())
    ensure(seq_of(pub) == 1 and pub["data"]["type"] == "job.completed", "the event did not arrive")
