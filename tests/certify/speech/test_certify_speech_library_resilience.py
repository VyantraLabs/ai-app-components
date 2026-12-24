"""LIBRARY mode, FAKE engines: restarts and failures of the worker and of the publisher, with the store surviving.

"No lost or duplicated work" is proved by ids and counts: after a restart that replays the same offsets the store holds exactly one
row per offset, and every final reaches the durable channel exactly once per delivery that succeeded (clients deduplicate by segment_id).
The PostgreSQL variant (pg_url in the config, plus the chaos hook) restarts PostgreSQL under a writing transcriber.
"""
import asyncio

import pytest
from speech_kit import Rig, S, T, final, run

from aiplane.certify import ensure
from aiplane.realtime import InMemoryPublisher
from aiplane.speech import InMemorySegmentStore

pytestmark = pytest.mark.certify("resilience")
FINALS = [final(f"line {i}", i * 1000, i * 1000 + 900) for i in range(5)]


def ids(store):
    return [s.segment_id for s in run(store.list(T, S))]


def test_a_worker_that_dies_in_the_hold_republishes_after_restart_exactly_once_and_stores_no_duplicate():
    store, pub = InMemorySegmentStore(), InMemoryPublisher()

    async def dying():   # the loop is closed with the final still held: the process died
        rig = Rig([], store=store, publisher=pub, hold_s=30)
        await rig.tr.handle_result(T, S, FINALS[0])
    asyncio.run(dying())
    ensure(len(ids(store)) == 1, "a held final is not stored at once")
    ensure(not [m for m in pub.messages if m.type == "segment"], "a held final was published before the hold ended")
    restarted = Rig(FINALS[:1], store=store, publisher=pub)
    run(restarted.run())
    sent = [m.payload["segment_id"] for m in pub.messages if m.type == "segment"]
    ensure(sent == ids(store) and len(sent) == 1, "the final was not published exactly once after the restart")


def test_replaying_every_offset_after_a_restart_neither_duplicates_rows_nor_publishes_again():
    store, pub = InMemorySegmentStore(), InMemoryPublisher()
    run(Rig(FINALS, store=store, publisher=pub).run())
    before = ids(store)
    ensure(len(before) == 5 and len({*before}) == 5 and len([m for m in pub.messages if m.type == "segment"]) == 5, "positive control: first run")
    run(Rig(FINALS, store=store, publisher=pub).run())    # the same audio again
    ensure(ids(store) == before, "a replay changed the stored rows (lost or duplicated)")
    ensure(len([m for m in pub.messages if m.type == "segment"]) == 5, "a replay of acknowledged offsets published again")
    ensure(run(store.last_acked_offset_ms(T, S)) == 4900, "the acknowledged offset is not the last final's end")


class FlakyPublisher(InMemoryPublisher):
    def __init__(self):
        super().__init__()
        self.down = True

    async def publish(self, channel, type, payload, **kw):
        if self.down and type == "segment":
            raise ConnectionError("publisher down")
        await super().publish(channel, type, payload)


def test_a_publisher_outage_keeps_every_final_stored_unacknowledged_and_a_restart_delivers_each_once():
    store, pub = InMemorySegmentStore(), FlakyPublisher()
    with pytest.raises(ConnectionError):
        run(Rig(FINALS, store=store, publisher=pub).run())
    stored = ids(store)
    ensure(stored, "nothing stored during a publisher outage")
    ensure(run(store.last_acked_offset_ms(T, S)) == 0, "an unpublished final was acknowledged: a restart could not replay it")
    pub.down = False
    run(Rig(FINALS, store=store, publisher=pub).run())
    delivered = [m.payload["segment_id"] for m in pub.messages if m.type == "segment"]
    ensure(len(delivered) == 5 and len(set(delivered)) == 5, "after the outage not every final was delivered exactly once")
    ensure(len(ids(store)) == 5 and len(set(ids(store))) == 5, "rows lost or duplicated")
    ensure(set(delivered) == set(ids(store)), "delivered ids differ from stored ids")


def test_postgresql_restart_under_a_writing_transcriber_loses_and_duplicates_nothing(cfg, chaos):
    from aiplane.certify import NotCertifiable
    if not cfg.speech.pg_url:
        raise NotCertifiable("no speech.pg_url: no PostgreSQL the suite may write scratch sessions to")
    chaos.wait_ready("postgres", 5)
    import uuid

    from aiplane.speech.pgstore import PostgresSegmentStore
    tenant, session = f"certify-{uuid.uuid4().hex[:8]}", "restart"
    store = PostgresSegmentStore(cfg.speech.pg_url)
    script = [final(f"pg line {i}", i * 1000, i * 1000 + 900) for i in range(30)]

    async def go():
        pub = InMemoryPublisher()
        restarted = False
        for attempt in range(40):   # a worker that restarts and replays from its acknowledged offset until the audio is done
            rig = Rig(script, store=store, publisher=pub)
            try:
                task = asyncio.create_task(rig.run(tenant, session))
                if not restarted:
                    await asyncio.sleep(0.05)
                    restarted = True
                    await asyncio.to_thread(chaos.restart_dependency, "postgres")
                await task
                break
            except Exception:  # noqa: BLE001  the database was away: the worker restarts
                await asyncio.sleep(2)
        rows = await _retry(lambda: store.list(tenant, session))
        sent = [m.payload["segment_id"] for m in pub.messages if m.type == "segment"]
        await _retry(lambda: store.delete_pass(tenant, session, "live"))
        return rows, sent
    rows, sent = run(go())
    ensure(len(rows) == 30 and len({r.segment_id for r in rows}) == 30, "rows lost or duplicated after the PostgreSQL restart")
    ensure({r.text for r in rows} == {f"pg line {i}" for i in range(30)}, "the stored transcript differs from the audio")
    ensure(set(sent) == {r.segment_id for r in rows}, "a stored final was never delivered")


async def _retry(call, tries=30):
    for _ in range(tries):
        try:
            return await call()
        except Exception:  # noqa: BLE001
            await asyncio.sleep(2)
    raise AssertionError("PostgreSQL did not come back")
