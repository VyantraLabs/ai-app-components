"""Functional contract of the real-time path: connect and subscribe rules, what a job event looks like on the channel, what the
bridge ignores, ordering, fan-out, recovery after a dropped connection, odd ids, 1,000 connections.

Shape C has no public token or event endpoint: the suite plays the host (signs tokens with options.token_secret, records the
requester in the cache and publishes job events on NATS, as the job API does). Nothing here needs a chaos hook.
"""
import asyncio
import time

import pytest
import realtime_kit as kit
from realtime_kit import Client, Producer, refused, run, seq_of

from aiplane.certify import ensure

pytestmark = pytest.mark.certify("functional")
ODD_IDS = ["a.{r}", "a:{r}", "a*{r}", "a>{r}", "a#{r}", "a {r}", "~{r}", "é{r}", "a/{r}", "$a{r}", "@77", "@78", "@79", "@80", "@200"]


def test_connect_needs_a_valid_connection_token(wire, ids):
    async def go():
        user = ids.new("u")
        good = Client(wire, user)
        reply = await good.open()
        ensure("connect" in reply and reply["connect"].get("client"), "a valid connection token was not accepted")
        await good.close()
        for name, token in {
            "no token": None, "garbage": "not-a-jwt", "wrong key": wire.connection_token(user, secret="some-other-key-of-32-bytes-long!!"),
            "expired": wire.connection_token(user, iat=int(time.time()) - 700, exp=int(time.time()) - 100),
        }.items():
            c = Client(wire, user)
            reply = await c.open(token)
            ensure(refused(reply), f"connect was accepted with: {name}")
            await c.close()
    run(go())


def test_subscribe_needs_a_token_and_the_channel_is_recoverable(wire, ids):
    async def go():
        tenant, user = ids.new("t"), ids.new("u")
        c = Client(wire, user)
        await c.open()
        channel = kit.user_channel(tenant, user)
        ensure(refused(await c.subscribe(channel, None)), "subscribe without a token was accepted")
        reply = await c.subscribe(channel)
        sub = reply.get("subscribe")
        ensure(sub is not None, "subscribe with a valid token was refused")
        ensure(sub.get("recoverable") is True and sub.get("epoch"), "a durable user channel is not recoverable (history and positioning off?)")
        await c.close()
    run(go())


def test_job_events_arrive_on_the_users_channel_in_the_documented_shape(wire, ids):
    async def go():
        tenant, user, job = ids.new("t"), ids.new("u"), ids.new("j")
        async with Producer(wire) as prod:
            await prod.watch(tenant, job, user)
            c = Client(wire, user)
            await c.listen(tenant)
            await prod.emit(tenant, job, "progress", 40, detail={"stage": "embed"})
            await prod.emit(tenant, job, "completed", 100)
            await prod.emit(tenant, job, "failed", 7, detail={"error": "boom"})
            pubs = await c.take(3)
            await c.close()
        by_kind = {p["data"]["type"]: p for p in pubs}   # no ordering across kinds: progress is core NATS, completed and failed are durable
        ensure(set(by_kind) == {"job.progress", "job.completed", "job.failed"} and len(pubs) == 3, f"the three kinds did not each arrive once: {[p['data']['type'] for p in pubs]}")
        for kind, percent, detail in [("progress", 40, {"stage": "embed"}), ("completed", 100, {}), ("failed", 7, {"error": "boom"})]:
            pub = by_kind[f"job.{kind}"]
            data = pub["data"]
            ensure(set(data) == {"channel", "type", "payload", "ts"}, f"envelope fields are {sorted(data)}")
            ensure(data["channel"] == kit.user_channel(tenant, user) and pub["channel"] == data["channel"], "envelope channel is not the user's channel")
            ensure(data["type"] == f"job.{kind}" and isinstance(data["ts"], float), "type is not job.<kind> or ts is not a number")
            ensure(data["payload"] == {"job_id": job, "kind": kind, "percent": percent, "detail": detail}, "payload is not {job_id, kind, percent, detail}")
        offsets = [p["offset"] for p in pubs]
        ensure(offsets == list(range(offsets[0], offsets[0] + 3)), "stream offsets are not consecutive")
    run(go())


def test_a_stream_of_events_arrives_in_order_exactly_once(wire, ids):
    async def go():
        tenant, user, job = ids.new("t"), ids.new("u"), ids.new("j")
        async with Producer(wire) as prod:
            await prod.watch(tenant, job, user)
            c = Client(wire, user)
            await c.listen(tenant)
            for n in range(100):
                await prod.emit(tenant, job, "progress", n % 100, seq=n)
            pubs = await c.take(100, 30)
            ensure(not await kit.until(lambda: not c.pubs.empty(), 1.5), "more messages arrived than were published")
            await c.close()
        got = [seq_of(p) for p in pubs]
        ensure(got == list(range(100)), f"events were lost, duplicated or reordered: first out of place at index {next((i for i, s in enumerate(got) if s != i), None)}, sequence {got[:12]}")
    run(go())


def test_every_watcher_and_every_connection_of_a_user_gets_each_event_once(wire, ids):
    async def go():
        tenant, job = ids.new("t"), ids.new("j")
        watchers, bystander = [ids.new("u") for _ in range(3)], ids.new("u")
        async with Producer(wire) as prod:
            await prod.watch(tenant, job, *watchers)
            clients = [Client(wire, u) for u in watchers for _ in range(5)] + [Client(wire, bystander)]
            for c in clients:
                await c.listen(tenant)
            for n in range(5):
                await prod.emit(tenant, job, seq=n)
            for c in clients[:-1]:
                ensure([seq_of(p) for p in await c.take(5)] == list(range(5)), "a connection of a watcher missed or reordered events")
            await asyncio.sleep(1.5)
            ensure(all(not c.waiting() for c in clients), "a connection received an event twice, or a bystander received one")
            for c in clients:
                await c.close()
    run(go())


def test_what_the_bridge_ignores_never_reaches_a_client(wire, ids):
    """Each hostile input is followed by one good event; the client must see the good event alone (the bridge handles messages in order)."""
    async def go():
        tenant, user, job = ids.new("t"), ids.new("u"), ids.new("j")
        unwatched, other = ids.new("j"), ids.new("t")
        async with Producer(wire) as prod:
            await prod.watch(tenant, job, user)
            await prod.watch(other, job, user)   # a record under another tenant must not make this tenant's mismatch deliver
            c, c_other = Client(wire, user), Client(wire, user)
            await c.listen(tenant)
            await c_other.listen(other)
            await prod.emit(tenant, unwatched, seq=901)                                  # nobody asked for this job
            await prod.emit(tenant, job, seq=902, subject_tenant=other)                  # payload tenant differs from the subject's
            await prod.emit(other, job, seq=903, subject_tenant=tenant)                  # the same the other way round
            await prod.raw(kit.job_subject(tenant, job, "progress"), b"not json")
            await prod.raw(kit.job_subject(tenant, job, "progress"), b'["a", "list"]')
            await prod.raw(kit.job_subject(tenant, job, "progress"), b'{"tenant_id": "%b", "job_id": "%b"}' % (tenant.encode(), job.encode()))  # no kind
            await prod.raw(kit.job_subject(tenant, job, "progress"), b'{"tenant_id": "%b", "job_id": "%b", "kind": "cancelled"}' % (tenant.encode(), job.encode()))
            await prod.raw(f"ai.{kit.safe(tenant)}.session.{kit.safe(job)}.transcript", b'{"kind": "progress"}')
            await prod.raw(f"ai.{kit.safe(tenant)}.audit.x", b'{"kind": "progress"}')
            await prod.emit(tenant, job, seq=1)
            pubs = await c.take(1)
            await asyncio.sleep(1)
            extra = c.waiting() + c_other.waiting()
            await c.close()
            await c_other.close()
        ensure(extra == [], "an ignored input produced a message")
        ensure([seq_of(p) for p in pubs] == [1], "the good event did not arrive alone")
    run(go())


def test_a_dropped_connection_recovers_what_it_missed(wire, ids):
    async def go():
        tenant, user, job = ids.new("t"), ids.new("u"), ids.new("j")
        async with Producer(wire) as prod:
            await prod.watch(tenant, job, user)
            c = Client(wire, user)
            sub = await c.listen(tenant)
            await prod.emit(tenant, job, seq=0)
            first = (await c.take(1))[0]
            await c.close()
            for n in (1, 2, 3):
                await prod.emit(tenant, job, seq=n)
            await asyncio.sleep(1)
            c = Client(wire, user)
            await c.open()
            back = (await c.subscribe(kit.user_channel(tenant, user), recover=True, epoch=sub["epoch"], offset=first["offset"]))["subscribe"]
            await c.close()
        ensure(back.get("recovered") is True, "recovery was not reported as recovered")
        ensure([seq_of(p) for p in back.get("publications", [])] == [1, 2, 3], f"got {[seq_of(p) for p in back.get('publications', [])]} instead of [1, 2, 3]: the messages published while disconnected were not all recovered, once, in order")
    run(go())


def test_clients_cannot_publish_and_a_non_subscriber_cannot_read(wire, ids):
    async def go():
        tenant, user, job = ids.new("t"), ids.new("u"), ids.new("j")
        channel = kit.user_channel(tenant, user)
        async with Producer(wire) as prod:
            await prod.watch(tenant, job, user)
            sub, lurker = Client(wire, user), Client(wire, ids.new("u"))
            await sub.listen(tenant)
            await lurker.open()
            ensure(refused(await sub.rpc(publish={"channel": channel, "data": {"x": 1}})), "a subscriber could publish")
            ensure(refused(await lurker.rpc(publish={"channel": channel, "data": {"x": 1}})), "a connected non-subscriber could publish")
            await prod.emit(tenant, job, seq=1)
            await sub.take(1)
            for cmd in ({"history": {"channel": channel, "limit": 10}}, {"presence": {"channel": channel}}):
                ensure(refused(await lurker.rpc(**cmd)), f"a non-subscriber could read {next(iter(cmd))} of a user's channel")
            await asyncio.sleep(1)
            ensure(not sub.waiting(), "a refused client publish reached the channel")
            await sub.close()
            await lurker.close()
    run(go())


def test_a_connection_token_expires(wire, ids):
    async def go():
        user = ids.new("u")
        c = Client(wire, user)
        reply = await c.open(wire.connection_token(user, exp=int(time.time()) + 4))
        ensure("connect" in reply, "a short-lived token was refused at connect")
        try:
            await asyncio.wait_for(c.closed.wait(), 60)
        except TimeoutError:
            ensure(False, "the connection outlived its token by more than a minute (no refresh was offered)")
        await c.close()
    run(go())


@pytest.mark.parametrize("template", ODD_IDS)
def test_ids_with_separators_wildcards_and_any_length_still_deliver_once(wire, ids, template):
    async def go():
        tenant, user, job = ids.odd(template), ids.odd(template), ids.odd(template)
        async with Producer(wire) as prod:
            await prod.watch(tenant, job, user)
            c = Client(wire, user)
            await c.listen(tenant)
            await prod.emit(tenant, job, seq=7)
            pub = (await c.take(1))[0]
            await asyncio.sleep(0.5)
            extra = c.waiting()
            await c.close()
        ensure(seq_of(pub) == 7 and extra == [], "the event did not arrive exactly once")
        ensure(pub["channel"] == kit.user_channel(tenant, user), "the event arrived on a channel other than the documented name")
    run(go())


def test_one_thousand_connections_each_get_every_event_once(wire, ids, record_property):
    async def go():
        tenant, job, user = ids.new("t"), ids.new("j"), ids.new("u")
        count = 1000
        async with Producer(wire) as prod:
            await prod.watch(tenant, job, user)
            clients = [Client(wire, user) for _ in range(count)]
            sem = asyncio.Semaphore(50)

            async def join(c):
                async with sem:
                    await c.listen(tenant)
            started = time.monotonic()
            await asyncio.gather(*(join(c) for c in clients))
            joined = time.monotonic() - started
            for n in range(3):
                await prod.emit(tenant, job, seq=n)
            got = await asyncio.gather(*(c.take(3, 60) for c in clients))
            await asyncio.sleep(1.5)
            extras = sum(len(c.waiting()) for c in clients)
            await asyncio.gather(*(c.close() for c in clients))
        wrong = sum(1 for g in got if [seq_of(p) for p in g] != [0, 1, 2])
        ensure(wrong == 0, f"{wrong} of {count} connections missed, reordered or duplicated an event")
        ensure(extras == 0, "a connection received an event more than once")
        record_property("note", f"{count} connections joined in {joined:.0f}s, each received 3 of 3 events once")
    run(go())
