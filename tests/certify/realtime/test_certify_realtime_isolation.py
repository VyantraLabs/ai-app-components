"""Isolation: a token opens one channel for one user, the bridge tells only the watchers of a job in that tenant, and names
built from ids with separators never collide. Every 'gets nothing' check ends with a good event the same client does get
(a positive control), and the bridge handles messages in order, so the good event arriving alone shows the earlier ones were dropped."""
import asyncio

import jwt
import pytest
import realtime_kit as kit
from realtime_kit import Client, Producer, refused, run, seq_of

from aiplane.certify import ensure

pytestmark = pytest.mark.certify("isolation")
OTHER_KEY = "some-other-key-of-32-bytes-long!!"


async def control_arrives_alone(prod, client, tenant, job, seq=1):
    """Publish the good event and require it to be the only message the client has."""
    await prod.emit(tenant, job, seq=seq)
    got = await client.take(1)
    await asyncio.sleep(1)
    ensure([seq_of(p) for p in got] == [seq] and not client.waiting(), "the client did not receive exactly the good event")


def test_a_subscription_token_opens_its_own_channel_only(wire, ids):
    async def go():
        tenant_a, tenant_b, user, job = ids.new("ta"), ids.new("tb"), ids.new("u"), ids.new("j")
        mine, theirs = kit.user_channel(tenant_a, user), kit.user_channel(tenant_b, user)
        async with Producer(wire) as prod:
            await prod.watch(tenant_a, job, user)
            await prod.watch(tenant_b, job, user)
            c = Client(wire, user)
            await c.open()
            token_a = wire.subscription_token(user, mine)
            ensure(refused(await c.subscribe(theirs, token_a)), "a token for tenant A's channel opened tenant B's channel (same user id)")
            # Centrifugo may close the connection on a mismatching token (observed: code 3500): open a new one for the control
            await c.close()
            c = Client(wire, user)
            await c.listen(tenant_a)
            await prod.emit(tenant_b, job, seq=9)
            await control_arrives_alone(prod, c, tenant_a, job)
            await c.close()
    run(go())


def test_a_token_for_another_user_does_not_open_that_users_channel(wire, ids):
    async def go():
        tenant, alice, bob, job = ids.new("t"), ids.new("u"), ids.new("u"), ids.new("j")
        bobs = kit.user_channel(tenant, bob)
        async with Producer(wire) as prod:
            await prod.watch(tenant, job, alice, bob)
            alices = kit.user_channel(tenant, alice)
            for what, token in (("issued to bob", wire.subscription_token(bob, bobs)), ("for alice's own channel", wire.subscription_token(alice, alices))):
                c = Client(wire, alice)   # a refused token may close the connection (observed: code 3500): one connection each
                await c.open()
                ensure(refused(await c.subscribe(bobs, token)), f"alice opened bob's channel with a token {what}")
                await c.close()
            c_alice, c_bob = Client(wire, alice), Client(wire, bob)
            await c_alice.listen(tenant)
            await c_bob.listen(tenant)
            await prod.emit(tenant, job, seq=1)
            ensure([seq_of(p) for p in await c_alice.take(1)] == [1] and [seq_of(p) for p in await c_bob.take(1)] == [1], "watchers did not each get their own copy")
            await c_alice.close()
            await c_bob.close()
    run(go())


def test_forged_and_misused_tokens_are_refused(wire, ids):
    async def go():
        tenant, user = ids.new("t"), ids.new("u")
        channel = kit.user_channel(tenant, user)
        forged = {"signed with another key": wire.subscription_token(user, channel, secret=OTHER_KEY),
                  "unsigned (alg none)": jwt.encode({"sub": user, "channel": channel}, None, algorithm="none"),
                  "a connection token (no channel claim)": wire.connection_token(user),
                  "expired": wire.subscription_token(user, channel, exp=1)}
        for what, token in forged.items():
            c = Client(wire, user)
            ensure("connect" in await c.open(), "the control connect failed")
            ensure(refused(await c.subscribe(channel, token)), f"subscribe accepted a token that is: {what}")
            await c.close()
        c = Client(wire, user)
        ensure(refused(await c.open(wire.connection_token(user, secret=OTHER_KEY))), "connect accepted a token signed with another key")
        await c.close()
        c = Client(wire, user)
        await c.open()
        ensure("subscribe" in await c.subscribe(channel), "the positive control (a proper token) was refused")
        await c.close()
    run(go())


def test_the_same_job_id_and_user_id_in_two_tenants_stay_apart(wire, ids):
    async def go():
        tenant_a, tenant_b, user, job = ids.new("ta"), ids.new("tb"), ids.new("u"), ids.new("j")
        async with Producer(wire) as prod:
            await prod.watch(tenant_a, job, user)
            await prod.watch(tenant_b, job, user)
            ca, cb = Client(wire, user), Client(wire, user)
            await ca.listen(tenant_a)
            await cb.listen(tenant_b)
            for n in range(3):
                await prod.emit(tenant_a, job, seq=100 + n)
            await prod.emit(tenant_b, job, seq=200)
            got_a, got_b = await ca.take(3), await cb.take(1)
            await asyncio.sleep(1)
            ensure([seq_of(p) for p in got_a] == [100, 101, 102] and [seq_of(p) for p in got_b] == [200], "a tenant received the other tenant's event, or lost its own")
            ensure(not ca.waiting() and not cb.waiting(), "an event arrived more than once")
            await ca.close()
            await cb.close()
    run(go())


def test_a_same_tenant_user_who_did_not_ask_gets_nothing(wire, ids):
    async def go():
        tenant, alice, bob, job, bobs_job = ids.new("t"), ids.new("u"), ids.new("u"), ids.new("j"), ids.new("j")
        async with Producer(wire) as prod:
            await prod.watch(tenant, job, alice)
            await prod.watch(tenant, bobs_job, bob)
            ca, cb = Client(wire, alice), Client(wire, bob)
            await ca.listen(tenant)
            await cb.listen(tenant)
            await prod.emit(tenant, job, seq=1)
            ensure([seq_of(p) for p in await ca.take(1)] == [1], "the positive control failed: alice did not get her own event")
            await control_arrives_alone(prod, cb, tenant, bobs_job, seq=2)
            ensure(not ca.waiting(), "alice received bob's event")
            await ca.close()
            await cb.close()
    run(go())


def test_user_and_session_channels_never_cross(wire, ids):
    """A client with a valid token for a session channel named like the user, in the same tenant, gets none of the user's job events."""
    async def go():
        tenant, user, job = ids.new("t"), ids.new("u"), ids.new("j")
        sess = kit.session_channel(tenant, user, "transcript")
        async with Producer(wire) as prod:
            await prod.watch(tenant, job, user)
            cu, cs = Client(wire, user), Client(wire, user)
            await cu.listen(tenant)
            await cs.open()
            ensure("subscribe" in await cs.subscribe(sess), "the control: the session channel with its own token was refused")
            ensure(refused(await cs.subscribe(kit.user_channel(tenant, user), wire.subscription_token(user, sess))), "a session channel token opened the user channel")
            await cs.close()
            cs = Client(wire, user)
            await cs.open()
            await cs.subscribe(sess)
            await control_arrives_alone(prod, cu, tenant, job)
            await asyncio.sleep(0.5)
            ensure(not cs.waiting(), "a job event reached a session channel")
            await cu.close()
            await cs.close()
    run(go())


def test_ids_that_look_like_names_do_not_collide(wire, ids):
    """users `u`, `u.v`, `u:v`, `u*`, `u>`, `u#`; tenants `t` and `t.user.u`: each gets only its own event."""
    async def go():
        r = ids.run
        parties = [(f"t{r}", f"u{r}"), (f"t{r}", f"u{r}.v"), (f"t{r}", f"u{r}:v"), (f"t{r}", f"u{r}*"), (f"t{r}", f"u{r}>"), (f"t{r}", f"u{r}#"),
                   (f"t{r}.user.u{r}", f"u{r}"), (f"t{r}.session.s", f"u{r}"), (f"t{r}", f"u{r}.user.x"), (f"t{r}", f"~u{r}")]
        async with Producer(wire) as prod:
            clients = []
            for n, (tenant, user) in enumerate(parties):
                await prod.watch(tenant, f"job{r}", user)
                c = Client(wire, user)
                await c.listen(tenant)
                clients.append(c)
            # the job id is shared on purpose: a distinct id per party would hide a collision in the watch record
            for n, (tenant, _) in enumerate(parties):
                await prod.emit(tenant, f"job{r}", seq=n)
            for n, c in enumerate(clients):
                got = [seq_of(p) for p in await c.take(1)]
                ensure(got == [n], f"party {n} received {got} instead of its own event")
            await asyncio.sleep(1.5)
            ensure(all(not c.waiting() for c in clients), "a party received another party's event")
            for c in clients:
                await c.close()
    run(go())
