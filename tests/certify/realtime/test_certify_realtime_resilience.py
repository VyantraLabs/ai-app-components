"""Resilience: kill the bridge, Centrifugo, restart NATS and the cache while events flow. Every delivery is recorded raw
(offset and sequence number), so 'no lost or duplicated work' is a count, not an impression.

Each disturbance is run once (a module fixture) and several checks read its record. What is promised and what is only measured:
- what was published while everything was healthy, before and after the disturbance, arrives exactly once and in order;
- a duplicate anywhere fails;
- events published WHILE a hop is down are checked separately and strictly: NATS core and the bridge keep nothing, so a
  deployment without a replay path fails those checks, and that is a finding, not a flake.
Without a chaos hook every check here is "not certified".
"""
import asyncio
import time
from dataclasses import dataclass, field

import pytest
import realtime_kit as kit
from realtime_kit import Client, Listener, Producer, run, seq_of, until

from aiplane.certify import ensure

pytestmark = pytest.mark.certify("resilience")
PRE, POST = [1, 2, 3], [4, 5, 6]
DURING = [10, 11]


@dataclass
class Record:
    listeners: list = field(default_factory=list)
    emitted: dict = field(default_factory=dict)   # seq -> monotonic time of the publish
    marks: dict = field(default_factory=dict)


def dups(listener) -> list[int]:
    seen, out = set(), []
    for _, s in listener.got:
        if s in seen:
            out.append(s)
        seen.add(s)
    return out


async def storm(wire, ids, chaos, cfg, target: str, clients: int) -> Record:
    """`clients` listeners, each with its own job. Rounds PRE, then the target is killed and rounds DURING go out at +1s and +3s,
    then POST once it is ready and every listener is back."""
    rec = Record()
    tenant = ids.new("t")
    users = [ids.new("u") for _ in range(clients)]
    jobs = [ids.new("j") for _ in range(clients)]
    async with Producer(wire) as prod:
        for u, j in zip(users, jobs):
            await prod.watch(tenant, j, u)
        rec.listeners = [Listener(wire, tenant, u).start() for u in users]
        ensure(await until(lambda: all(L.connects >= 1 for L in rec.listeners), 60), "the listeners did not all connect before the disturbance")

        async def round_(seq):
            await asyncio.gather(*(prod.emit(tenant, j, seq=seq) for j in jobs))
            rec.emitted[seq] = time.monotonic()

        for seq in PRE:
            await round_(seq)
        ensure(await until(lambda: all(len(L.got) >= 3 for L in rec.listeners), 60), "the events before the disturbance did not all arrive")
        rec.marks["kill"] = time.monotonic()
        await asyncio.to_thread(chaos.kill_pod, target)
        await asyncio.sleep(1)
        await round_(DURING[0])
        await asyncio.sleep(2)
        await round_(DURING[1])
        await asyncio.to_thread(chaos.wait_ready, target)
        rec.marks["ready"] = time.monotonic()
        back = await until(lambda: all(L.connects >= 2 for L in rec.listeners), cfg.recovery_s)
        rec.marks["all_back"] = time.monotonic() if back else None
        for seq in POST:
            await round_(seq)
        await until(lambda: all(set(POST) <= set(L.seqs()) for L in rec.listeners), 60)
        await asyncio.sleep(2)   # a duplicate would arrive about now
        for L in rec.listeners:
            await L.stop()
    return rec


@pytest.fixture(scope="module")
def centrifugo_storm(wire, ids_module, chaos, cfg):
    chaos.wait_ready("centrifugo", 5)
    return run(storm(wire, ids_module, chaos, cfg, "centrifugo", 200))


@pytest.fixture(scope="module")
def ids_module():
    return kit.Ids()


def test_a_centrifugo_restart_and_reconnect_storm_loses_and_duplicates_nothing(centrifugo_storm, cfg, record_property):
    rec = centrifugo_storm
    ensure(rec.marks["all_back"] is not None, f"200 clients were not all reconnected within {cfg.recovery_s:.0f}s of the restart")
    healthy = [[s for s in L.seqs() if s not in DURING] for L in rec.listeners]
    bad = [i for i, got in enumerate(healthy) if got != PRE + POST]
    ensure(not bad, f"{len(bad)} of {len(healthy)} clients did not get exactly {PRE + POST} once and in order")
    ensure(not [i for i, L in enumerate(rec.listeners) if dups(L)], "a client received an event twice")
    flags = [r for L in rec.listeners for r in L.recovered[1:]]
    record_property("note", f"200 clients back {rec.marks['all_back'] - rec.marks['kill']:.0f}s after the kill; reconnects recovered={flags.count(True)} not recovered={flags.count(False)}")


def test_recovery_after_a_centrifugo_restart_is_reported_as_recovered(centrifugo_storm):
    flags = [r for L in centrifugo_storm.listeners for r in L.recovered[1:]]
    ensure(flags and all(flags), f"{flags.count(False)} reconnects after the restart were not recovered: the durable history did not survive the restart")


def test_events_published_while_centrifugo_is_down_are_delivered(centrifugo_storm):
    """Strict: the bridge retries a publish 3 times over under a second, then drops the notification; nothing replays it."""
    missing = sum(1 for L in centrifugo_storm.listeners if not set(DURING) <= set(L.seqs()))
    ensure(missing == 0, f"{missing} of 200 clients never received the events published while Centrifugo was down (lost, not replayed)")


@dataclass
class Stream:
    emitted: list = field(default_factory=list)   # (seq, monotonic)
    listener: Listener | None = None
    marks: dict = field(default_factory=dict)


async def stream(wire, ids, chaos, cfg, target: str) -> Stream:
    """One listener; seq 0,1,2... published every 50 ms across a kill of `target` and 10 s after it is ready."""
    out = Stream()
    tenant, user, job = ids.new("t"), ids.new("u"), ids.new("j")
    async with Producer(wire) as prod:
        await prod.watch(tenant, job, user)
        out.listener = Listener(wire, tenant, user).start()
        ensure(await until(lambda: out.listener.connects >= 1, 30), "the listener did not connect")
        stop = asyncio.Event()

        async def emitter():
            n = 0
            while not stop.is_set():
                await prod.emit(tenant, job, seq=n)
                out.emitted.append((n, time.monotonic()))
                n += 1
                await asyncio.sleep(0.05)

        task = asyncio.create_task(emitter())
        await asyncio.sleep(4)
        out.marks["kill"] = time.monotonic()
        await asyncio.to_thread(chaos.kill_pod, target)
        await asyncio.to_thread(chaos.wait_ready, target)
        out.marks["ready"] = time.monotonic()
        await asyncio.sleep(10)
        stop.set()
        await task
        last = out.emitted[-1][0]
        await until(lambda: last in out.listener.seqs(), 15)
        await asyncio.sleep(1.5)
        await out.listener.stop()
    return out


@pytest.fixture(scope="module")
def bridge_kill(wire, ids_module, chaos, cfg):
    chaos.wait_ready("bridge", 5)
    return run(stream(wire, ids_module, chaos, cfg, "bridge"))


def test_killing_the_bridge_mid_stream_duplicates_nothing_and_resumes(bridge_kill, record_property):
    got, rec = bridge_kill.listener.seqs(), bridge_kill
    ensure(not dups(rec.listener), "an event was delivered twice")
    ensure(got == sorted(got), "events arrived out of order")
    before = [s for s, t in rec.emitted if t < rec.marks["kill"] - 1]
    after = [s for s, t in rec.emitted if t > rec.marks["ready"] + 5]
    ensure(before and set(before) <= set(got), "events published while the bridge was healthy, before the kill, were lost")
    ensure(after and set(after) <= set(got), "the bridge did not resume: events published 5s after it was ready were lost")
    lost = [s for s, _ in rec.emitted if s not in set(got)]
    record_property("note", f"{len(rec.emitted)} published, {len(got)} delivered once each, {len(lost)} lost while the bridge was down "
                            f"({rec.marks['ready'] - rec.marks['kill']:.0f}s from kill to ready)")


def test_events_published_while_the_bridge_is_down_are_delivered(bridge_kill):
    """Strict: NATS core keeps nothing for a subscriber that is not there (a JetStream consumer would)."""
    lost = [s for s, _ in bridge_kill.emitted if s not in set(bridge_kill.listener.seqs())]
    ensure(not lost, f"{len(lost)} of {len(bridge_kill.emitted)} events published during the bridge outage never arrived (no replay path)")


def test_restarting_nats_resumes_delivery_without_duplicates(wire, ids, chaos, cfg, record_property):
    chaos.wait_ready("nats", 5)

    async def go():
        tenant, user, job = ids.new("t"), ids.new("u"), ids.new("j")
        async with Producer(wire) as prod:
            await prod.watch(tenant, job, user)
            listener = Listener(wire, tenant, user).start()
            ensure(await until(lambda: listener.connects >= 1, 30), "the listener did not connect")
            for seq in PRE:
                await prod.emit(tenant, job, seq=seq)
            ensure(await until(lambda: len(listener.got) >= 3, 20), "events before the restart did not arrive")
            await asyncio.to_thread(chaos.restart_dependency, "nats")
            resumed = await kit.wait_delivering(prod, tenant, job, listener, 100, cfg.recovery_s)   # events before the bridge resubscribed are the outage's
            for seq in range(200, 205):
                await prod.emit(tenant, job, seq=seq)
            ensure(await until(lambda: set(range(200, 205)) <= set(listener.seqs()), 20), "events after the bridge resubscribed were lost")
            await asyncio.sleep(2)
            await listener.stop()
        got = listener.seqs()
        ensure(not dups(listener), "an event was delivered twice")
        ensure(got[:3] == PRE, "the events before the restart were lost or reordered")
        ensure(got == sorted(got), "events arrived out of order")
        return resumed
    record_property("note", f"delivery resumed {run(go()):.0f}s after NATS was ready")


async def cache_restart(wire, ids, chaos, cfg) -> dict:
    """A client offline across a cache restart, and a job started before it. Returns what was observed."""
    tenant, user, job = ids.new("t"), ids.new("u"), ids.new("j")
    channel = kit.user_channel(tenant, user)
    out: dict = {}
    async with Producer(wire) as prod:
        await prod.watch(tenant, job, user)
        c = Client(wire, user)
        sub = await c.listen(tenant)
        await prod.emit(tenant, job, seq=1)
        seen = (await c.take(1))[0]
        await c.close()
        for seq in (2, 3):
            await prod.emit(tenant, job, seq=seq)
        await asyncio.sleep(1)
        await asyncio.to_thread(chaos.restart_dependency, "cache")
        await prod.__aexit__(None, None, None)   # the producer's cache connection died with the restart
        await prod.__aenter__()
        deadline, back = time.monotonic() + cfg.recovery_s, None
        while back is None and time.monotonic() < deadline:
            c = Client(wire, user)
            try:
                if "connect" in await c.open():
                    back = (await c.subscribe(channel, recover=True, epoch=sub["epoch"], offset=seen["offset"])).get("subscribe")
            except OSError:
                pass
            await c.close()
            await asyncio.sleep(1)
        ensure(back is not None, f"subscribe did not work again within {cfg.recovery_s:.0f}s of the cache being ready")
        out["recovered"], out["missed"] = bool(back.get("recovered")), [seq_of(p) for p in back.get("publications", [])]
        listener = Listener(wire, tenant, user).start()
        ensure(await until(lambda: listener.connects >= 1, 30), "the listener did not connect after the restart")
        await prod.emit(tenant, job, seq=4)   # no new record: the one written before the restart must still be there
        out["watch_kept"] = await until(lambda: 4 in listener.seqs(), 10)
        await prod.watch(tenant, job, user)
        for seq in (5, 6, 7):
            await prod.emit(tenant, job, seq=seq)
        out["resumed"] = await until(lambda: {5, 6, 7} <= set(listener.seqs()), 30)
        await asyncio.sleep(1.5)
        await listener.stop()
        out["dups"] = dups(listener)
    return out


@pytest.fixture(scope="module")
def cache_run(wire, ids_module, chaos, cfg):
    chaos.wait_ready("cache", 5)
    return run(cache_restart(wire, ids_module, chaos, cfg))


def test_after_a_cache_restart_a_missed_message_is_recovered_or_reported_lost(cache_run, record_property):
    """Documented contract (docs/REALTIME.md, client rule 3): `recovered: false` tells the client to refetch. Silent loss is the failure."""
    if cache_run["recovered"]:
        ensure(cache_run["missed"] == [2, 3], "the client was told it recovered, but the messages published while it was offline are not all there")
        record_property("note", "the history survived the cache restart: both missed messages recovered")
    else:
        record_property("note", "the history did not survive the cache restart: the client was told recovered=false and must refetch")


def test_a_job_started_before_a_cache_restart_still_notifies_its_user(cache_run):
    """Strict: the 'who asked' record has a 7-day TTL, so it is meant to outlive a cache restart (needs a persistent cache)."""
    ensure(cache_run["watch_kept"], "the job's 'who asked' record did not survive the cache restart: the user's notifications were silently dropped")


def test_delivery_resumes_after_a_cache_restart_exactly_once(cache_run):
    ensure(cache_run["resumed"], "events published after the record was written again did not arrive")
    ensure(not cache_run["dups"], "an event was delivered twice")
