"""Upgrade: the old version with a durable channel's history and a running job's watch record in place, then the current one.
After it: the missed messages are recovered once, a job started before the upgrade still notifies its user (no new record
written), and delivery is exactly once."""
import asyncio
import time

import pytest
import realtime_kit as kit
from realtime_kit import Client, Listener, Producer, run, seq_of, until, wait_delivering

from aiplane.certify import ensure

pytestmark = pytest.mark.certify("upgrade")


def test_history_and_running_jobs_survive_an_upgrade(wire, ids, upgrade, cfg, record_property):
    async def go():
        tenant, user, job = ids.new("t"), ids.new("u"), ids.new("j")
        channel = kit.user_channel(tenant, user)
        await asyncio.to_thread(upgrade.prepare_old)   # installs the old version; NotCertifiable without the hook
        async with Producer(wire) as prod:
            await prod.watch(tenant, job, user)
            c = Client(wire, user)
            deadline = time.monotonic() + cfg.recovery_s
            while True:   # the old version may still be starting
                try:
                    sub = await c.listen(tenant)
                    break
                except (OSError, AssertionError):
                    ensure(time.monotonic() < deadline, "the old version did not accept a subscription")
                    await asyncio.sleep(2)
                    c = Client(wire, user)
            await prod.emit(tenant, job, seq=1)
            await prod.emit(tenant, job, seq=2)
            last = (await c.take(2))[-1]
            await c.close()
            await prod.emit(tenant, job, seq=3)   # while offline, before the upgrade
            await asyncio.sleep(1)
            await asyncio.to_thread(upgrade.upgrade)
            deadline, back = time.monotonic() + cfg.recovery_s, None
            while back is None and time.monotonic() < deadline:
                c = Client(wire, user)
                try:
                    if "connect" in await c.open():
                        back = (await c.subscribe(channel, recover=True, epoch=sub["epoch"], offset=last["offset"])).get("subscribe")
                except OSError:
                    pass
                await c.close()
                await asyncio.sleep(1)
            ensure(back is not None, "no subscription after the upgrade")
            ensure(back.get("recovered") is True and [seq_of(p) for p in back.get("publications", [])] == [3],
                   "the message published before the upgrade was not recovered exactly once")
            listener = Listener(wire, tenant, user).start()
            ensure(await until(lambda: listener.connects >= 1, 30), "the listener did not connect after the upgrade")
            took = await wait_delivering(prod, tenant, job, listener, 100, cfg.recovery_s)   # the record written before the upgrade is the only one
            for seq in (200, 201, 202):
                await prod.emit(tenant, job, seq=seq)
            ensure(await until(lambda: {200, 201, 202} <= set(listener.seqs()), 20), "events after the upgrade were lost")
            await asyncio.sleep(1.5)
            await listener.stop()
        got = listener.seqs()
        ensure(len(got) == len(set(got)), "an event was delivered twice")
        return took
    record_property("note", f"history recovered once; a job started before the upgrade notified its user {run(go()):.0f}s after it")
