"""JetStream for the final job events only: filters, stream rules, consumer acks. Fakes; no NATS."""
from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace

import pytest
from nats.js.errors import NotFoundError

from aiplane.core import durable
from aiplane.core.events import job_subject, session_subject


def stream(name, subjects, max_age):
    return SimpleNamespace(config=SimpleNamespace(name=name, subjects=subjects, max_age=max_age))


class FakeJs:
    def __init__(self, streams=()):
        self.streams = {s.config.name: s for s in streams}
        self.added, self.consumers = [], []

    async def streams_info(self, offset=0):
        return list(self.streams.values())[offset:]

    async def stream_info(self, name):
        if name not in self.streams:
            raise NotFoundError
        return self.streams[name]

    async def add_stream(self, config):
        self.added.append(config)

    async def add_consumer(self, stream, config):
        self.consumers.append((stream, config))


def match(pattern, subject):
    return durable.covers(pattern, subject)


def test_the_filter_takes_final_kinds_and_leaves_progress_and_sessions():
    filters = durable.durable_filters()
    for kind in ("completed", "failed"):
        assert any(match(f, job_subject("any-tenant", "any-job", kind)) for f in filters)
    assert not any(match(f, job_subject("any-tenant", "any-job", "progress")) for f in filters)
    assert not any(durable.overlaps(f, durable.session_filter()) for f in filters)
    assert match(durable.session_filter(), session_subject("t", "s", "transcript"))


@pytest.mark.parametrize(("a", "b", "expected"), [
    ("ai.*.session.>", "ai.t.session.s.x", True),
    ("ai.*.session.>", "ai.*.job.*.completed", False),
    (">", "ai.*.session.>", True),
    ("ai.*.job.*.completed", "ai.*.job.*.failed", False),
    ("ai.*.job.>", "ai.*.job.*.failed", True),
])
def test_overlap(a, b, expected):
    assert durable.overlaps(a, b) is expected


async def test_a_missing_stream_is_created_with_the_architect_limits():
    js = FakeJs()
    await durable.ensure_stream(js)
    (cfg,) = js.added
    assert cfg.name == "AIPLANE_DURABLE_EVENTS"
    assert cfg.subjects == durable.durable_filters()
    assert (cfg.max_age, cfg.max_bytes, cfg.duplicate_window, cfg.num_replicas) == (3600, 512 * 1024 * 1024, 300, 1)
    assert (cfg.retention.value, cfg.storage.value, cfg.discard.value) == ("limits", "file", "old")


async def test_an_existing_stream_that_covers_the_filters_is_used():
    js = FakeJs([stream(durable.STREAM, ["ai.*.job.>"], 3600)])
    await durable.ensure_stream(js)
    assert js.added == []


async def test_an_existing_stream_that_does_not_cover_them_stops_start_up():
    js = FakeJs([stream(durable.STREAM, ["ai.*.job.*.completed"], 3600)])
    with pytest.raises(durable.DurableStreamError, match="does not cover"):
        await durable.ensure_stream(js)


@pytest.mark.parametrize("age", [601, 3600, 0, None])
async def test_a_stream_over_session_subjects_older_than_600s_stops_start_up(age):
    js = FakeJs([stream("someone-elses", ["ai.*.session.*.transcript"], age)])
    with pytest.raises(durable.DurableStreamError, match="max_age"):
        await durable.ensure_stream(js)
    assert js.added == []


async def test_a_session_stream_of_600s_or_less_is_allowed():
    await durable.ensure_stream(FakeJs([stream("t", ["ai.*.session.>"], 600)]))


async def test_a_wide_stream_over_everything_old_stops_start_up():
    with pytest.raises(durable.DurableStreamError):
        await durable.ensure_stream(FakeJs([stream("all", [">"], 86400)]))


class Msg:
    def __init__(self, payload):
        self.subject = "s"
        self.data = payload if isinstance(payload, bytes) else json.dumps(payload).encode()
        self.log = []

    async def ack(self):
        self.log.append("ack")

    async def nak(self, delay=None):
        self.log.append(("nak", delay))


async def test_a_handled_message_is_acked_a_failed_one_naked_after_2s_and_junk_dropped():
    seen = []

    async def handler(subject, payload):
        seen.append(payload)
        if payload.get("fail"):
            raise RuntimeError("centrifugo down")

    ok, bad, junk = Msg({"a": 1}), Msg({"fail": True}), Msg(b"[1]")
    consumer = durable.DurableConsumer(SimpleNamespace(), handler)
    for m in (ok, bad, junk):
        await consumer._one(m)
    assert ok.log == ["ack"]
    assert bad.log == [("nak", 2)]
    assert junk.log == ["ack"] and len(seen) == 2


async def test_the_consumer_is_durable_explicit_ack_with_the_architect_limits():
    class Sub:
        async def fetch(self, n, timeout):
            await asyncio.sleep(10)

    class Js(FakeJs):
        async def pull_subscribe(self, subject, durable, stream):
            self.bound = (durable, stream)
            return Sub()

    js = Js()
    consumer = durable.DurableConsumer(js, None)
    await consumer.start()
    (stream_name, cfg), = js.consumers
    assert (stream_name, cfg.durable_name, cfg.ack_policy.value, cfg.ack_wait, cfg.max_deliver) == (
        "AIPLANE_DURABLE_EVENTS", "aiplane-bridge", "explicit", 30, 20)
    assert cfg.filter_subjects == durable.durable_filters() and js.bound == ("aiplane-bridge", durable.STREAM)
    assert consumer.running
    await consumer.close()
    assert not consumer.running


async def test_after_an_error_the_consumer_binds_again_so_a_nats_that_lost_its_store_recovers():
    binds, fetched = [], []

    class Sub:
        def __init__(self, n):
            self.n = n

        async def fetch(self, size, timeout):
            if self.n == 1:
                raise NotFoundError
            fetched.append(self.n)
            await asyncio.sleep(10)

    class Js(FakeJs):
        async def pull_subscribe(self, subject, durable, stream):
            binds.append(1)
            return Sub(len(binds))

    js = Js()
    consumer = durable.DurableConsumer(js, None)
    await consumer.start()
    for _ in range(50):
        if fetched:
            break
        await asyncio.sleep(0.1)
    await consumer.close()
    assert fetched == [2] and len(js.added) == 2  # the stream was made again on the second bind (the fake keeps none)
