"""Against a real NATS with JetStream (AIPLANE_TEST_NATS_URL); skips when it is absent."""
import asyncio
import os
import uuid

import pytest

from aiplane.core import durable
from aiplane.core.bus import NatsBus
from aiplane.core.events import job_subject

URL = os.environ.get("AIPLANE_TEST_NATS_URL")
pytestmark = [pytest.mark.integration, pytest.mark.skipif(not URL, reason="AIPLANE_TEST_NATS_URL not set")]


async def test_a_repeated_event_id_is_stored_once_and_a_failed_handler_gets_the_event_again():
    bus = await NatsBus.connect(URL)
    try:
        js = bus.jetstream()
        await durable.ensure_stream(js)
        await durable.ensure_stream(js)  # idempotent
        tenant, event_id = f"it-{uuid.uuid4().hex[:8]}", f"run-{uuid.uuid4().hex[:8]}/act"
        subject = job_subject(tenant, "j1", "completed")
        for _ in range(2):  # an activity retry publishes the same event
            await bus.publish(subject, {"tenant_id": tenant, "job_id": "j1", "kind": "completed", "event_id": event_id})
        await bus.flush(5)
        seen, fail_once = [], [True]

        async def handler(subj, payload):
            if payload.get("tenant_id") != tenant:
                return
            seen.append(payload["event_id"])
            if fail_once.pop() if fail_once else False:
                raise RuntimeError("centrifugo down")

        consumer = durable.DurableConsumer(js, handler)
        await consumer.start()
        for _ in range(100):
            if len(seen) >= 2:
                break
            await asyncio.sleep(0.2)
        await asyncio.sleep(1)
        await consumer.close()
        assert seen == [event_id, event_id]  # once, then redelivered after the nak; the duplicate publish was dropped
    finally:
        await bus.close()


async def test_a_real_stream_over_session_subjects_with_a_long_age_is_refused():
    from nats.js.api import StreamConfig

    bus = await NatsBus.connect(URL)
    name = f"it-transcript-{uuid.uuid4().hex[:6]}"
    try:
        js = bus.jetstream()
        await js.add_stream(StreamConfig(name=name, subjects=[durable.session_filter()], max_age=3600))
        with pytest.raises(durable.DurableStreamError, match=name):
            await durable.ensure_stream(js)
        await js.delete_stream(name)
        await js.add_stream(StreamConfig(name=name, subjects=[durable.session_filter()], max_age=600))
        await durable.ensure_stream(js)
    finally:
        await js.delete_stream(name)
        await bus.close()
