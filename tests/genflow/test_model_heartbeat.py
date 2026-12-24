"""A model call keeps its activity heartbeating, so a lost worker is noticed in seconds, not at the
5-minute start-to-close timeout (T70)."""
from __future__ import annotations

import asyncio
from datetime import timedelta

import pytest
from conftest import TENANT
from temporalio.testing import ActivityEnvironment

from aiplane.core.llm import FakeLLM
from aiplane.genflow import activities
from aiplane.genflow.policies import HEARTBEAT_INTERVAL_S, model_opts, waiting_opts

MAX_DETECTION = timedelta(seconds=15)


class SlowLLM(FakeLLM):
    def __init__(self, inner: FakeLLM, delay: float):
        super().__init__(responder=inner.responder)
        self.delay, self.started, self.cancelled = delay, asyncio.Event(), False

    async def chat(self, *args, **kwargs):
        self.started.set()
        try:
            await asyncio.sleep(self.delay)
        except asyncio.CancelledError:
            self.cancelled = True
            raise
        return await super().chat(*args, **kwargs)


async def parsed(acts):
    return await ActivityEnvironment().run(acts.fetch_and_parse, TENANT, "docA")


def test_model_activities_must_report_a_lost_worker_within_seconds():
    for opts in (model_opts(), waiting_opts(600)):
        assert 2 * HEARTBEAT_INTERVAL_S <= opts["heartbeat_timeout"].total_seconds() <= MAX_DETECTION.total_seconds()


async def test_a_slow_model_call_keeps_heartbeating_without_payload_data(monkeypatch, acts, stack):
    ref = await parsed(acts)
    stack.deps.llm = SlowLLM(stack.llm, 0.2)
    monkeypatch.setattr(activities, "HEARTBEAT_INTERVAL_S", 0.01)
    env, beats = ActivityEnvironment(), []
    env.on_heartbeat = lambda *details: beats.append(details)

    await env.run(acts.summarise_section, TENANT, ref.doc_id, ref.section_ids[0])

    assert len(beats) > 5
    assert all(len(d) == 1 and isinstance(d[0], str) and "budget" not in d[0].lower() for d in beats)


async def test_cancelling_the_activity_cancels_the_model_call(acts, stack):
    ref = await parsed(acts)
    slow = stack.deps.llm = SlowLLM(stack.llm, 30)
    env = ActivityEnvironment()
    task = asyncio.ensure_future(env.run(acts.summarise_section, TENANT, ref.doc_id, ref.section_ids[0]))
    await slow.started.wait()
    env.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert slow.cancelled
