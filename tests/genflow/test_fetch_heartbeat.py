"""The host fetch before a parse or an index run keeps its activity heartbeating (T55), and the
long activities report a lost worker within seconds (T99)."""
from __future__ import annotations

import asyncio

from conftest import TENANT
from temporalio.testing import ActivityEnvironment

from aiplane.genflow import activities
from aiplane.genflow.policies import HEARTBEAT_INTERVAL_S, index_opts, parse_opts

MAX_DETECTION_S = 30


def test_parse_and_index_activities_report_a_lost_worker_within_seconds():
    for opts in (parse_opts(), index_opts()):
        assert 2 * HEARTBEAT_INTERVAL_S <= opts["heartbeat_timeout"].total_seconds() <= MAX_DETECTION_S


def slow_fetch(stack, monkeypatch, delay=0.2):
    real = stack.documents.fetch

    async def fetch(*args, **kwargs):
        await asyncio.sleep(delay)
        return await real(*args, **kwargs)

    monkeypatch.setattr(stack.documents, "fetch", fetch)
    monkeypatch.setattr(activities, "HEARTBEAT_INTERVAL_S", 0.01)


async def beats_of(fn, *args):
    env, beats = ActivityEnvironment(), []
    env.on_heartbeat = lambda *details: beats.append(details)
    await env.run(fn, *args)
    return beats


async def test_a_slow_host_fetch_keeps_fetch_and_parse_heartbeating(acts, stack, monkeypatch):
    slow_fetch(stack, monkeypatch)
    assert len(await beats_of(acts.fetch_and_parse, TENANT, "docA")) >= 5


async def test_a_slow_host_fetch_keeps_index_document_heartbeating(acts, stack, monkeypatch):
    await beats_of(acts.fetch_and_parse, TENANT, "docA")
    slow_fetch(stack, monkeypatch)
    assert len(await beats_of(acts.index_document, TENANT, "docA")) >= 5


async def test_a_slow_staging_read_keeps_parse_sync_item_heartbeating(acts, stack, monkeypatch):
    blob = await stack.documents.fetch(TENANT, "docA")

    class Staging:
        async def blob(self, *args):
            await asyncio.sleep(0.2)
            return blob

        async def put_tree(self, *args):
            return None

    stack.deps.staging = Staging()
    monkeypatch.setattr(activities, "HEARTBEAT_INTERVAL_S", 0.01)
    assert len(await beats_of(acts.parse_sync_item, TENANT, "src", "k")) >= 5
