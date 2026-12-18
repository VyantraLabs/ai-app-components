from __future__ import annotations

from datetime import timedelta

import pytest
from genflow.fake_temporal import FakeTemporalClient

from aiplane.core.ports import (
    DocumentSource,
    EventBus,
    LLMClient,
    NotificationSink,
    ResultSink,
    Retriever,
)
from aiplane.genflow.policies import (
    ALL_QUEUES,
    BULK_QUEUE,
    INGEST_QUEUE,
    INTERACTIVE_QUEUE,
)
from aiplane.genflow.ports import ActivityCache, Ingestor, TranscriptSource, TreeStore
from aiplane.limiter import TokenLimiter
from aiplane.services import compose, worker
from aiplane.services.compose import Resources
from aiplane.services.settings import SettingsError
from aiplane.wiring import SegmentTranscripts


def test_each_pool_polls_its_own_queues():
    assert worker.POOLS == {
        "interactive": (INTERACTIVE_QUEUE,), "bulk": (BULK_QUEUE,), "ingest": (INGEST_QUEUE,), "all": ALL_QUEUES,
    }


async def test_dev_genflow_deps_satisfy_every_port(dev_settings):
    res = Resources(dev_settings())
    deps = await compose.build_genflow_deps(res)
    for dep, port in [
        (deps.llm, LLMClient), (deps.limiter, TokenLimiter), (deps.bus, EventBus), (deps.documents, DocumentSource),
        (deps.results, ResultSink), (deps.notifications, NotificationSink), (deps.ingestor, Ingestor),
        (deps.retriever, Retriever), (deps.cache, ActivityCache), (deps.transcripts, TranscriptSource),
        (deps.trees, TreeStore),
    ]:
        assert isinstance(dep, port), port
    assert deps.config.embed_model
    assert deps.retriever is deps.ingestor._service  # one in-process retrieval service for both roles


async def test_transcripts_read_only_the_corrected_pass(dev_settings):
    from aiplane.core.models import Segment
    from aiplane.speech.store import InMemorySegmentStore

    store = InMemorySegmentStore()
    for pass_, seg_id in (("live", "a"), ("corrected", "b")):
        await store.upsert(Segment(segment_id=seg_id, tenant_id="t1", session_id="s1", start_ms=0, end_ms=5,
                                   text="x", pass_=pass_))
    segments = await SegmentTranscripts(store).corrected_segments("t1", "s1")
    assert [s.segment_id for s in segments] == ["b"]


async def test_build_passes_the_pool_queues_and_concurrency_to_the_genflow_workers(dev_settings, monkeypatch):
    calls = []
    monkeypatch.setattr(
        worker, "build_workers", lambda client, deps, queues, cap, grace: calls.append((client, queues, cap, grace)) or ["w"],
    )
    client = FakeTemporalClient()
    workers, res = await worker.build(dev_settings(worker_max_concurrent_activities=7), "bulk", temporal=client)
    assert workers == ["w"] and calls == [(client, (BULK_QUEUE,), 7, timedelta(seconds=570))]
    await res.aclose()


def test_each_pool_drains_for_just_under_its_grace_period(dev_settings):
    s = dev_settings()
    assert [worker.graceful_shutdown_timeout(s, p).total_seconds() for p in ("interactive", "bulk", "ingest", "all")] == [
        100, 570, 570, 570,
    ]
    tuned = dev_settings(worker_graceful_shutdown_interactive_s=700)
    assert worker.graceful_shutdown_timeout(tuned, "interactive").total_seconds() == 700
    assert worker.graceful_shutdown_timeout(tuned, "all").total_seconds() == 700  # the longest of its pools


async def test_an_unknown_pool_is_rejected(dev_settings):
    with pytest.raises(SettingsError, match="unknown worker pool 'fast'"):
        await worker.build(dev_settings(), "fast", temporal=FakeTemporalClient())


async def test_workers_connect_to_temporal_eagerly_because_a_lazy_client_cannot_run_one(dev_settings, monkeypatch):
    seen = {}

    async def connect(res, *, lazy=True):
        seen["lazy"] = lazy
        return FakeTemporalClient()

    monkeypatch.setattr(compose, "connect_temporal", connect)
    monkeypatch.setattr(worker, "build_workers", lambda *args: [])
    _, res = await worker.build(dev_settings(), "all")
    assert seen == {"lazy": False}
    await res.aclose()
