from __future__ import annotations

import asyncio
import importlib.util
from dataclasses import replace
from datetime import timedelta

import pytest
from e2e.test_e2e_scheduled_sync import SECRETARY, World
from genflow.fake_temporal import FakeTemporalClient
from temporalio.testing import ActivityEnvironment

from aiplane.connectors.bindings import mcp
from aiplane.connectors.harness import GenerationHarness
from aiplane.core.adapters.memory import InMemoryDocumentSource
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
    PARSE_QUEUE,
    QUEUES,
)
from aiplane.genflow.ports import ActivityCache, Ingestor, TranscriptSource, TreeStore
from aiplane.genflow.source_sweep import SWEEP_SCHEDULE_ID, SourceSweepWorkflow
from aiplane.genflow.source_sync import SourceSyncWorkflow
from aiplane.limiter import TokenLimiter
from aiplane.retrieval import ParseSandboxUnavailable
from aiplane.retrieval.sources import (
    NamespacedIdentityMap,
    SourceRef,
    StaticIdentityMap,
)
from aiplane.services import compose, worker
from aiplane.services.compose import Resources
from aiplane.services.settings import Settings, SettingsError
from aiplane.wiring import SegmentTranscripts

SOURCE_SYNC_STEPS = {"plan_sync", "next_sync_items", "stage_sync_item", "commit_sync_item", "finish_sync"}


def test_each_pool_polls_its_own_queues():
    assert worker.POOLS == {
        "interactive": (INTERACTIVE_QUEUE,), "bulk": (BULK_QUEUE,), "ingest": (INGEST_QUEUE,),
        "parse": (PARSE_QUEUE,), "all": ALL_QUEUES,
    }
    assert PARSE_QUEUE == "aiplane-parse" and PARSE_QUEUE in ALL_QUEUES and PARSE_QUEUE not in QUEUES.values()


@pytest.mark.parametrize("pool", ["parse", "all"])
async def test_only_the_parse_queue_is_limited_to_the_parse_slots(dev_settings, monkeypatch, pool):
    built = {}

    def record(client, *, task_queue, max_concurrent_activities, graceful_shutdown_timeout, **_):
        built[task_queue] = (max_concurrent_activities, graceful_shutdown_timeout.total_seconds())

    monkeypatch.setattr("aiplane.genflow.worker.Worker", record)
    settings = dev_settings(worker_max_concurrent_activities=7, parse_slots=3, parse_timeout_s=50)
    _, res = await worker.build(settings, pool, temporal=FakeTemporalClient())
    await res.aclose()
    if pool == "parse":
        assert built == {PARSE_QUEUE: (3, 70)}
    else:
        assert built == {q: (3 if q == PARSE_QUEUE else 7, 570) for q in ALL_QUEUES}


def test_the_parse_pool_drains_for_longer_than_one_parse(dev_settings):
    assert worker.graceful_shutdown_timeout(dev_settings(), "parse").total_seconds() == 200
    assert worker.graceful_shutdown_timeout(dev_settings(parse_timeout_s=900), "all").total_seconds() == 920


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


async def test_transcript_evidence_drops_a_recalled_segment():
    from aiplane.core.models import Segment
    from aiplane.genflow.evidence import TranscriptEvidence
    from aiplane.genflow.ports import EvidenceRequest, WorkItem
    from aiplane.speech.store import InMemorySegmentStore

    store = InMemorySegmentStore()
    for seg_id, start in (("kept", 0), ("recalled", 1000)):
        await store.upsert(Segment(segment_id=seg_id, tenant_id="t1", session_id="s1", start_ms=start,
                                   end_ms=start + 500, text=seg_id, pass_="corrected"))
    await store.exclude_overlapping("t1", "s1", 1000, 2000)
    passages = await TranscriptEvidence(SegmentTranscripts(store)).evidence(
        EvidenceRequest(tenant_id="t1", session_id="s1", item=WorkItem()))
    assert [p.chunk_id for p in passages] == ["kept"]


async def test_build_passes_the_pool_queues_and_concurrency_to_the_genflow_workers(dev_settings, monkeypatch):
    calls = []
    monkeypatch.setattr(
        worker, "build_workers", lambda client, deps, queues, cap, grace, *_: calls.append((client, queues, cap, grace)) or ["w"],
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


def without_docling(monkeypatch):
    real = importlib.util.find_spec
    monkeypatch.setattr(importlib.util, "find_spec", lambda name, *a: None if name == "docling" else real(name, *a))


@pytest.mark.parametrize("pool", ["parse", "all"])
async def test_a_pool_that_parses_refuses_an_image_without_docling(dev_settings, monkeypatch, pool):
    without_docling(monkeypatch)
    with pytest.raises(SettingsError, match="docling"):
        await worker.build(dev_settings(), pool, temporal=FakeTemporalClient())


@pytest.mark.parametrize("pool", ["interactive", "bulk", "ingest"])
async def test_a_pool_that_does_not_parse_starts_without_docling(dev_settings, monkeypatch, pool):
    without_docling(monkeypatch)
    monkeypatch.setattr("aiplane.genflow.worker.Worker", lambda *a, **k: None)
    _, res = await worker.build(dev_settings(), pool, temporal=FakeTemporalClient())
    await res.aclose()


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


async def registered_source(world: World) -> str:
    ref = SourceRef(kind="link", uri=world.cloud.link, connection_id="c1")
    source = await world.sources(world.harness).register(ref, SECRETARY, user_token="host-jwt")
    world.cloud.bearers.clear()
    world.audit.records.clear()
    return source.source_id


def sync_activity(world: World):
    workflows, activities = worker.source_sync(
        world.harness, world.store, world.retrieval, InMemoryDocumentSource(),
        StaticIdentityMap(groups={"grp-leads": "g:leads"}),
    )
    assert workflows == [SourceSyncWorkflow, SourceSweepWorkflow]
    return next(a for a in activities if a.__name__ == "sync_source")


async def test_the_sync_activity_syncs_a_registered_source_with_the_app_token():
    world = World("m365")
    source_id = await registered_source(world)
    outcome = await ActivityEnvironment().run(sync_activity(world), "t1", source_id)
    assert outcome.counts == {"ingested": 1} and outcome.cursor_stored
    assert await world.found("deposit outflows")
    world.assert_only_the_app_identity_was_used()


async def test_a_failed_sync_leaves_the_stored_cursor_unchanged(monkeypatch):
    world = World("m365")
    source_id = await registered_source(world)
    activity = sync_activity(world)
    await ActivityEnvironment().run(activity, "t1", source_id)
    source = await world.store.get_source("t1", source_id)
    old = source.cursor.replace("token=T1", "token=OLD")
    assert old != source.cursor
    await world.store.put_source(source.model_copy(update={"cursor": old}))
    world.cloud.body, world.cloud.version, world.cloud.changed = b"# Paper\n\nRebuilt.\n", 2, True

    async def index_down(*args, **kwargs):
        raise ConnectionError("index down")

    with monkeypatch.context() as broken:
        broken.setattr(world.retrieval, "index_tree", index_down)
        outcome = await ActivityEnvironment().run(activity, "t1", source_id)
    assert outcome.counts == {"failed": 1} and not outcome.cursor_stored
    assert (await world.store.get_source("t1", source_id)).cursor == old

    assert (await ActivityEnvironment().run(activity, "t1", source_id)).cursor_stored
    assert (await world.store.get_source("t1", source_id)).cursor != old


def test_there_is_nothing_to_register_when_connectors_are_off():
    assert worker.source_sync(None, None, None, None, None) == ([], [])


async def test_build_registers_source_sync_on_the_ingest_queue_only(dev_settings, m365_manifests, monkeypatch):
    registered = {}

    def record(client, *, task_queue, workflows, activities, **_):
        names = {a.__name__ for a in activities}
        registered[task_queue] = (
            SourceSyncWorkflow in workflows, SOURCE_SYNC_STEPS <= names, "parse_sync_item" in names,
        )

    monkeypatch.setattr("aiplane.genflow.worker.Worker", record)
    settings = dev_settings(connector_manifest_dir=m365_manifests)
    _, res = await worker.build(settings, "all", temporal=FakeTemporalClient())
    await res.aclose()
    # the parse step is registered with every genflow activity, so the parse queue has it without connectors
    assert registered == {q: (q == INGEST_QUEUE, q == INGEST_QUEUE, True) for q in ALL_QUEUES}


@pytest.mark.parametrize(("pool", "scheduled"), [("interactive", False), ("parse", False), ("ingest", True), ("all", True)])
async def test_only_ingest_workers_register_and_schedule_the_orphan_sweep(
    dev_settings, m365_manifests, monkeypatch, pool, scheduled
):
    registered = {}

    def record(client, *, task_queue, workflows, activities, **_):
        registered[task_queue] = (SourceSweepWorkflow in workflows, "sweep_sources" in {a.__name__ for a in activities})

    monkeypatch.setattr("aiplane.genflow.worker.Worker", record)
    client = FakeTemporalClient()
    for _ in range(2):  # a second worker starting finds the schedule and changes nothing
        _, res = await worker.build(dev_settings(connector_manifest_dir=m365_manifests), pool, temporal=client)
        await res.aclose()
    assert list(client.schedules) == ([SWEEP_SCHEDULE_ID] if scheduled else [])
    assert registered.get(INGEST_QUEUE, (False, False)) == (scheduled, scheduled)


@pytest.mark.parametrize("pool", ["parse", "all"])
async def test_the_parse_queue_registers_the_sync_parse_step_and_needs_no_connectors(dev_settings, monkeypatch, pool):
    registered = {}

    def record(client, *, task_queue, workflows, activities, **_):
        registered[task_queue] = {a.__name__ for a in activities}

    monkeypatch.setattr("aiplane.genflow.worker.Worker", record)
    _, res = await worker.build(dev_settings(), pool, temporal=FakeTemporalClient())  # no connector manifests
    await res.aclose()
    assert res.connectors is None and "parse_sync_item" in registered[PARSE_QUEUE]
    assert not SOURCE_SYNC_STEPS & registered[PARSE_QUEUE]


async def test_one_staging_store_serves_the_parse_step_and_the_sync_service(dev_settings, m365_manifests, monkeypatch):
    seen = []
    monkeypatch.setattr(worker, "source_sync", lambda *args: seen.append(args[5]) or ([], []))
    monkeypatch.setattr(worker, "build_workers", lambda client, deps, *_: [deps])
    [deps, _], res = await worker.build(
        dev_settings(connector_manifest_dir=m365_manifests, source_sync_concurrency=7), "all",
        temporal=FakeTemporalClient())
    assert seen == [res.staging] and deps.staging._store is res.staging
    await res.aclose()


async def test_insights_and_source_sync_share_one_connectors_instance(dev_settings, m365_manifests, monkeypatch):
    built, harnesses = [], []
    real = compose.build_connectors

    async def build_connectors(*args):
        built.append(await real(*args))
        return built[-1]

    monkeypatch.setattr(compose, "build_connectors", build_connectors)
    monkeypatch.setattr(worker, "source_sync", lambda harness, *_: harnesses.append(harness) or ([], []))
    monkeypatch.setattr(worker, "build_workers", lambda client, deps, *_: [deps])
    settings = dev_settings(connector_manifest_dir=m365_manifests)
    [deps, _], res = await worker.build(settings, "all", temporal=FakeTemporalClient())  # the parse pool is built apart
    [connectors] = built
    # generation gets the restricted view of that harness, never the interactive one the chat API uses
    assert isinstance(deps.tools._harness, GenerationHarness) and deps.tools._harness._harness is connectors.harness
    assert harnesses == [connectors.harness]
    await res.aclose()


async def test_insight_tools_are_off_without_connectors_or_a_host_provider(dev_settings):
    res = Resources(dev_settings())
    assert (await compose.build_genflow_deps(res)).tools is None
    await res.aclose()


class HostTools:
    async def tools(self, identity):
        return []


@pytest.mark.parametrize("with_connectors", [False, True])
async def test_a_host_tool_provider_never_feeds_generation_and_is_refused_beside_connectors(
    dev_settings, m365_manifests, monkeypatch, with_connectors
):
    real, host = compose.build_host_ports, HostTools()

    async def with_host_tools(*args):
        return replace(await real(*args), tool_provider=host)

    monkeypatch.setattr(compose, "build_host_ports", with_host_tools)
    res = Resources(dev_settings(connector_manifest_dir=m365_manifests if with_connectors else None))
    if with_connectors:
        with pytest.raises(SettingsError, match="use one of them"):
            await compose.build_genflow_deps(res)
    else:
        assert (await compose.build_genflow_deps(res)).tools is None  # host tools are chat only
    await res.aclose()


@pytest.mark.parametrize(("pool", "starts"), [("ingest", True), ("all", True), ("interactive", False)])
async def test_only_the_ingest_queue_runs_the_mcp_check(dev_settings, m365_manifests, monkeypatch, pool, starts):
    calls = []

    async def sweep(*args):
        calls.append(args)

    monkeypatch.setattr(mcp, "sweep", sweep)
    monkeypatch.setattr(worker, "build_workers", lambda *args: [])
    settings = dev_settings(connector_manifest_dir=m365_manifests)
    _, res = await worker.build(settings, pool, temporal=FakeTemporalClient())
    async with asyncio.timeout(5):
        while starts and not calls:
            await asyncio.sleep(0.01)
    await asyncio.sleep(0.05)  # a wrongly started check needs a turn of the loop to show up
    connectors = res.connectors
    await res.aclose()
    assert calls == ([(connectors.manifests, connectors.approvals, connectors.secrets)] if starts else [])


async def test_a_failing_mcp_check_pass_is_logged_and_retried(dev_settings, m365_manifests, monkeypatch, caplog):
    calls = []

    async def sweep(*args):
        calls.append(args)
        raise ConnectionError("database down")

    monkeypatch.setattr(mcp, "sweep", sweep)
    monkeypatch.setattr(worker, "build_workers", lambda *args: [])
    settings = dev_settings(connector_manifest_dir=m365_manifests, connector_mcp_check_interval_s=0.01)
    _, res = await worker.build(settings, "ingest", temporal=FakeTemporalClient())
    async with asyncio.timeout(5):
        while len(calls) < 2:
            await asyncio.sleep(0.01)
    await res.aclose()
    stopped = len(calls)
    await asyncio.sleep(0.05)
    assert len(calls) == stopped and "checking MCP manifests failed: ConnectionError" in caplog.text


@pytest.mark.parametrize(("pool", "warns"), [("ingest", True), ("interactive", False)])
async def test_an_ingest_worker_without_connectors_says_it_checks_nothing(dev_settings, monkeypatch, caplog, pool, warns):
    monkeypatch.setattr(worker, "build_workers", lambda *args: [])
    _, res = await worker.build(dev_settings(), pool, temporal=FakeTemporalClient())
    await res.aclose()
    assert ("MCP manifests are not checked" in caplog.text) == warns


async def test_the_ingest_worker_maps_identities_by_the_naming_convention(
    dev_settings, m365_manifests, monkeypatch, caplog,
):
    seen = []
    monkeypatch.setattr(worker, "source_sync", lambda *args: seen.append(args[4]) or ([], []))
    monkeypatch.setattr(worker, "build_workers", lambda *args: [])
    _, res = await worker.build(
        dev_settings(connector_manifest_dir=m365_manifests), "ingest", temporal=FakeTemporalClient())
    await res.aclose()
    assert [type(m) for m in seen] == [NamespacedIdentityMap] and "identity map" not in caplog.text


# ------------------------------------------------------------------ the parse sandbox in production

def probe_says(monkeypatch, **layers):
    async def check(limits):
        return {"seccomp": True, "landlock": False, "landlock_required": False, **layers}

    monkeypatch.setattr("aiplane.retrieval.isolated.check_sandbox", check)
    monkeypatch.setattr(worker.sys, "platform", "linux")


async def test_production_refuses_to_parse_where_there_is_no_sandbox(dev_settings, monkeypatch):
    monkeypatch.setattr(worker.sys, "platform", "darwin")
    with pytest.raises(SettingsError, match="Linux"):
        await worker._require_parse_sandbox(dev_settings())


async def test_the_non_linux_opt_out_is_honoured_off_linux_with_a_warning(dev_settings, monkeypatch, caplog):
    monkeypatch.setattr(worker.sys, "platform", "darwin")
    monkeypatch.setenv(worker.UNSAFE_NON_LINUX_ENV, "1")
    with caplog.at_level("WARNING", logger="aiplane.services.worker"):
        await worker._require_parse_sandbox(dev_settings())
    assert "WITHOUT the parse sandbox" in caplog.text


async def test_the_non_linux_opt_out_is_ignored_on_linux(dev_settings, monkeypatch):
    probe_says(monkeypatch, seccomp=False)
    monkeypatch.setenv(worker.UNSAFE_NON_LINUX_ENV, "1")
    with pytest.raises(SettingsError, match="seccomp off"):
        await worker._require_parse_sandbox(dev_settings())


async def test_the_opt_out_must_be_exactly_1(dev_settings, monkeypatch):
    monkeypatch.setattr(worker.sys, "platform", "darwin")
    monkeypatch.setenv(worker.UNSAFE_NON_LINUX_ENV, "true")
    with pytest.raises(SettingsError, match="Linux"):
        await worker._require_parse_sandbox(dev_settings())


async def test_production_refuses_a_missing_seccomp_layer(dev_settings, monkeypatch):
    probe_says(monkeypatch, seccomp=False)
    with pytest.raises(SettingsError, match="seccomp off"):
        await worker._require_parse_sandbox(dev_settings())


async def test_production_refuses_a_required_landlock_that_is_not_active(dev_settings, monkeypatch):
    probe_says(monkeypatch, landlock_required=True)
    with pytest.raises(SettingsError, match="landlock off"):
        await worker._require_parse_sandbox(dev_settings())


async def test_production_refuses_a_probe_that_could_not_install_the_sandbox(dev_settings, monkeypatch):
    async def check(limits):
        raise ParseSandboxUnavailable("libseccomp.so.2 is missing")

    monkeypatch.setattr("aiplane.retrieval.isolated.check_sandbox", check)
    monkeypatch.setattr(worker.sys, "platform", "linux")
    with pytest.raises(SettingsError, match="libseccomp"):
        await worker._require_parse_sandbox(dev_settings())


async def test_production_accepts_seccomp_alone_unless_landlock_is_required(dev_settings, monkeypatch):
    probe_says(monkeypatch)
    await worker._require_parse_sandbox(dev_settings())
    probe_says(monkeypatch, landlock=True, landlock_required=True)
    await worker._require_parse_sandbox(dev_settings())


@pytest.mark.parametrize("pool, probed", [("parse", True), ("ingest", False), ("all", True), ("bulk", False)])
async def test_only_production_pools_that_parse_run_the_probe(dev_settings, monkeypatch, pool, probed):
    calls = []

    async def refuse(settings):
        calls.append(pool)
        raise SettingsError("probe ran")

    monkeypatch.setattr(worker, "_require_parse_sandbox", refuse)
    monkeypatch.setattr(Settings, "require", lambda self, *names: None)
    production = dev_settings().model_copy(update={"mode": "production"})
    if probed:
        with pytest.raises(SettingsError, match="probe ran"):
            await worker.build(production, pool, temporal=FakeTemporalClient())
    else:  # it goes on to build real dependencies, which production refuses as stand-ins
        with pytest.raises(SettingsError, match="development only"):
            await worker.build(production, pool, temporal=FakeTemporalClient())
    assert bool(calls) is probed


async def test_dev_mode_does_not_run_the_probe(dev_settings, monkeypatch):
    async def refuse(settings):
        raise AssertionError("probed")

    monkeypatch.setattr(worker, "_require_parse_sandbox", refuse)
    monkeypatch.setattr("aiplane.genflow.worker.Worker", lambda *a, **k: None)
    _, res = await worker.build(dev_settings(), "parse", temporal=FakeTemporalClient())
    await res.aclose()
