"""Activity logic without Temporal: ingestion, idempotency, schema repair, error mapping, events."""
from __future__ import annotations

import asyncio
import dataclasses
from datetime import timedelta

import pytest
from conftest import SESSION, TENANT, give_audience
from temporalio.exceptions import ApplicationError
from temporalio.testing import ActivityEnvironment

from aiplane.core.events import job_subject
from aiplane.core.models import Artifact, JobEvent
from aiplane.core.ports import NonRetryable, RateLimited
from aiplane.genflow import activities
from aiplane.genflow.fakes import blob_for
from aiplane.genflow.policies import event_job_id
from aiplane.genflow.types import SectionSummaryRef


async def run(fn, *args):
    return await ActivityEnvironment().run(fn, *args)


async def parse_all(acts, docs=("docA", "docB")):
    return [await run(acts.fetch_and_parse, TENANT, d) for d in docs]


async def summarise_all(acts, refs):
    out = []
    for r in refs:
        for sid in r.section_ids:
            out.append(await run(acts.summarise_section, TENANT, r.doc_id, sid))
    return out


# ------------------------------------------------------------------ ingestion

async def test_fetch_and_parse_stores_tree_and_publishes_outlined(acts, stack):
    ref = await run(acts.fetch_and_parse, TENANT, "docA")
    assert ref.section_ids == ["s1", "s2", "s3", "s4"]
    assert ref.title == "Quarterly Report"
    assert (await stack.trees.get(TENANT, "docA")) is not None
    subject, payload = stack.bus.published[-1]
    assert subject == job_subject(TENANT, event_job_id("test"), "outlined")
    assert payload["event"] == "pack.outlined" and payload["tenant_id"] == TENANT


async def test_fetch_and_parse_is_skipped_when_unchanged(acts, stack):
    await run(acts.fetch_and_parse, TENANT, "docA")
    await run(acts.fetch_and_parse, TENANT, "docA")
    assert stack.ingestor.parsed == ["docA"]
    stack.documents.add(blob_for(TENANT, "docA", "# Changed\ntext"))
    await run(acts.fetch_and_parse, TENANT, "docA")
    assert stack.ingestor.parsed == ["docA", "docA"]


async def test_fetch_and_parse_never_touches_the_activity_cache(acts, stack):
    class Forbidden:
        async def get(self, key):
            raise AssertionError("parse read the cache")

        async def put(self, key, value):
            raise AssertionError("parse wrote the cache")

    stack.deps.cache = Forbidden()
    first = await run(acts.fetch_and_parse, TENANT, "docA")
    assert await run(acts.fetch_and_parse, TENANT, "docA") == first
    assert stack.ingestor.parsed == ["docA"]
    stack.documents.add(blob_for(TENANT, "docA", "# Changed\ntext"))
    await run(acts.fetch_and_parse, TENANT, "docA")
    assert stack.ingestor.parsed == ["docA", "docA"]


async def test_index_document_heartbeats_and_returns_result(acts, stack):
    await parse_all(acts, ("docA",))
    beats = []
    env = ActivityEnvironment()
    env.on_heartbeat = lambda *a: beats.append(a)
    result = await env.run(acts.index_document, TENANT, "docA")
    assert result["chunks"] > 0 and stack.ingestor.indexed == ["docA"]
    assert beats, "index_document must heartbeat while indexing"


# ------------------------------------------------------------------ idempotency

async def test_rerun_with_unchanged_inputs_makes_no_model_calls(acts, stack):
    refs = await parse_all(acts)
    first = await summarise_all(acts, refs)
    calls = len(stack.llm.calls)
    assert calls == sum(len(r.section_ids) for r in refs)
    second = await summarise_all(acts, refs)
    assert len(stack.llm.calls) == calls
    assert all(r.cached for r in second) and not any(r.cached for r in first)
    assert [r.key for r in first] == [r.key for r in second]


async def test_changed_section_recalls_only_that_section(acts, stack):
    refs = await parse_all(acts, ("docA",))
    await summarise_all(acts, refs)
    calls = len(stack.llm.calls)
    stack.documents.add(
        blob_for(TENANT, "docA", stack.documents._docs[(TENANT, "docA")].data.decode().replace(
            "twelve percent", "twenty percent"))
    )
    refs = await parse_all(acts, ("docA",))
    out = await summarise_all(acts, refs)
    assert len(stack.llm.calls) == calls + 1
    assert [r.section_id for r in out if not r.cached] == ["s3"]


async def test_cache_key_includes_model_and_tenant(acts, stack):
    refs = await parse_all(acts, ("docA",))
    a = await run(acts.summarise_section, TENANT, "docA", refs[0].section_ids[1])
    stack.deps.config.tiers["small"] = "gpt-4o"  # another model
    b = await run(acts.summarise_section, TENANT, "docA", refs[0].section_ids[1])
    assert a.key != b.key and not b.cached
    for value in [await stack.cache.get(a.key), await stack.cache.get(b.key)]:
        assert value["tenant_id"] == TENANT


# ------------------------------------------------------------------ model-call rules

async def test_schema_failure_is_repaired_once(config, acts, stack):
    replies = [{"long": 5}, {"long": "ok", "short": "ok"}]
    stack.llm.responder = lambda m, model, s: replies.pop(0)
    await parse_all(acts, ("docA",))
    ref = await run(acts.summarise_section, TENANT, "docA", "s2")
    assert len(stack.llm.calls) == 2
    assert "Validation error" in stack.llm.calls[1]["messages"][-1].content
    assert (await stack.cache.get(ref.key))["parsed"] == {"long": "ok", "short": "ok"}


async def test_schema_failure_twice_is_non_retryable_and_not_cached(acts, stack):
    stack.llm.responder = lambda m, model, s: {"long": 5}
    await parse_all(acts, ("docA",))
    with pytest.raises(ApplicationError) as err:
        await run(acts.summarise_section, TENANT, "docA", "s2")
    assert err.value.non_retryable and err.value.type == "SchemaValidationFailed"
    assert len(stack.llm.calls) == 2  # original plus exactly one repair
    assert len(stack.cache) == 0  # parsing keeps its record with the tree


async def test_rate_limit_is_retryable_with_retry_after(acts, stack):
    def boom(*_):
        raise RateLimited(retry_after=7)

    stack.llm.responder = boom
    await parse_all(acts, ("docA",))
    with pytest.raises(ApplicationError) as err:
        await run(acts.summarise_section, TENANT, "docA", "s2")
    assert not err.value.non_retryable
    assert err.value.type == "RateLimited"
    assert err.value.next_retry_delay == timedelta(seconds=7)


async def test_rate_limit_without_retry_after(acts, stack):
    def boom(*_):
        raise RateLimited()

    stack.llm.responder = boom
    await parse_all(acts, ("docA",))
    with pytest.raises(ApplicationError) as err:
        await run(acts.summarise_section, TENANT, "docA", "s2")
    assert err.value.next_retry_delay is None and not err.value.non_retryable


async def test_gateway_non_retryable_maps_to_non_retryable(acts, stack):
    def boom(*_):
        raise NonRetryable("content filter")

    stack.llm.responder = boom
    await parse_all(acts, ("docA",))
    with pytest.raises(ApplicationError) as err:
        await run(acts.summarise_section, TENANT, "docA", "s2")
    assert err.value.non_retryable and "content filter" in str(err.value)


async def test_calls_carry_feature_header(acts, stack):
    await parse_all(acts, ("docA",))
    await run(acts.summarise_section, TENANT, "docA", "s2")
    assert stack.llm.calls[0]["headers"]["x-feature"] == "section_summary"
    assert stack.llm.calls[0]["headers"]["x-tenant-id"] == TENANT


# ------------------------------------------------------------------ outputs and events

async def test_store_artifact_returns_id(acts, stack):
    art = Artifact(artifact_id="a1", tenant_id=TENANT, type="agenda", content={})
    assert await run(acts.store_artifact, art) == "a1"
    assert stack.results.artifacts == [art]


async def test_publish_progress_uses_job_subject_and_notifies_on_terminal(acts, stack):
    prog = JobEvent(tenant_id=TENANT, job_id="t1:insights:k", kind="progress", percent=40)
    done = JobEvent(tenant_id=TENANT, job_id="t1:insights:k", kind="completed", percent=100)
    failed = JobEvent(tenant_id=TENANT, job_id="t1:insights:k", kind="failed")
    for e in (prog, done, failed):
        await run(acts.publish_progress, e)
    jid = event_job_id("t1:insights:k")
    assert [s for s, _ in stack.bus.published] == [
        job_subject(TENANT, jid, "progress"),
        job_subject(TENANT, jid, "completed"),
        job_subject(TENANT, jid, "failed"),
    ]
    assert stack.bus.published[0][1]["percent"] == 40
    assert stack.notifications.events == [done, failed]


async def test_publish_progress_event_id_is_the_run_and_activity_and_survives_a_retry(acts, stack):
    event = JobEvent(tenant_id=TENANT, job_id="t1:insights:k", kind="completed")
    env = ActivityEnvironment()
    await env.run(acts.publish_progress, event)
    await env.run(acts.publish_progress, event)  # the retry of the same activity
    other = ActivityEnvironment()
    other.info = dataclasses.replace(other.info, activity_id="other")
    await other.run(acts.publish_progress, event)
    ids = [p["event_id"] for _, p in stack.bus.published]
    assert ids[0] == ids[1] == f"{env.info.workflow_run_id}/{env.info.activity_id}"
    assert ids[2] != ids[0]


async def test_tree_of_other_tenant_is_not_visible(acts, stack):
    await run(acts.fetch_and_parse, TENANT, "docA")
    with pytest.raises(ApplicationError):
        await run(acts.summarise_section, "t2", "docA", "s2")


def test_summary_ref_is_small():
    ref = SectionSummaryRef(doc_id="d", section_id="s", key="k" * 64, long_tokens=10, short_tokens=2)
    assert len(ref.model_dump_json()) < 300


# ------------------------------------------------------------------ audience access

async def test_resolve_audience_is_sorted_and_unique_and_empty_without_a_source(acts, stack):
    give_audience(stack, ["u2", "u1", "u2"])
    assert await run(acts.resolve_audience, TENANT, SESSION) == ["u1", "u2"]
    stack.deps.session_context = None
    assert await run(acts.resolve_audience, TENANT, SESSION) == []


async def test_store_artifact_refuses_a_grown_or_vanished_audience(acts, stack):
    art = Artifact(artifact_id="a1", tenant_id=TENANT, session_id=SESSION, type="agenda", content={})
    for members in (["u1", "u2"], []):
        give_audience(stack, members)
        with pytest.raises(ApplicationError) as err:
            await run(acts.store_artifact, art, ["u1"])
        assert err.value.type == "AudienceChanged" and err.value.non_retryable
    assert stack.results.artifacts == []
    give_audience(stack, ["u1"])
    assert await run(acts.store_artifact, art, ["u1", "gone"]) == "a1"  # shrinking is safe


async def test_store_artifact_refuses_a_requester_who_left_the_audience(acts, stack):
    art = Artifact(artifact_id="a1", tenant_id=TENANT, session_id=SESSION, type="agenda", content={})
    give_audience(stack, ["u2"])
    with pytest.raises(ApplicationError) as err:
        await run(acts.store_artifact, art, ["u1", "u2"], "u1")
    assert err.value.type == "RequesterNotInAudience" and err.value.non_retryable
    assert stack.results.artifacts == []
    assert await run(acts.store_artifact, art, ["u1", "u2"]) == "a1"  # no requester named: old calls still work


async def test_store_artifact_still_stores_when_another_member_left(acts, stack):
    art = Artifact(artifact_id="a1", tenant_id=TENANT, session_id=SESSION, type="agenda", content={})
    give_audience(stack, ["u1"])
    assert await run(acts.store_artifact, art, ["u1", "u2"], "u1") == "a1"


async def test_store_artifact_stores_nothing_when_the_audience_cannot_be_read(acts, stack):
    class Down:
        async def audience(self, tenant_id, session_id):
            raise ConnectionError("down")

    stack.deps.session_context = Down()
    art = Artifact(artifact_id="a1", tenant_id=TENANT, session_id=SESSION, type="agenda", content={})
    with pytest.raises(ConnectionError):  # Temporal retries it; meanwhile nothing is stored
        await run(acts.store_artifact, art, ["u1"], "u1")
    assert stack.results.artifacts == []


@pytest.mark.parametrize(("audience", "user_id", "readable"), [
    (["ann", "bob"], "ann", ["wide", "shared"]),
    (["ann"], "bob", ["wide", "shared", "ann"]),
    (None, "ann", ["wide", "shared", "ann"]),
    (None, "bob", ["wide", "shared"]),
    (None, "", ["wide"]),
])
async def test_readable_doc_ids_drops_what_may_not_be_read(acts, stack, audience, user_id, readable):
    give_audience(stack, principals={(TENANT, "ann"): {"g", "u:ann"}, (TENANT, "bob"): {"g"}})
    docs = {"wide": [], "shared": ["g"], "ann": ["u:ann"], "gone": ["__nobody__"]}
    for doc_id, acl in docs.items():
        stack.documents.add(blob_for(TENANT, doc_id, "# x").model_copy(update={"acl_principals": acl}))
    assert await run(acts.readable_doc_ids, TENANT, list(docs), audience, user_id) == readable


async def test_store_artifact_refuses_a_session_artifact_nobody_built_for_its_audience(acts, stack):
    art = Artifact(artifact_id="a1", tenant_id=TENANT, session_id=SESSION, type="agenda", content={})
    with pytest.raises(ApplicationError) as err:
        await run(acts.store_artifact, art)  # a caller-supplied artifact, as a translation job sends it
    assert err.value.type == "NoAudience" and err.value.non_retryable
    assert stack.results.artifacts == []


async def test_fetch_and_parse_heartbeats_while_waiting_for_the_parser(monkeypatch, acts, stack):
    parse = stack.ingestor.parse_and_outline

    async def slow(blob):
        await asyncio.sleep(0.1)
        return await parse(blob)

    monkeypatch.setattr(stack.ingestor, "parse_and_outline", slow)
    monkeypatch.setattr(activities, "HEARTBEAT_INTERVAL_S", 0.01)
    env, beats = ActivityEnvironment(), []
    env.on_heartbeat = lambda *details: beats.append(details)

    await env.run(acts.fetch_and_parse, TENANT, "docA")

    assert len(beats) > 3


async def test_store_artifact_takes_an_old_task_with_a_dict_and_two_arguments(acts, stack):
    art = Artifact(artifact_id="a1", tenant_id=TENANT, session_id=SESSION, type="agenda", content={})
    give_audience(stack, ["u1"])
    assert await run(acts.store_artifact, art.model_dump(mode="json"), ["u1"]) == "a1"
    assert stack.results.artifacts == [art]
