"""Workflow orchestration run in-process through the shim (no Temporal server available offline).

These tests exercise the real workflow classes: fan-out, failure isolation, retry_item, cancel,
status query, progress events and child translation. Determinism and sandbox rules are only
checked by the integration tests against a real Temporal environment.
"""
from __future__ import annotations

import asyncio

import pytest
from conftest import SESSION, TENANT, default_responder, override, segment
from shim import install

from aiplane.core.events import job_subject
from aiplane.core.ports import NonRetryable
from aiplane.genflow.policies import event_job_id
from aiplane.genflow.types import (
    AgendaInput,
    InsightsInput,
    MinutesInput,
    PackIngestInput,
)
from aiplane.genflow.workflows import (
    AgendaWorkflow,
    InsightsWorkflow,
    MinutesWorkflow,
    PackIngestWorkflow,
)

AGENDA_ITEMS = [
    {"id": "a1", "title": "Budget capex increase"},
    {"id": "a2", "title": "Risk register cyber supplier"},
]


def insights_input(**kw):
    base = {"tenant_id": TENANT, "session_id": SESSION, "user_id": "u1", "doc_ids": ["docA", "docB"],
                "persona_ids": ["risk", "strategy", "compliance"], "agenda_items": AGENDA_ITEMS,
                "languages": [], "retry_window_s": 0}
    base.update(kw)
    return InsightsInput(**base)


def subjects(stack, kind):
    return [p for s, p in stack.bus.published if s.endswith(f".{kind}")]


# ------------------------------------------------------------------ pack ingest

async def test_pack_ingest_parses_and_indexes_all_docs(monkeypatch, acts, stack):
    install(monkeypatch, acts, "t1:pack_ingest:k")
    wf = PackIngestWorkflow()
    res = await wf.run(PackIngestInput(tenant_id=TENANT, session_id=SESSION, doc_ids=["docA", "docB"]))
    assert res.state == "completed" and [r.doc_id for r in res.refs] == ["docA", "docB"]
    assert sorted(stack.ingestor.indexed) == ["docA", "docB"]
    assert wf.status().state == "completed" and wf.status().percent == 100
    assert len(subjects(stack, "outlined")) == 2
    assert subjects(stack, "completed")[-1]["detail"]["state"] == "completed"


async def test_pack_ingest_index_failure_is_a_gap_not_a_failure(monkeypatch, acts, stack):
    install(monkeypatch, acts, "t1:pack_ingest:k")
    stack.ingestor.fail_index_for = {"docB"}
    wf = PackIngestWorkflow()
    res = await wf.run(PackIngestInput(tenant_id=TENANT, doc_ids=["docA", "docB"]))
    assert res.state == "completed_with_gaps" and res.failed == ["docB"]
    assert {r.doc_id for r in res.refs} == {"docA", "docB"}  # parsed even though indexing failed


# ------------------------------------------------------------------ agenda

async def test_agenda_extracted_when_document_has_one(monkeypatch, acts, stack):
    install(monkeypatch, acts, "t1:agenda:k")
    res = await AgendaWorkflow().run(
        AgendaInput(tenant_id=TENANT, session_id=SESSION, doc_ids=["docA"]))
    assert res.source == "extracted" and res.state == "completed"
    assert stack.llm.calls == []
    stored = stack.results.artifacts[0]
    assert stored.artifact_id == res.artifact_id and stored.status == "draft"


async def test_agenda_generated_when_none_in_document(monkeypatch, acts, stack):
    install(monkeypatch, acts, "t1:agenda:k")
    wf = AgendaWorkflow()
    res = await wf.run(AgendaInput(tenant_id=TENANT, session_id=SESSION, doc_ids=["docB"]))
    assert res.source == "generated" and res.state == "completed"
    sections = len((await stack.trees.get(TENANT, "docB")).sections)
    assert len(stack.llm.calls) == sections + 1  # one summary per section plus the agenda
    art = stack.results.artifacts[0]
    assert art.content["source"] == "generated" and art.content["items"]
    assert wf.status().result_refs == [res.artifact_id]


async def test_agenda_model_failure_marks_failed_without_raising(monkeypatch, acts, stack):
    install(monkeypatch, acts, "t1:agenda:k")
    override(stack, "items", lambda m: (_ for _ in ()).throw(NonRetryable("filtered")))
    res = await AgendaWorkflow().run(AgendaInput(tenant_id=TENANT, doc_ids=["docB"]))
    assert res.state == "failed" and res.artifact_id is None and res.failed == ["agenda"]
    assert subjects(stack, "failed")


# ------------------------------------------------------------------ insights

async def test_insights_happy_path_stores_one_artifact_per_persona(monkeypatch, acts, stack):
    install(monkeypatch, acts, "t1:insights:k")
    wf = InsightsWorkflow()
    res = await wf.run(insights_input())
    assert res.state == "completed" and len(res.artifact_ids) == 3
    stored = [a for a in stack.results.artifacts if a.type == "insights"]
    assert sorted(a.persona_id for a in stored) == ["compliance", "risk", "strategy"]
    status = wf.status()
    assert status.state == "completed" and status.tenant_id == TENANT and status.percent == 100
    assert sorted(status.result_refs) == sorted(res.artifact_ids)


async def test_one_persona_failing_gives_completed_with_gaps(monkeypatch, acts, stack):
    install(monkeypatch, acts, "t1:insights:k")

    def reply(messages):
        if "risk advisor" in messages[0].content:
            raise NonRetryable("risk persona blocked")
        return default_responder(messages, "m", {"required": ["insights"]})

    override(stack, "insights", reply)
    wf = InsightsWorkflow()
    res = await wf.run(insights_input())
    assert res.state == "completed_with_gaps"
    assert sorted(a.persona_id for a in stack.results.artifacts) == ["compliance", "strategy"]
    failed = wf.status().items
    assert sorted(i.item_id for i in failed if i.state == "failed") == ["risk:a1", "risk:a2"]
    assert "blocked" in next(i.error for i in failed if i.item_id == "risk:a1")
    assert subjects(stack, "completed")[-1]["detail"]["state"] == "completed_with_gaps"


async def test_all_items_failing_is_failed_state(monkeypatch, acts, stack):
    install(monkeypatch, acts, "t1:insights:k")
    override(stack, "insights", lambda m: (_ for _ in ()).throw(NonRetryable("down")))
    res = await InsightsWorkflow().run(insights_input())
    assert res.state == "failed" and res.artifact_ids == []
    assert subjects(stack, "failed")


async def test_retry_item_reruns_one_failed_item_and_completes(monkeypatch, acts, stack):
    install(monkeypatch, acts, "t1:insights:k")
    broken = {"on": True}

    def reply(messages):
        if broken["on"] and "risk advisor" in messages[0].content:
            raise NonRetryable("temporarily blocked")
        return default_responder(messages, "m", {"required": ["insights"]})

    override(stack, "insights", reply)
    wf = InsightsWorkflow()
    task = asyncio.ensure_future(wf.run(insights_input(retry_window_s=30)))
    for _ in range(400):
        await asyncio.sleep(0.01)
        if wf.status().state == "completed_with_gaps":
            break
    assert wf.status().state == "completed_with_gaps"
    broken["on"] = False
    calls_before = len(stack.llm.calls)
    wf.retry_item("risk:a1")
    for _ in range(400):
        await asyncio.sleep(0.01)
        if wf.status().state == "completed_with_gaps" and len(stack.llm.calls) > calls_before:
            break
    assert len(stack.llm.calls) == calls_before + 1  # exactly the retried item
    wf.retry_item("risk:a2")
    res = await asyncio.wait_for(task, 5)
    assert res.state == "completed" and res.failed == []
    assert wf.status().state == "completed"
    assert "risk" in {a.persona_id for a in stack.results.artifacts}


async def test_retry_item_ignores_items_that_did_not_fail(monkeypatch, acts, stack):
    install(monkeypatch, acts, "t1:insights:k")
    wf = InsightsWorkflow()
    wf.retry_item("risk:a1")  # not failed, not even known yet
    res = await wf.run(insights_input())
    assert res.state == "completed"
    assert sum(1 for c in stack.llm.calls if c["response_schema"]["required"] == ["insights"]) == 6


async def test_insights_rerun_makes_no_new_model_calls(monkeypatch, acts, stack):
    install(monkeypatch, acts, "t1:insights:k")
    await InsightsWorkflow().run(insights_input())
    calls = len(stack.llm.calls)
    stack.results.artifacts.clear()
    res = await InsightsWorkflow().run(insights_input())
    assert res.state == "completed" and len(stack.llm.calls) == calls
    assert len(stack.results.artifacts) == 3  # results are re-stored from cache


async def test_insights_translate_children_per_language(monkeypatch, acts, stack):
    install(monkeypatch, acts, "t1:insights:k")
    wf = InsightsWorkflow()
    res = await wf.run(insights_input(persona_ids=["risk"], languages=["fr", "de"]))
    assert res.state == "completed" and len(res.translated_ids) == 2
    langs = sorted(a.language for a in stack.results.artifacts if a.language != "en")
    assert langs == ["de", "fr"]
    fr = next(a for a in stack.results.artifacts if a.language == "fr")
    assert fr.citations and fr.content["insights"][0]["title"].startswith("[fr]")


async def test_cancel_stops_new_work_and_reports_cancelled(monkeypatch, acts, stack):
    install(monkeypatch, acts, "t1:insights:k")
    wf = InsightsWorkflow()
    wf.cancel()
    res = await wf.run(insights_input())
    assert res.state == "cancelled" and wf.status().state == "cancelled"
    assert stack.llm.calls == [] and stack.results.artifacts == []


async def test_progress_events_use_job_subjects(monkeypatch, acts, stack):
    install(monkeypatch, acts, "t1:insights:k")
    await InsightsWorkflow().run(insights_input(persona_ids=["risk"]))
    jid = event_job_id("t1:insights:k")
    subs = [s for s, _ in stack.bus.published]
    assert job_subject(TENANT, jid, "progress") in subs
    assert subs[-1] == job_subject(TENANT, jid, "completed")
    percents = [p["percent"] for s, p in stack.bus.published if s.endswith(".progress")]
    assert percents == sorted(percents)
    assert stack.notifications.events and stack.notifications.events[-1].kind == "completed"


# ------------------------------------------------------------------ minutes

def minutes_input(**kw):
    base = {"tenant_id": TENANT, "session_id": SESSION, "corrected_wait_s": 60, "agenda_items": [
        {"id": "1", "title": "Budget", "start_ms": 0, "end_ms": 4000},
        {"id": "2", "title": "Risk", "start_ms": 4001, "end_ms": 9000},
    ]}
    base.update(kw)
    return MinutesInput(**base)


async def test_minutes_wait_for_corrected_transcript_then_draft(monkeypatch, acts, stack):
    shim = install(monkeypatch, acts, "t1:minutes:k")
    stack.transcripts.segments = [segment("s0", "live", pass_="live")]

    def on_attempt(name, attempt):
        if name == "minutes_for_item" and attempt == 2:  # corrected pass lands during the wait
            stack.transcripts.segments = [
                segment("s1", "Approve budget", start=0, end=3000),
                segment("s2", "Cyber risk discussed", start=4500, end=8000),
                segment("s3", "assistant noise", source="assistant", start=100, end=200),
            ]

    shim.on_attempt = on_attempt
    shim.unlimited_cap = 5
    res = await MinutesWorkflow().run(minutes_input())
    assert res.state == "completed" and res.artifact_id
    art = stack.results.artifacts[0]
    assert art.status == "draft" and art.type == "minutes" and len(art.content["items"]) == 2
    assert all("assistant noise" not in c["messages"][-1].content for c in stack.llm.calls)


async def test_minutes_deadline_without_corrected_pass_fails_items(monkeypatch, acts, stack):
    shim = install(monkeypatch, acts, "t1:minutes:k")
    shim.unlimited_cap = 2
    stack.transcripts.segments = [segment("s0", "live only", pass_="live")]
    wf = MinutesWorkflow()
    res = await wf.run(minutes_input())
    assert res.state == "failed" and res.artifact_id is None
    assert res.missing_items == ["Budget", "Risk"]
    assert stack.results.artifacts == [] and stack.llm.calls == []


async def test_minutes_partial_items_give_gaps(monkeypatch, acts, stack):
    install(monkeypatch, acts, "t1:minutes:k")
    stack.transcripts.segments = [segment("s1", "Approve budget", start=0, end=3000)]

    def reply(messages):
        if "Risk" in messages[-1].content:
            raise NonRetryable("filtered")
        return default_responder(messages, "m", {"required": ["summary", "decisions", "action_items", "citation_ids"]})

    override(stack, "summary", reply)
    res = await MinutesWorkflow().run(minutes_input(agenda_items=[
        {"id": "1", "title": "Budget", "start_ms": 0, "end_ms": 4000},
        {"id": "2", "title": "Risk", "start_ms": 0, "end_ms": 4000},
    ]))
    assert res.state == "completed_with_gaps" and res.missing_items == ["Risk"]
    assert stack.results.artifacts[0].content["missing_items"] == ["Risk"]
    assert stack.results.artifacts[0].status == "draft"


@pytest.mark.parametrize("wf_cls", [PackIngestWorkflow, AgendaWorkflow, InsightsWorkflow, MinutesWorkflow])
def test_every_workflow_has_status_and_cancel(wf_cls):
    wf = wf_cls()
    assert wf.status().state == "queued"
    wf.cancel()
    assert wf._t.cancelled


async def test_insights_hands_the_job_roles_to_each_insight_activity(monkeypatch, acts, stack):
    shim = install(monkeypatch, acts, "t1:insights:k")
    seen = []
    execute = shim.execute_activity_method

    async def record(method, *a, args=(), **kw):
        if method.__name__ == "generate_insight":
            seen.append(args[-2:])
        return await execute(method, *a, args=args, **kw)

    shim.execute_activity_method = record
    await InsightsWorkflow().run(insights_input(roles=["member"]))
    assert seen and all(pair == ["u1", ["member"]] for pair in seen)
