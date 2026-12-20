"""The agenda, insights and minutes outputs on the recipe workflows, run in-process through the shim."""
from __future__ import annotations

import asyncio

import pytest
from genflow.shim import install

from aiplane.core.events import job_subject
from aiplane.core.models import Artifact
from aiplane.core.ports import NonRetryable
from aiplane.genflow.fakes import blob_for
from aiplane.genflow.policies import event_job_id
from aiplane.genflow.types import (
    ExtractOrGenerateInput,
    MapReduceInput,
    PerItemInput,
    TranslateInput,
)
from aiplane.genflow.workflows import (
    ExtractOrGenerateWorkflow,
    MapReduceWorkflow,
    PerItemWorkflow,
    TranslateWorkflow,
)

from .conftest import (
    AGENDA,
    AUDIENCE,
    INSIGHTS,
    MINUTES,
    SESSION,
    TENANT,
    default_responder,
    give_audience,
    override,
    segment,
)

AGENDA_ITEMS = [
    {"id": "a1", "title": "Budget capex increase"},
    {"id": "a2", "title": "Risk register cyber supplier"},
]


def agenda_input(**kw):
    return ExtractOrGenerateInput(tenant_id=TENANT, artifact_type="agenda", spec=AGENDA, **{"user_id": "u1", **kw})


def insights_input(**kw):
    base = {"tenant_id": TENANT, "session_id": SESSION, "user_id": "u1", "doc_ids": ["docA", "docB"],
                "persona_ids": ["risk", "strategy", "compliance"], "items": AGENDA_ITEMS,
                "languages": [], "retry_window_s": 0, "artifact_type": "insights", "spec": INSIGHTS}
    base.update(kw)
    return MapReduceInput(**base)


def subjects(stack, kind):
    return [p for s, p in stack.bus.published if s.endswith(f".{kind}")]


# ------------------------------------------------------------------ agenda

async def test_agenda_extracted_when_document_has_one(monkeypatch, acts, stack):
    install(monkeypatch, acts, "t1:agenda:k")
    res = await ExtractOrGenerateWorkflow().run(
        agenda_input(session_id=SESSION, doc_ids=["docA"]))
    assert res.source == "extracted" and res.state == "completed"
    assert stack.llm.calls == []
    stored = stack.results.artifacts[0]
    assert stored.artifact_id == res.artifact_id and stored.status == "draft"


async def test_agenda_generated_when_none_in_document(monkeypatch, acts, stack):
    install(monkeypatch, acts, "t1:agenda:k")
    wf = ExtractOrGenerateWorkflow()
    res = await wf.run(agenda_input(session_id=SESSION, doc_ids=["docB"]))
    assert res.source == "generated" and res.state == "completed"
    sections = len((await stack.trees.get(TENANT, "docB")).sections)
    assert len(stack.llm.calls) == sections + 1  # one summary per section plus the agenda
    art = stack.results.artifacts[0]
    assert art.content["source"] == "generated" and art.content["items"]
    assert wf.status().result_refs == [res.artifact_id]


async def test_agenda_model_failure_marks_failed_without_raising(monkeypatch, acts, stack):
    install(monkeypatch, acts, "t1:agenda:k")
    override(stack, "items", lambda m: (_ for _ in ()).throw(NonRetryable("filtered")))
    res = await ExtractOrGenerateWorkflow().run(agenda_input(doc_ids=["docB"]))
    assert res.state == "failed" and res.artifact_id is None and res.failed == ["agenda"]
    assert subjects(stack, "failed")


# ------------------------------------------------------------------ insights

async def test_insights_happy_path_stores_one_artifact_per_persona(monkeypatch, acts, stack):
    install(monkeypatch, acts, "t1:insights:k")
    wf = MapReduceWorkflow()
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
    wf = MapReduceWorkflow()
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
    res = await MapReduceWorkflow().run(insights_input())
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
    wf = MapReduceWorkflow()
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
    wf = MapReduceWorkflow()
    wf.retry_item("risk:a1")  # not failed, not even known yet
    res = await wf.run(insights_input())
    assert res.state == "completed"
    assert sum(1 for c in stack.llm.calls if c["response_schema"]["required"] == ["insights"]) == 6


async def test_insights_rerun_makes_no_new_model_calls(monkeypatch, acts, stack):
    install(monkeypatch, acts, "t1:insights:k")
    await MapReduceWorkflow().run(insights_input())
    calls = len(stack.llm.calls)
    stack.results.artifacts.clear()
    res = await MapReduceWorkflow().run(insights_input())
    assert res.state == "completed" and len(stack.llm.calls) == calls
    assert len(stack.results.artifacts) == 3  # results are re-stored from cache


async def test_insights_translate_children_per_language(monkeypatch, acts, stack):
    install(monkeypatch, acts, "t1:insights:k")
    wf = MapReduceWorkflow()
    res = await wf.run(insights_input(persona_ids=["risk"], languages=["fr", "de"]))
    assert res.state == "completed" and len(res.translated_ids) == 2
    langs = sorted(a.language for a in stack.results.artifacts if a.language != "en")
    assert langs == ["de", "fr"]
    fr = next(a for a in stack.results.artifacts if a.language == "fr")
    assert fr.citations and fr.content["insights"][0]["title"].startswith("[fr]")


async def test_cancel_stops_new_work_and_reports_cancelled(monkeypatch, acts, stack):
    install(monkeypatch, acts, "t1:insights:k")
    wf = MapReduceWorkflow()
    wf.cancel()
    res = await wf.run(insights_input())
    assert res.state == "cancelled" and wf.status().state == "cancelled"
    assert stack.llm.calls == [] and stack.results.artifacts == []


async def test_progress_events_use_job_subjects(monkeypatch, acts, stack):
    install(monkeypatch, acts, "t1:insights:k")
    await MapReduceWorkflow().run(insights_input(persona_ids=["risk"]))
    jid = event_job_id("t1:insights:k")
    subs = [s for s, _ in stack.bus.published]
    assert job_subject(TENANT, jid, "progress") in subs
    assert subs[-1] == job_subject(TENANT, jid, "completed")
    percents = [p["percent"] for s, p in stack.bus.published if s.endswith(".progress")]
    assert percents == sorted(percents)
    assert stack.notifications.events and stack.notifications.events[-1].kind == "completed"


# ------------------------------------------------------------------ minutes

def minutes_input(**kw):
    base = {"tenant_id": TENANT, "session_id": SESSION, "user_id": "u1", "artifact_type": "minutes",
            "spec": MINUTES.model_copy(update={"wait_s": 60}), "items": [
        {"id": "1", "title": "Budget", "start_ms": 0, "end_ms": 4000},
        {"id": "2", "title": "Risk", "start_ms": 4001, "end_ms": 9000},
    ]}
    base.update(kw)
    return PerItemInput(**base)


async def test_minutes_wait_for_corrected_transcript_then_draft(monkeypatch, acts, stack):
    shim = install(monkeypatch, acts, "t1:minutes:k")
    stack.transcripts.segments = [segment("s0", "live", pass_="live")]

    def on_attempt(name, attempt):
        if name == "process_item" and attempt == 2:  # corrected pass lands during the wait
            stack.transcripts.segments = [
                segment("s1", "Approve budget", start=0, end=3000),
                segment("s2", "Cyber risk discussed", start=4500, end=8000),
                segment("s3", "assistant noise", source="excluded", start=100, end=200),
            ]

    shim.on_attempt = on_attempt
    shim.unlimited_cap = 5
    res = await PerItemWorkflow().run(minutes_input())
    assert res.state == "completed" and res.artifact_id
    art = stack.results.artifacts[0]
    assert art.status == "draft" and art.type == "minutes" and len(art.content["items"]) == 2
    assert all("assistant noise" not in c["messages"][-1].content for c in stack.llm.calls)


async def test_minutes_deadline_without_corrected_pass_fails_items(monkeypatch, acts, stack):
    shim = install(monkeypatch, acts, "t1:minutes:k")
    shim.unlimited_cap = 2
    stack.transcripts.segments = [segment("s0", "live only", pass_="live")]
    wf = PerItemWorkflow()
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
    res = await PerItemWorkflow().run(minutes_input(items=[
        {"id": "1", "title": "Budget", "start_ms": 0, "end_ms": 4000},
        {"id": "2", "title": "Risk", "start_ms": 0, "end_ms": 4000},
    ]))
    assert res.state == "completed_with_gaps" and res.missing_items == ["Risk"]
    assert stack.results.artifacts[0].content["missing_items"] == ["Risk"]
    assert stack.results.artifacts[0].status == "draft"


async def test_insights_hands_the_job_roles_to_each_insight_activity(monkeypatch, acts, stack):
    shim = install(monkeypatch, acts, "t1:insights:k")
    seen = []
    execute = shim.execute_activity_method

    async def record(method, *a, args=(), **kw):
        if method.__name__ == "map_item":
            seen.append(args[-3:])
        return await execute(method, *a, args=args, **kw)

    shim.execute_activity_method = record
    await MapReduceWorkflow().run(insights_input(roles=["member"]))
    assert seen and all(args == ["u1", ["member"], AUDIENCE] for args in seen)


async def test_every_job_event_carries_the_correlation_id(monkeypatch, acts, stack):
    install(monkeypatch, acts, "t1:insights:k")
    await MapReduceWorkflow().run(insights_input(persona_ids=["risk"], languages=["fr"], correlation_id="req-1"))
    events = [p for _, p in stack.bus.published if "kind" in p]
    assert len(events) > 3 and {p["correlation_id"] for p in events} == {"req-1"}


# ------------------------------------------------------------------ audience access

def agenda_job():
    return agenda_input(session_id=SESSION, doc_ids=["docA"])


def minutes_job():
    return minutes_input()


@pytest.mark.parametrize(("workflow", "job"), [
    (ExtractOrGenerateWorkflow, agenda_job),
    (MapReduceWorkflow, insights_input),
    (PerItemWorkflow, minutes_job),
])
@pytest.mark.parametrize("source", ["none", "empty"])
async def test_a_session_job_without_an_audience_fails_and_does_nothing(monkeypatch, acts, stack, workflow, job, source):
    shim = install(monkeypatch, acts, "t1:job:k")
    if source == "none":
        stack.deps.session_context = None
    else:
        give_audience(stack, [])
    stack.transcripts.segments = [segment("s1", "Approve budget", start=0, end=3000)]
    wf = workflow()
    res = await wf.run(job())
    assert res.state == "failed"
    assert [(i.item_id, i.state, i.error) for i in wf.status().items] == [("audience", "failed", "no_audience")]
    assert set(shim.attempts) == {"resolve_audience", "publish_progress"}
    assert stack.llm.calls == [] and stack.results.artifacts == [] and stack.ingestor.parsed == []
    assert subjects(stack, "failed")[-1]["detail"]["reason"] == "no_audience"


@pytest.mark.parametrize(("workflow", "job"), [
    (ExtractOrGenerateWorkflow, agenda_job),
    (MapReduceWorkflow, insights_input),
    (PerItemWorkflow, minutes_job),
])
@pytest.mark.parametrize("requester", ["outsider", ""])
async def test_a_requester_outside_the_audience_gets_nothing(monkeypatch, acts, stack, workflow, job, requester):
    shim = install(monkeypatch, acts, "t1:job:k")
    stack.transcripts.segments = [segment("s1", "Approve budget", start=0, end=3000)]
    wf = workflow()
    res = await wf.run(job().model_copy(update={"user_id": requester}))
    assert res.state == "failed"
    assert [(i.item_id, i.state, i.error) for i in wf.status().items] == [
        ("audience", "failed", "requester_not_in_audience")]
    assert set(shim.attempts) == {"resolve_audience", "publish_progress"}
    assert stack.llm.calls == [] and stack.results.artifacts == [] and stack.ingestor.parsed == []
    assert subjects(stack, "failed")[-1]["detail"]["reason"] == "requester_not_in_audience"


async def test_a_history_from_before_the_requester_check_replays_the_old_branch(monkeypatch, acts, stack):
    shim = install(monkeypatch, acts, "t1:agenda:k")
    shim.patched = lambda patch_id: False
    res = await ExtractOrGenerateWorkflow().run(agenda_job().model_copy(update={"user_id": "outsider"}))
    assert res.state == "completed"


async def test_a_translation_job_never_stores_under_an_id_the_caller_picked(monkeypatch, acts, stack):
    install(monkeypatch, acts, "t1:translation:k")
    session_art = Artifact(artifact_id="art_victim", tenant_id=TENANT, session_id=SESSION, type="insights",
                           content={"insights": [{"title": "theirs", "body": "b"}]})
    await TranslateWorkflow().run(TranslateInput(
        tenant_id=TENANT, artifacts=[session_art], language="fr", audience=list(AUDIENCE), user_id="u1"))
    [victim] = stack.results.artifacts  # a parent job's translation of the session's artifact
    mine = session_art.model_copy(update={"session_id": None})
    ids = []
    for tenant, user in ((TENANT, "u2"), (TENANT, "u3"), ("t2", "u2")):
        wf = TranslateWorkflow()
        res = await wf.run(TranslateInput(tenant_id=tenant, language="fr", user_id=user,
                                          artifacts=[mine.model_copy(update={"tenant_id": tenant})]))
        assert res.state == "completed" and wf.status().result_refs == res.artifact_ids
        assert res.artifact_ids == [stack.results.artifacts[-1].artifact_id]
        ids += res.artifact_ids
    assert len({victim.artifact_id, *ids}) == 4


async def test_documents_the_audience_may_not_read_are_dropped_before_parsing(monkeypatch, acts, stack):
    install(monkeypatch, acts, "t1:agenda:k")
    give_audience(stack, ["A", "B"], {(TENANT, "A"): {"g1"}})
    stack.documents.add(blob_for(TENANT, "secret", "# S\n## Agenda\n- SECRETMERGER | A | 1\n")
                        .model_copy(update={"acl_principals": ["g1"]}))
    wf = ExtractOrGenerateWorkflow()
    res = await wf.run(agenda_input(session_id=SESSION, user_id="A", doc_ids=["secret", "docA"]))
    assert res.state == "completed_with_gaps" and res.failed == ["access:secret"]
    assert next(i.error for i in wf.status().items if i.item_id == "access:secret") == "not_readable_by_audience"
    assert stack.ingestor.parsed == ["docA"]
    assert "SECRETMERGER" not in stack.results.artifacts[0].model_dump_json()


async def test_a_personal_job_reads_only_what_the_requester_may(monkeypatch, acts, stack):
    install(monkeypatch, acts, "t1:agenda:k")
    stack.documents.add(blob_for(TENANT, "secret", "# S").model_copy(update={"acl_principals": ["g1"]}))
    res = await ExtractOrGenerateWorkflow().run(agenda_input(user_id="B", doc_ids=["secret"]))
    assert res.state == "failed" and res.failed == ["access:secret"]
    assert stack.ingestor.parsed == [] and stack.llm.calls == []


@pytest.mark.parametrize(("workflow", "job", "item"), [
    (ExtractOrGenerateWorkflow, agenda_job, "agenda"),
    (PerItemWorkflow, minutes_job, "assemble"),
    (MapReduceWorkflow, lambda: insights_input(persona_ids=["risk"]), "merge:risk"),
])
async def test_an_audience_that_grows_while_the_job_runs_gets_nothing_stored(monkeypatch, acts, stack, workflow, job, item):
    shim = install(monkeypatch, acts, "t1:job:k")
    stack.transcripts.segments = [segment("s1", "Approve budget", start=0, end=3000),
                                  segment("s2", "Cyber risk", start=4500, end=8000)]

    def on_attempt(name, attempt):
        if name == "store_artifact":
            give_audience(stack, [*AUDIENCE, "newcomer"])

    shim.on_attempt = on_attempt
    wf = workflow()
    res = await wf.run(job())
    assert res.state == "failed" and stack.results.artifacts == []
    assert "audience_changed" in next(i.error for i in wf.status().items if i.item_id == item)


@pytest.mark.parametrize(("workflow", "job", "item"), [
    (ExtractOrGenerateWorkflow, agenda_job, "agenda"),
    (PerItemWorkflow, minutes_job, "assemble"),
    (MapReduceWorkflow, lambda: insights_input(persona_ids=["risk"]), "merge:risk"),
])
@pytest.mark.parametrize(("leaves", "stored"), [("u1", False), ("u2", True)])
async def test_a_member_removed_while_the_job_runs_gets_it_only_if_not_the_requester(
    monkeypatch, acts, stack, workflow, job, item, leaves, stored
):
    shim = install(monkeypatch, acts, "t1:job:k")
    give_audience(stack, ["u1", "u2"])
    stack.transcripts.segments = [segment("s1", "Approve budget", start=0, end=3000),
                                  segment("s2", "Cyber risk", start=4500, end=8000)]

    def on_attempt(name, attempt):
        if name == "store_artifact":
            give_audience(stack, [m for m in ("u1", "u2") if m != leaves])

    shim.on_attempt = on_attempt
    wf = workflow()
    res = await wf.run(job())
    assert (res.state != "failed") is stored and bool(stack.results.artifacts) is stored
    if not stored:
        assert "requester_not_in_audience" in next(i.error for i in wf.status().items if i.item_id == item)
        assert subjects(stack, "failed") and not subjects(stack, "completed")


async def test_a_translation_is_not_stored_for_a_requester_who_left(monkeypatch, acts, stack):
    shim = install(monkeypatch, acts, "t1:insights:k")

    def on_attempt(name, attempt):
        if name == "translate_artifact":
            give_audience(stack, ["someone-else"])

    shim.on_attempt = on_attempt
    art = Artifact(artifact_id="art_a", tenant_id=TENANT, session_id=SESSION, type="insights",
                   content={"insights": [{"title": "t", "body": "b"}]})
    wf = TranslateWorkflow()
    res = await wf.run(TranslateInput(
        tenant_id=TENANT, artifacts=[art], language="fr", audience=["u1", "someone-else"], user_id="u1",
        session_id=SESSION))
    assert res.state == "failed" and stack.results.artifacts == []
    assert "requester_not_in_audience" in wf.status().items[0].error


async def test_a_translated_artifact_is_not_stored_after_the_audience_grew(monkeypatch, acts, stack):
    shim = install(monkeypatch, acts, "t1:insights:k")

    def on_attempt(name, attempt):
        if name == "translate_artifact":
            give_audience(stack, [*AUDIENCE, "newcomer"])

    shim.on_attempt = on_attempt
    res = await MapReduceWorkflow().run(insights_input(persona_ids=["risk"], languages=["fr"]))
    assert res.translated_ids == [] and [a.language for a in stack.results.artifacts] == ["en"]


@pytest.mark.parametrize(("session", "language", "state"), [
    (SESSION, "fr", "failed"),  # a new session artifact from the caller's content
    (SESSION, "en", "completed"),  # same language: the caller's own id, so nothing may be written
    (None, "en", "completed"),
])
async def test_a_translation_job_cannot_write_a_caller_supplied_session_artifact(
    monkeypatch, acts, stack, session, language, state
):
    install(monkeypatch, acts, "t1:translation:k")
    art = Artifact(artifact_id="art_victim", tenant_id=TENANT, session_id=session, type="insights",
                   content={"insights": [{"title": "mine", "body": "b"}]})
    res = await TranslateWorkflow().run(TranslateInput(tenant_id=TENANT, artifacts=[art], language=language))
    assert res.state == state and stack.results.artifacts == []


async def test_a_requester_who_left_stops_the_remaining_merges(monkeypatch, acts, stack):
    shim = install(monkeypatch, acts, "t1:job:k")
    give_audience(stack, ["u1", "u2"])
    stack.transcripts.segments = [segment("s1", "Approve budget", start=0, end=3000),
                                  segment("s2", "Cyber risk", start=4500, end=8000)]
    seen = []

    def on_attempt(name, attempt):
        if name == "store_artifact":
            seen.append(len(stack.llm.calls))
            give_audience(stack, ["u2"])

    shim.on_attempt = on_attempt
    res = await MapReduceWorkflow().run(insights_input(persona_ids=["risk", "strategy"]))
    assert res.state == "failed" and stack.results.artifacts == []
    assert len(seen) == 1 and len(stack.llm.calls) == seen[0]  # no model call after the refusal
