"""Activity logic without Temporal: idempotency, schema repair, error mapping, citations, minutes rules."""
from __future__ import annotations

import json
from datetime import timedelta

import pytest
from conftest import SESSION, TENANT, override, segment
from temporalio.exceptions import ApplicationError
from temporalio.testing import ActivityEnvironment

from aiplane.core.events import job_subject
from aiplane.core.models import Artifact, Citation, JobEvent
from aiplane.core.ports import NonRetryable, RateLimited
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
    assert ref.title == "Board Pack"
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


async def test_index_document_heartbeats_and_returns_result(acts, stack):
    await parse_all(acts, ("docA",))
    beats = []
    env = ActivityEnvironment()
    env.on_heartbeat = lambda *a: beats.append(a)
    result = await env.run(acts.index_document, TENANT, "docA")
    assert result["chunks"] > 0 and stack.ingestor.indexed == ["docA"]
    assert beats, "index_document must heartbeat while indexing"


async def test_detect_agenda_extracts_only_when_present(acts):
    await parse_all(acts)
    found = await run(acts.detect_agenda, TENANT, ["docA"])
    assert [i.title for i in found.items] == ["Approve budget", "Review risk register"]
    assert found.items[0].presenter == "Alice" and found.items[0].page == 3
    assert await run(acts.detect_agenda, TENANT, ["docB"]) is None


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
    assert len(stack.cache) == 1  # only the parse entry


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


# ------------------------------------------------------------------ agenda

async def test_agenda_from_candidate_makes_no_model_call(acts, stack):
    await parse_all(acts)
    candidate = await run(acts.detect_agenda, TENANT, ["docA"])
    art = await run(acts.agenda_from_candidate, TENANT, SESSION, candidate)
    assert stack.llm.calls == []
    assert art.status == "draft" and art.content["source"] == "extracted"
    assert [i["title"] for i in art.content["items"]] == ["Approve budget", "Review risk register"]
    assert art.citations and art.citations[0].doc_id == "docA"
    again = await run(acts.agenda_from_candidate, TENANT, SESSION, candidate)
    assert again.artifact_id == art.artifact_id


async def test_generated_agenda_cites_sections_and_counts_uncited(acts, stack):
    override(stack, "items", {"items": [
        {"title": "ok", "page": 3, "presenter": None, "citation_ids": ["E1"]},
        {"title": "bogus id", "page": 1, "presenter": None, "citation_ids": ["E99"]},
        {"title": "none", "page": 1, "presenter": None, "citation_ids": []},
    ]})
    refs = await parse_all(acts, ("docB",))
    summaries = await summarise_all(acts, refs)
    art = await run(acts.generate_agenda, TENANT, SESSION, ["docB"], summaries)
    assert [i["title"] for i in art.content["items"]] == ["ok"]
    assert art.content["uncited_dropped"] == 2
    assert art.content["invalid_citation_ids_dropped"] == 1
    assert art.content["source"] == "generated" and art.status == "draft"
    cite = art.content["items"][0]["citations"][0]
    assert cite["doc_id"] == "docB" and cite["section_id"]


# ------------------------------------------------------------------ insights

async def prepared(acts):
    refs = await parse_all(acts)
    return await summarise_all(acts, refs)


async def test_generate_insight_retrieves_in_scope_and_cites(acts, stack):
    summaries = await prepared(acts)
    art = await run(
        acts.generate_insight, TENANT, SESSION, "risk",
        {"id": "a1", "title": "Budget capex increase"}, ["docA"], summaries, "u1",
    )
    req = stack.retriever.requests[-1]
    assert req.scope.doc_ids == ["docA"] and req.tenant_id == TENANT and req.user_id == "u1"
    assert "Budget capex increase" in req.query
    assert art.persona_id == "risk" and art.type == "insights"
    system = stack.llm.calls[-1]["messages"][0].content
    assert "risk advisor" in system
    assert "Document summaries" in stack.llm.calls[-1]["messages"][-1].content
    ins = art.content["insights"][0]
    assert ins["citations"][0]["doc_id"] == "docA" and ins["agenda_item"] == "Budget capex increase"


async def test_insight_citation_verification_drops_invalid_ids(acts, stack):
    override(stack, "insights", {"insights": [
        {"title": "valid", "body": "x", "severity": "high", "citation_ids": ["E1"]},
        {"title": "bad id", "body": "y", "severity": "low", "citation_ids": ["E42"]},
        {"title": "no cite", "body": "z", "severity": "low", "citation_ids": []},
        {"title": "text cite", "body": "uses [E1] inline", "severity": "low", "citation_ids": []},
    ]})
    summaries = await prepared(acts)
    art = await run(acts.generate_insight, TENANT, SESSION, "risk",
                    {"id": "a1", "title": "Budget capex"}, ["docA"], summaries, "u1")
    assert [i["title"] for i in art.content["insights"]] == ["valid", "text cite"]
    assert art.content["uncited_dropped"] == 2
    assert art.content["invalid_citation_ids_dropped"] == 1
    assert all(i["citation_ids"] == ["E1"] for i in art.content["insights"])


async def test_insight_with_no_evidence_returns_none_without_model_call(acts, stack):
    await parse_all(acts, ("docA",))
    before = len(stack.llm.calls)
    art = await run(acts.generate_insight, TENANT, SESSION, "risk",
                    {"id": "a1", "title": "zzzz qqqq"}, ["docA"], [], "u1")
    assert art is None and len(stack.llm.calls) == before


async def test_insight_unknown_persona_is_non_retryable(acts):
    await parse_all(acts, ("docA",))
    with pytest.raises(ApplicationError) as err:
        await run(acts.generate_insight, TENANT, SESSION, "nobody",
                  {"title": "Budget"}, ["docA"], [], "u1")
    assert err.value.non_retryable


async def test_insight_rerun_is_idempotent(acts, stack):
    summaries = await prepared(acts)
    args = (TENANT, SESSION, "risk", {"id": "a1", "title": "Budget capex"}, ["docA"], summaries, "u")
    first = await run(acts.generate_insight, *args)
    calls = len(stack.llm.calls)
    second = await run(acts.generate_insight, *args)
    assert len(stack.llm.calls) == calls
    assert first.artifact_id == second.artifact_id and first.content == second.content


async def test_merge_dedupes_by_title_keeps_highest_severity(acts, stack):
    def art(pid, title, sev, cite_doc):
        return Artifact(
            artifact_id=f"a-{pid}-{title}", tenant_id=TENANT, session_id=SESSION, type="insights",
            persona_id=pid, input_hash=f"h-{pid}", content={"insights": [{
                "title": title, "body": "b", "severity": sev, "citation_ids": ["E1"],
                "citations": [Citation(doc_id=cite_doc).model_dump()]}],
                "uncited_dropped": 1},
        ).model_dump(mode="json")

    merged = await run(acts.merge_insights, TENANT, SESSION, [
        art("risk", "Capex   rising!", "low", "d1"), art("risk", "capex rising", "high", "d2"),
        art("risk", "Other", "medium", "d1"),
    ])
    assert stack.llm.calls == []
    titles = {i["title"]: i["severity"] for i in merged.content["insights"]}
    assert titles == {"capex rising": "high", "Other": "medium"}
    assert merged.content["uncited_dropped"] == 3
    assert merged.persona_id == "risk" and merged.status == "draft"
    partial = await run(acts.merge_insights, TENANT, SESSION, [], 2)
    assert partial.status == "partial"


# ------------------------------------------------------------------ translation

async def make_insights_artifact(acts):
    summaries = await prepared(acts)
    return await run(acts.generate_insight, TENANT, SESSION, "risk",
                     {"id": "a1", "title": "Budget capex"}, ["docA"], summaries, "u")


def shape(node):
    if isinstance(node, dict):
        return {k: shape(v) for k, v in node.items()}
    if isinstance(node, list):
        return [shape(v) for v in node]
    return type(node).__name__


async def test_translation_preserves_structure_and_citations(acts, stack):
    art = await make_insights_artifact(acts)
    before = len(stack.llm.calls)
    out = await run(acts.translate_artifact, TENANT, art, "fr")
    assert len(stack.llm.calls) == before + 1  # one batched call
    assert out.language == "fr" and out.type == art.type and out.persona_id == art.persona_id
    assert shape(out.content) == shape(art.content)
    assert out.citations == art.citations
    src, dst = art.content["insights"][0], out.content["insights"][0]
    assert dst["title"] == f"[fr] {src['title']}" and dst["body"].startswith("[fr] ")
    assert dst["citation_ids"] == src["citation_ids"] and dst["citations"] == src["citations"]
    assert dst["severity"] == src["severity"]
    assert "[E1]" in dst["body"]
    assert out.artifact_id != art.artifact_id


async def test_translation_is_cached(acts, stack):
    art = await make_insights_artifact(acts)
    await run(acts.translate_artifact, TENANT, art, "fr")
    calls = len(stack.llm.calls)
    again = await run(acts.translate_artifact, TENANT, art, "fr")
    assert len(stack.llm.calls) == calls and again.content["insights"][0]["title"].startswith("[fr]")


async def test_translation_length_mismatch_is_repaired_then_fails(acts, stack):
    art = await make_insights_artifact(acts)
    override(stack, "text", {"text": json.dumps(["only one"])})
    with pytest.raises(ApplicationError) as err:
        await run(acts.translate_artifact, TENANT, art, "fr")
    assert err.value.non_retryable


async def test_translation_same_language_is_identity(acts, stack):
    art = await make_insights_artifact(acts)
    calls = len(stack.llm.calls)
    assert (await run(acts.translate_artifact, TENANT, art, "en")) == art
    assert len(stack.llm.calls) == calls


async def test_translation_rejects_other_tenant(acts):
    art = Artifact(artifact_id="x", tenant_id="other", type="agenda", content={})
    with pytest.raises(ApplicationError) as err:
        await run(acts.translate_artifact, TENANT, art, "fr")
    assert err.value.type == "TenantMismatch"


# ------------------------------------------------------------------ minutes

async def test_minutes_exclude_assistant_segments(acts, stack):
    stack.transcripts.segments = [
        segment("s1", "We approve the budget."),
        segment("s2", "ASSISTANT SECRET REPLY", source="assistant", start=1000, end=2000),
        segment("s3", "Live only line", pass_="live", start=2000, end=3000),
    ]
    out = await run(acts.minutes_for_item, TENANT, SESSION, {"id": "1", "title": "Budget"},
                    {"start_ms": 0, "end_ms": 5000})
    prompt = stack.llm.calls[-1]["messages"][-1].content
    assert "We approve the budget." in prompt
    assert "ASSISTANT SECRET REPLY" not in prompt and "Live only line" not in prompt
    assert out["citations"][0]["external_source"] == "transcript"
    assert out["citations"][0]["block_id"] == "s1"


async def test_minutes_refuse_live_only_transcript_with_retryable_error(acts, stack):
    stack.transcripts.segments = [
        segment("s1", "live words", pass_="live"),
        segment("s2", "assistant words", source="assistant"),
    ]
    with pytest.raises(ApplicationError) as err:
        await run(acts.minutes_for_item, TENANT, SESSION, {"title": "Budget"}, None)
    assert not err.value.non_retryable and err.value.type == "TranscriptNotReady"
    assert stack.llm.calls == []


async def test_minutes_window_without_segments_skips_model(acts, stack):
    stack.transcripts.segments = [segment("s1", "early", start=0, end=1000)]
    out = await run(acts.minutes_for_item, TENANT, SESSION, {"title": "Late"},
                    {"start_ms": 50_000, "end_ms": 60_000})
    assert out["no_transcript"] and stack.llm.calls == []


async def test_assemble_minutes_is_always_draft(acts, stack):
    stack.transcripts.segments = [segment("s1", "We approve the budget.")]
    item = await run(acts.minutes_for_item, TENANT, SESSION, {"id": "1", "title": "Budget"}, None)
    art = await run(acts.assemble_minutes, TENANT, SESSION, [item], ["Other item"])
    assert art.status == "draft" and art.type == "minutes"
    assert art.content["missing_items"] == ["Other item"]
    assert art.citations and art.citations[0].block_id == "s1"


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


async def test_tree_of_other_tenant_is_not_visible(acts, stack):
    await run(acts.fetch_and_parse, TENANT, "docA")
    with pytest.raises(ApplicationError):
        await run(acts.summarise_section, "t2", "docA", "s2")


def test_summary_ref_is_small():
    ref = SectionSummaryRef(doc_id="d", section_id="s", key="k" * 64, long_tokens=10, short_tokens=2)
    assert len(ref.model_dump_json()) < 300

