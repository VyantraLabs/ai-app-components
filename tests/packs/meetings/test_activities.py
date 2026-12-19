"""Agenda, insights, translation and minutes behaviour of the recipe activities, with the meetings pack."""
from __future__ import annotations

import json

import pytest
from temporalio.exceptions import ApplicationError
from temporalio.testing import ActivityEnvironment

from aiplane.core.models import Artifact, Citation
from aiplane.genflow.ports import WorkItem

from .conftest import (
    AGENDA,
    AUDIENCE,
    INSIGHTS,
    MINUTES,
    SESSION,
    TENANT,
    override,
    segment,
)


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


# ------------------------------------------------------------------ agenda

async def test_detect_agenda_extracts_only_when_present(acts):
    await parse_all(acts)
    found = await run(acts.extract_structure, TENANT, "agenda", ["docA"])
    assert [i.title for i in found] == ["Approve budget", "Review risk register"]
    assert found[0].fields["presenter"] == "Alice" and found[0].page == 3
    assert await run(acts.extract_structure, TENANT, "agenda", ["docB"]) is None


# ------------------------------------------------------------------ agenda

async def test_agenda_from_candidate_makes_no_model_call(acts, stack):
    await parse_all(acts)
    found = await run(acts.extract_structure, TENANT, "agenda", ["docA"])
    art = await run(acts.artifact_from_structure, TENANT, SESSION, "agenda", AGENDA, found, AUDIENCE)
    assert stack.llm.calls == []
    assert art.status == "draft" and art.content["source"] == "extracted"
    assert [i["title"] for i in art.content["items"]] == ["Approve budget", "Review risk register"]
    assert art.citations and art.citations[0].doc_id == "docA"
    again = await run(acts.artifact_from_structure, TENANT, SESSION, "agenda", AGENDA, found, AUDIENCE)
    assert again.artifact_id == art.artifact_id


async def test_generated_agenda_cites_sections_and_counts_uncited(acts, stack):
    override(stack, "items", {"items": [
        {"title": "ok", "page": 3, "presenter": None, "citation_ids": ["E1"]},
        {"title": "bogus id", "page": 1, "presenter": None, "citation_ids": ["E99"]},
        {"title": "none", "page": 1, "presenter": None, "citation_ids": []},
    ]})
    refs = await parse_all(acts, ("docB",))
    summaries = await summarise_all(acts, refs)
    art = await run(acts.generate_artifact, TENANT, SESSION, "agenda", AGENDA, ["docB"], summaries, AUDIENCE)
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
        acts.map_item, TENANT, SESSION, "insights", INSIGHTS, "risk",
        WorkItem(id="a1", title="Budget capex increase"), ["docA"], summaries, "u1", None, AUDIENCE,
    )
    req = stack.retriever.requests[-1]
    assert req.scope.doc_ids == ["docA"] and req.tenant_id == TENANT and req.audience == AUDIENCE
    assert "Budget capex increase" in req.query
    assert art.persona_id == "risk" and art.type == "insights"
    system = stack.llm.calls[-1]["messages"][0].content
    assert "risk advisor" in system
    assert "Document summaries" in stack.llm.calls[-1]["messages"][-1].content
    ins = art.content["insights"][0]
    assert ins["citations"][0]["doc_id"] == "docA" and ins["item_title"] == "Budget capex increase"


async def test_insight_citation_verification_drops_invalid_ids(acts, stack):
    override(stack, "insights", {"insights": [
        {"title": "valid", "body": "x", "severity": "high", "citation_ids": ["E1"]},
        {"title": "bad id", "body": "y", "severity": "low", "citation_ids": ["E42"]},
        {"title": "no cite", "body": "z", "severity": "low", "citation_ids": []},
        {"title": "text cite", "body": "uses [E1] inline", "severity": "low", "citation_ids": []},
    ]})
    summaries = await prepared(acts)
    art = await run(acts.map_item, TENANT, SESSION, "insights", INSIGHTS, "risk",
                    WorkItem(id="a1", title="Budget capex"), ["docA"], summaries, "u1", None, AUDIENCE)
    assert [i["title"] for i in art.content["insights"]] == ["valid", "text cite"]
    assert art.content["uncited_dropped"] == 2
    assert art.content["invalid_citation_ids_dropped"] == 1
    assert all(i["citation_ids"] == ["E1"] for i in art.content["insights"])


async def test_insight_with_no_evidence_returns_none_without_model_call(acts, stack):
    await parse_all(acts, ("docA",))
    before = len(stack.llm.calls)
    art = await run(acts.map_item, TENANT, SESSION, "insights", INSIGHTS, "risk",
                    WorkItem(id="a1", title="zzzz qqqq"), ["docA"], [], "u1", None, AUDIENCE)
    assert art is None and len(stack.llm.calls) == before


async def test_insight_unknown_persona_is_non_retryable(acts):
    await parse_all(acts, ("docA",))
    with pytest.raises(ApplicationError) as err:
        await run(acts.map_item, TENANT, SESSION, "insights", INSIGHTS, "nobody",
                  WorkItem(title="Budget"), ["docA"], [], "u1", None, AUDIENCE)
    assert err.value.non_retryable


async def test_insight_rerun_is_idempotent(acts, stack):
    summaries = await prepared(acts)
    args = (TENANT, SESSION, "insights", INSIGHTS, "risk", WorkItem(id="a1", title="Budget capex"), ["docA"], summaries, "u", None, AUDIENCE)
    first = await run(acts.map_item, *args)
    calls = len(stack.llm.calls)
    second = await run(acts.map_item, *args)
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

    merged = await run(acts.merge_items, TENANT, SESSION, "insights", INSIGHTS, [
        art("risk", "Capex   rising!", "low", "d1"), art("risk", "capex rising", "high", "d2"),
        art("risk", "Other", "medium", "d1"),
    ], 0, "", AUDIENCE)
    assert stack.llm.calls == []
    titles = {i["title"]: i["severity"] for i in merged.content["insights"]}
    assert titles == {"capex rising": "high", "Other": "medium"}
    assert merged.content["uncited_dropped"] == 3
    assert merged.persona_id == "risk" and merged.status == "draft"
    partial = await run(acts.merge_items, TENANT, SESSION, "insights", INSIGHTS, [], 2, "", AUDIENCE)
    assert partial.status == "partial"


# ------------------------------------------------------------------ translation

async def make_insights_artifact(acts):
    summaries = await prepared(acts)
    return await run(acts.map_item, TENANT, SESSION, "insights", INSIGHTS, "risk",
                     WorkItem(id="a1", title="Budget capex"), ["docA"], summaries, "u", None, AUDIENCE)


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
        segment("s2", "ASSISTANT SECRET REPLY", source="excluded", start=1000, end=2000),
        segment("s3", "Live only line", pass_="live", start=2000, end=3000),
    ]
    out = await run(acts.process_item, TENANT, SESSION, "minutes", MINUTES,
                    WorkItem(id="1", title="Budget", start_ms=0, end_ms=5000), None, "", AUDIENCE)
    prompt = stack.llm.calls[-1]["messages"][-1].content
    assert "We approve the budget." in prompt
    assert "ASSISTANT SECRET REPLY" not in prompt and "Live only line" not in prompt
    assert out["citations"][0]["external_source"] == "transcript"
    assert out["citations"][0]["block_id"] == "s1"


async def test_minutes_refuse_live_only_transcript_with_retryable_error(acts, stack):
    stack.transcripts.segments = [
        segment("s1", "live words", pass_="live"),
        segment("s2", "assistant words", source="excluded"),
    ]
    with pytest.raises(ApplicationError) as err:
        await run(acts.process_item, TENANT, SESSION, "minutes", MINUTES, WorkItem(title="Budget"),
                  None, "", AUDIENCE)
    assert not err.value.non_retryable and err.value.type == "TranscriptNotReady"
    assert stack.llm.calls == []


async def test_minutes_window_without_segments_skips_model(acts, stack):
    stack.transcripts.segments = [segment("s1", "early", start=0, end=1000)]
    out = await run(acts.process_item, TENANT, SESSION, "minutes", MINUTES,
                    WorkItem(title="Late", start_ms=50_000, end_ms=60_000),
                    None, "", AUDIENCE)
    assert out["no_transcript"] and stack.llm.calls == []


async def test_assemble_minutes_is_always_draft(acts, stack):
    stack.transcripts.segments = [segment("s1", "We approve the budget.")]
    item = await run(acts.process_item, TENANT, SESSION, "minutes", MINUTES, WorkItem(id="1", title="Budget"),
                     None, "", AUDIENCE)
    art = await run(acts.assemble_items, TENANT, SESSION, "minutes", MINUTES, [item], ["Other item"], "", AUDIENCE)
    assert art.status == "draft" and art.type == "minutes"
    assert art.content["missing_items"] == ["Other item"]
    assert art.citations and art.citations[0].block_id == "s1"


# ------------------------------------------------------------------ audience access

async def test_map_and_process_item_search_as_the_audience(acts, stack):
    await parse_all(acts)
    item = WorkItem(id="a1", title="Budget capex increase")
    await run(acts.map_item, TENANT, SESSION, "insights", INSIGHTS, "risk", item, ["docA"], [], "u1", [], ["u1", "u2"])
    assert stack.retriever.requests[-1].audience == ["u1", "u2"]
    spec = MINUTES.model_copy(update={"evidence": "retrieval"})
    await run(acts.process_item, TENANT, SESSION, "minutes", spec, item, ["docA"], "u1", ["u1", "u2"])
    assert stack.retriever.requests[-1].audience == ["u1", "u2"]


@pytest.mark.parametrize("audience", [None, []])
async def test_a_session_item_without_an_audience_is_refused(acts, stack, audience):
    await parse_all(acts)
    item = WorkItem(id="a1", title="Budget")
    calls = [
        (acts.map_item, TENANT, SESSION, "insights", INSIGHTS, "risk", item, ["docA"], [], "u1", [], audience),
        (acts.process_item, TENANT, SESSION, "minutes", MINUTES, item, [], "u1", audience),
        (acts.generate_artifact, TENANT, SESSION, "agenda", AGENDA, ["docB"], [], audience),
    ]
    for fn, *args in calls:
        with pytest.raises(ApplicationError) as err:
            await run(fn, *args)
        assert err.value.type == "NoAudience"
    assert stack.llm.calls == [] and stack.retriever.requests == []


async def test_shared_ids_follow_the_audience_and_not_the_requester(acts, stack):
    for fn, head in ((acts.merge_items, ([], 0)), (acts.assemble_items, ([], []))):
        spec = INSIGHTS if fn == acts.merge_items else MINUTES.model_copy(update={"evidence": "retrieval"})
        args = (TENANT, SESSION, "insights", spec, *head)
        one = await run(fn, *args, "u1", ["u1", "u2"])
        two = await run(fn, *args, "u2", ["u2", "u1"])
        other = await run(fn, *args, "u1", ["u1"])
        assert one.artifact_id == two.artifact_id != other.artifact_id
        personal = (TENANT, None, "insights", spec, *head)
        assert (await run(fn, *personal, "u1", None)).artifact_id != (await run(fn, *personal, "u2", None)).artifact_id
