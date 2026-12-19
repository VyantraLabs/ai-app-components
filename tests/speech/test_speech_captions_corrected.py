from pathlib import Path

from aiplane.core.config import load_config
from aiplane.core.llm import FakeLLM
from aiplane.core.models import Segment
from aiplane.limiter import InMemoryTokenLimiter
from aiplane.speech import (
    CaptionTranslator,
    CorrectedPass,
    EngineResult,
    ExcludedSpans,
    FakeBatchEngine,
    InMemorySegmentStore,
    VoiceRegistry,
)

CFG = load_config(Path(__file__).parents[2] / "config/default.yaml")
A, B = [1.0, 0.0], [0.0, 1.0]


class Budget:
    def __init__(self, level="normal"):
        self.level = level
        self.recorded = 0

    def degradation(self, tenant_id, session_id):
        return self.level

    def record(self, tenant_id, session_id, usage):
        self.recorded += usage.total


def seg(text="Good morning", lang="en"):
    return Segment(segment_id="x", tenant_id="t1", session_id="s1", start_ms=0, end_ms=1000,
                   text=text, language=lang)


def translator(langs, budget=None):
    llm = FakeLLM(responder=lambda m, model, schema: {"text": "T:" + m[-1].content.split("Text:\n")[-1]})
    return CaptionTranslator(llm, InMemoryTokenLimiter(), CFG, lambda s: set(langs), budget), llm


async def test_translates_only_subscribed_languages_and_caches():
    tr, llm = translator({"en", "fr", "ar"})
    out = await tr.translate_final(seg())
    assert set(out) == {"fr", "ar"} and len(llm.calls) == 2
    assert out["fr"] == "T:Good morning"
    assert llm.calls[0]["model"] == "gpt-4o-mini"  # small tier
    await tr.translate_final(seg())
    assert len(llm.calls) == 2  # cached


async def test_no_subscribers_means_no_calls():
    tr, llm = translator({"en"})
    assert await tr.translate_final(seg()) == {}
    assert llm.calls == []


async def test_budget_pause_skips_interim_but_not_finals():
    budget = Budget("pause_interim_translation")
    tr, llm = translator({"fr"}, budget)
    assert await tr.translate_interim("t1", "s1", "good mor") == {}
    assert llm.calls == []
    assert set(await tr.translate_final(seg())) == {"fr"}
    assert budget.recorded > 0
    budget.level = "pause_insights"  # only insights are paused at this level
    assert set(await tr.translate_interim("t1", "s1", "good")) == {"fr"}


def results():
    return [
        EngineResult(text="hello all", start_ms=0, end_ms=1000, engine_speaker="S0", speaker_embedding=A),
        EngineResult(text="hey assistant", start_ms=1000, end_ms=2000, engine_speaker="S0"),
        EngineResult(text="yes agreed", start_ms=2000, end_ms=3000, engine_speaker="S1", speaker_embedding=B),
        EngineResult(text="me too", start_ms=3000, end_ms=4000, engine_speaker="S1", speaker_embedding=B),
    ]


async def make_pass(enrolled=True):
    voices, store, spans = VoiceRegistry(), InMemorySegmentStore(), ExcludedSpans()
    spans.add(1000, 2000, "reply")
    if enrolled:
        await voices.enroll("t1", "alice", A, consent=True)
    return CorrectedPass(FakeBatchEngine(results()), voices, store, spans), store


async def test_corrected_pass_groups_matches_and_drops_assistant():
    cp, _ = await make_pass()
    res = await cp.run("t1", "s1", "s3://audio.wav")
    assert res.segment_count == 3 and res.groups == ["vg-S0", "vg-S1"]
    assert res.unnamed_groups == ["vg-S1"]
    segs = await cp.corrected_segments("t1", "s1")
    assert [s.text for s in segs] == ["hello all", "yes agreed", "me too"]
    assert [s.speaker_id for s in segs] == ["alice", None, None]
    assert all(s.pass_ == "corrected" for s in segs)


async def test_naming_a_group_updates_every_segment_of_that_group_and_survives_rerun():
    cp, _ = await make_pass()
    await cp.run("t1", "s1", "uri")
    assert await cp.name_group("t1", "s1", "vg-S1", "bob") == 2
    segs = await cp.corrected_segments("t1", "s1")
    assert [s.speaker_id for s in segs] == ["alice", "bob", "bob"]
    res = await cp.run("t1", "s1", "uri")
    assert res.unnamed_groups == []
    assert [s.speaker_id for s in await cp.corrected_segments("t1", "s1")] == ["alice", "bob", "bob"]


async def test_corrected_segments_exclude_live_and_assistant():
    cp, store = await make_pass()
    await cp.run("t1", "s1", "uri")
    await store.upsert(Segment(segment_id="live1", tenant_id="t1", session_id="s1", start_ms=0,
                               end_ms=10, text="live", pass_="live"))
    await store.upsert(Segment(segment_id="asst1", tenant_id="t1", session_id="s1", start_ms=1,
                               end_ms=10, text="assistant", pass_="corrected", source="excluded"))
    texts = [s.text for s in await cp.corrected_segments("t1", "s1")]
    assert "live" not in texts and "assistant" not in texts and len(texts) == 3
    assert await cp.corrected_segments("t2", "s1") == []
