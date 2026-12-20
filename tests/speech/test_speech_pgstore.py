"""SegmentStore and VoiceStore behaviour, asserted against the in-memory and PostgreSQL stores alike."""
import asyncio
import json
import logging
import uuid

import psycopg
import pytest
from cryptography.fernet import Fernet
from support.tenant_backstop import assert_tenant_backstop, shared_connection_factory

from aiplane.core.bus import InMemoryBus
from aiplane.core.models import Segment
from aiplane.realtime import InMemoryPublisher
from aiplane.speech.engine import EngineResult, FakeSpeechEngine
from aiplane.speech.pgstore import PostgresSegmentStore, PostgresVoiceStore
from aiplane.speech.pipeline import LiveTranscriber
from aiplane.speech.spans import ExcludedSpans
from aiplane.speech.store import InMemorySegmentStore, segment_id
from aiplane.speech.voices import InMemoryVoiceStore, VoiceRegistry

pytest_plugins = ["support.pg"]


KEY = Fernet.generate_key()


@pytest.fixture(scope="module")
def pg_speech(pg_app_conninfo):
    asyncio.run(PostgresSegmentStore(pg_app_conninfo).create_schema())
    return pg_app_conninfo


POSTGRES = pytest.param("postgres", marks=pytest.mark.integration)


@pytest.fixture(params=["memory", POSTGRES])
def segments(request):
    if request.param == "memory":
        return InMemorySegmentStore()
    return PostgresSegmentStore(request.getfixturevalue("pg_speech"))


@pytest.fixture(params=["memory", POSTGRES])
def voices(request):
    if request.param == "memory":
        return InMemoryVoiceStore()
    return PostgresVoiceStore(KEY, request.getfixturevalue("pg_speech"))


@pytest.fixture
def tenant() -> str:
    return f"t-{uuid.uuid4().hex[:8]}"


def seg(tenant: str, start_ms: int, pass_: str = "live", session: str = "s1", **kw) -> Segment:
    fields = {"text": f"words at {start_ms}", "end_ms": start_ms + 500, "confidence": 0.83, **kw}
    return Segment(
        segment_id=segment_id(tenant, session, pass_, start_ms), tenant_id=tenant, session_id=session,
        start_ms=start_ms, pass_=pass_, **fields,
    )


async def test_upsert_reports_new_changed_and_unchanged(segments, tenant):
    first = seg(tenant, 0)
    assert await segments.upsert(first) is True
    assert await segments.upsert(first.model_copy()) is False
    edited = first.model_copy(update={"text": "revised", "speaker_id": "sp1", "voice_group_id": "g1"})
    assert await segments.upsert(edited) is True
    assert await segments.list(tenant, "s1") == [edited]


async def test_segment_fields_round_trip(segments, tenant):
    original = seg(tenant, 1200, text="مرحبا hello", language="ar", confidence=0.1 + 0.2,
                   is_final=False, source="excluded", voice_group_id="g2", speaker_id="sp9")
    await segments.upsert(original)
    assert await segments.list(tenant, "s1") == [original]


async def test_list_orders_by_start_and_filters_by_pass(segments, tenant):
    live = [seg(tenant, 3000), seg(tenant, 0)]
    corrected = seg(tenant, 1000, "corrected")
    for s in (*live, corrected):
        await segments.upsert(s)
    assert [s.start_ms for s in await segments.list(tenant, "s1")] == [0, 1000, 3000]
    assert await segments.list(tenant, "s1", "corrected") == [corrected]
    assert [s.start_ms for s in await segments.list(tenant, "s1", "live")] == [0, 3000]


async def test_equal_start_orders_by_segment_id(segments, tenant):
    a, b = seg(tenant, 0, session="s1"), seg(tenant, 0, "corrected")
    for s in (a, b):
        await segments.upsert(s)
    assert [s.segment_id for s in await segments.list(tenant, "s1")] == sorted([a.segment_id, b.segment_id])


async def test_delete_pass_removes_only_that_pass_of_that_session(segments, tenant):
    await segments.upsert(seg(tenant, 0))
    await segments.upsert(seg(tenant, 0, "corrected"))
    await segments.upsert(seg(tenant, 0, session="s2"))
    await segments.delete_pass(tenant, "s1", "live")
    assert [s.pass_ for s in await segments.list(tenant, "s1")] == ["corrected"]
    assert len(await segments.list(tenant, "s2")) == 1


async def test_acked_offset_starts_at_zero_and_never_moves_back(segments, tenant):
    assert await segments.last_acked_offset_ms(tenant, "s1") == 0
    await segments.ack_offset(tenant, "s1", 4000)
    await segments.ack_offset(tenant, "s1", 1500)
    assert await segments.last_acked_offset_ms(tenant, "s1") == 4000
    assert await segments.last_acked_offset_ms(tenant, "s2") == 0


async def test_group_names_are_per_session_and_overwritable(segments, tenant):
    await segments.set_group_name(tenant, "s1", "g1", "alice")
    await segments.set_group_name(tenant, "s1", "g2", "bob")
    await segments.set_group_name(tenant, "s1", "g1", "carol")
    assert await segments.group_names(tenant, "s1") == {"g1": "carol", "g2": "bob"}
    assert await segments.group_names(tenant, "s2") == {}


async def test_segments_offsets_and_names_are_tenant_isolated(segments, tenant):
    other = tenant + "-b"
    await segments.upsert(seg(tenant, 0))
    await segments.ack_offset(tenant, "s1", 900)
    await segments.set_group_name(tenant, "s1", "g1", "alice")
    assert await segments.list(other, "s1") == []
    assert await segments.last_acked_offset_ms(other, "s1") == 0
    assert await segments.group_names(other, "s1") == {}


async def test_upsert_never_turns_an_excluded_row_back_into_primary(segments, tenant):
    first = seg(tenant, 0)
    assert await segments.upsert(first) is True
    excluded = first.model_copy(update={"source": "excluded"})
    assert await segments.upsert(excluded) is False  # changed, but not primary
    assert await segments.upsert(first) is False
    assert await segments.upsert(first.model_copy(update={"text": "revised"})) is False
    assert [(s.source, s.text) for s in await segments.list(tenant, "s1")] == [("excluded", "revised")]


async def test_exclude_overlapping_marks_both_passes_of_that_session_only(segments, tenant):
    other = tenant + "-b"
    for s in (seg(tenant, 1000), seg(tenant, 1100, "corrected"), seg(tenant, 5000),
              seg(tenant, 1000, session="s2"), seg(other, 1000)):
        await segments.upsert(s)
    taken = await segments.exclude_overlapping(tenant, "s1", 900, 1200)
    assert [(s.start_ms, s.pass_, s.source) for s in taken] == [
        (1000, "live", "excluded"), (1100, "corrected", "excluded"),
    ]
    assert await segments.exclude_overlapping(tenant, "s1", 900, 1200) == taken  # a retry gets them again
    assert [s.source for s in await segments.list(tenant, "s1")] == ["excluded", "excluded", "primary"]
    assert [s.source for s in await segments.list(tenant, "s2")] == ["primary"]
    assert [s.source for s in await segments.list(other, "s1")] == ["primary"]


@pytest.mark.parametrize("span", [(1000, 2000), (1000, 1000), (2000, 1000)])
async def test_exclude_overlapping_agrees_with_excluded_spans(segments, tenant, span):
    times = [(1000, 1000), (999, 999), (2000, 2000), (1500, 1500), (0, 1000), (2000, 3000), (1000, 2000),
             (1200, 1800), (999, 1001), (1999, 2001), (500, 2500), (1500, 1200), (500, 400), (2100, 1500)]
    for i, (start, end) in enumerate(times):
        await segments.upsert(seg(tenant, start, end_ms=end).model_copy(update={"segment_id": f"s{i}"}))
    spans = ExcludedSpans()
    spans.add(*span, "reply")
    taken = await segments.exclude_overlapping(tenant, "s1", *span)
    assert {s.segment_id for s in taken} == {
        f"s{i}" for i, t in enumerate(times) if spans.excluded(*t) is not None
    }


async def test_excluded_spans_round_trip_close_and_tenant_isolation(segments, tenant):
    other = tenant + "-b"
    assert await segments.close_span(tenant, "s1", 10) is None
    await segments.add_span(tenant, "s1", 100, 200)
    await segments.add_span(tenant, "s1", 500, None)
    await segments.add_span(tenant, "s2", 600, None)
    await segments.add_span(other, "s1", 700, None)
    assert sorted(await segments.excluded_spans(tenant, "s1")) == [(100, 200), (500, None)]
    assert await segments.close_span(tenant, "s1", 900) == 500
    assert await segments.close_span(tenant, "s1", 950) is None
    assert sorted(await segments.excluded_spans(tenant, "s1")) == [(100, 200), (500, 900)]
    assert await segments.excluded_spans(tenant, "s2") == [(600, None)]
    assert await segments.excluded_spans(other, "s1") == [(700, None)]


async def test_replaying_a_recalled_offset_returns_an_excluded_segment(segments, tenant):
    pub, bus = InMemoryPublisher(), InMemoryBus()
    lt = LiveTranscriber(FakeSpeechEngine([]), ExcludedSpans(), VoiceRegistry(), segments, pub, bus, hold_s=0)

    async def say(end_ms):
        return await lt.handle_result(tenant, "s1", EngineResult(text="words", start_ms=0, end_ms=end_ms))

    await say(2000)
    assert (await say(2000)).source == "primary"  # an unchanged replay of a shown segment
    await lt.exclude(tenant, "s1", 1500, 1600, "reply")
    pub.messages.clear()
    published = len(bus.published)
    for end_ms in (1000, 1000):  # same id, no longer overlapping: changed, then unchanged
        returned = await say(end_ms)
        assert [returned] == await segments.list(tenant, "s1")
        assert returned.source == "excluded"
    assert pub.messages == [] and len(bus.published) == published


async def test_get_returns_one_row_of_that_tenant_and_session(segments, tenant):
    row = seg(tenant, 0)
    await segments.upsert(row)
    assert await segments.get(tenant, "s1", row.segment_id) == row
    assert await segments.get(tenant + "-b", "s1", row.segment_id) is None
    assert await segments.get(tenant, "s2", row.segment_id) is None


async def test_voice_put_replaces_and_all_is_per_tenant(voices, tenant):
    await voices.put(tenant, "alice", [0.1, 0.2, 0.3])
    await voices.put(tenant, "alice", [0.4, 0.5, 0.6])
    await voices.put(tenant, "bob", [1.0, 0.0, 0.0])
    await voices.put(tenant + "-b", "mallory", [0.0, 1.0, 0.0])
    assert await voices.all(tenant) == {"alice": [0.4, 0.5, 0.6], "bob": [1.0, 0.0, 0.0]}


async def test_forget_removes_only_that_speaker(voices, tenant):
    registry = VoiceRegistry(voices)
    await registry.enroll(tenant, "alice", [1.0, 0.0], consent=True)
    await registry.enroll(tenant, "bob", [0.0, 1.0], consent=True)
    await registry.forget(tenant, "alice")
    assert list(await voices.all(tenant)) == ["bob"]
    assert await registry.match(tenant, [1.0, 0.0]) == (None, 0.0)


@pytest.mark.integration
async def test_voice_prints_are_stored_encrypted(pg_speech, tenant):
    embedding = [0.123456789, -0.987654321, 0.5]
    store = PostgresVoiceStore(KEY, pg_speech)
    await store.put(tenant, "alice", embedding)
    async with await psycopg.AsyncConnection.connect(pg_speech) as conn:
        await conn.execute("SELECT set_config('aiplane.tenant_id', %s, false)", (tenant,))
        raw = bytes((await (await conn.execute("SELECT embedding_enc FROM ai_voice_prints")).fetchone())[0])
    assert json.dumps(embedding).encode() not in raw
    assert b"0.123456789" not in raw and b"0.987654321" not in raw
    assert json.loads(Fernet(KEY).decrypt(raw))["embedding"] == embedding


@pytest.mark.integration
async def test_forget_deletes_the_row(pg_speech, tenant):
    store = PostgresVoiceStore(KEY, pg_speech)
    await store.put(tenant, "alice", [0.1])
    await store.delete(tenant, "alice")
    async with await psycopg.AsyncConnection.connect(pg_speech) as conn:
        await conn.execute("SELECT set_config('aiplane.tenant_id', %s, false)", (tenant,))
        assert (await (await conn.execute("SELECT count(*) FROM ai_voice_prints")).fetchone())[0] == 0


@pytest.mark.integration
async def test_row_level_security_hides_other_tenants_from_the_application_role(pg_speech, tenant):
    other = tenant + "-b"
    segments, voices = PostgresSegmentStore(pg_speech), PostgresVoiceStore(KEY, pg_speech)
    for t in (tenant, other):
        await segments.upsert(seg(t, 0))
        await segments.ack_offset(t, "s1", 10)
        await segments.set_group_name(t, "s1", "g1", "alice")
        await segments.add_span(t, "s1", 0, None)
        await voices.put(t, "alice", [0.1])
    async with await psycopg.AsyncConnection.connect(pg_speech) as conn:
        assert (await (await conn.execute("SELECT rolsuper FROM pg_roles WHERE rolname = current_user")).fetchone()) == (False,)
        for table in ("ai_segments", "ai_voice_groups", "ai_session_offsets", "ai_voice_prints", "ai_excluded_spans"):
            assert (await (await conn.execute(f"SELECT count(*) FROM {table}")).fetchone())[0] == 0
            await conn.execute("SELECT set_config('aiplane.tenant_id', %s, false)", (tenant,))
            assert await (await conn.execute(f"SELECT DISTINCT tenant_id FROM {table}")).fetchall() == [(tenant,)]
            await conn.execute("SELECT set_config('aiplane.tenant_id', '', false)")
    await assert_foreign_tenant_writes_refused(pg_speech, tenant, other)


async def assert_foreign_tenant_writes_refused(conninfo, tenant, other):
    inserts = {
        "ai_segments": "INSERT INTO ai_segments (tenant_id, session_id, segment_id, pass_, start_ms, end_ms, text,"
                       " language, confidence, is_final, source) VALUES (%s, 's', 'x', 'live', 0, 1, 't', 'en', 1, true, 'm')",
        "ai_voice_groups": "INSERT INTO ai_voice_groups (tenant_id, session_id, group_id, speaker_id) VALUES (%s, 's', 'g', 'a')",
        "ai_session_offsets": "INSERT INTO ai_session_offsets (tenant_id, session_id, acked_offset_ms) VALUES (%s, 's', 1)",
        "ai_voice_prints": "INSERT INTO ai_voice_prints (tenant_id, speaker_id, embedding_enc) VALUES (%s, 'a', ''::bytea)",
        "ai_excluded_spans": "INSERT INTO ai_excluded_spans (tenant_id, session_id, start_ms) VALUES (%s, 's', 1)",
    }
    async with await psycopg.AsyncConnection.connect(conninfo) as conn:
        await conn.execute("SELECT set_config('aiplane.tenant_id', %s, false)", (tenant,))
        for statement in inserts.values():
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                await conn.execute(statement, (other,))
            await conn.rollback()
            await conn.execute("SELECT set_config('aiplane.tenant_id', %s, false)", (tenant,))


@pytest.mark.integration
async def test_a_pooled_connection_that_sets_no_tenant_sees_and_writes_nothing(pg_speech, tenant):
    async with await psycopg.AsyncConnection.connect(pg_speech) as conn:
        factory = shared_connection_factory(conn)
        await PostgresSegmentStore(connection_factory=factory).upsert(seg(tenant, 0))
        await PostgresSegmentStore(connection_factory=factory).ack_offset(tenant, "s1", 5)
        await PostgresSegmentStore(connection_factory=factory).set_group_name(tenant, "s1", "g1", "alice")
        await PostgresSegmentStore(connection_factory=factory).add_span(tenant, "s1", 0, 5)
        await PostgresVoiceStore(KEY, connection_factory=factory).put(tenant, "alice", [0.1])
        await assert_tenant_backstop(
            conn,
            ["ai_segments", "ai_voice_groups", "ai_session_offsets", "ai_voice_prints", "ai_excluded_spans"],
            "INSERT INTO ai_session_offsets (tenant_id, session_id, acked_offset_ms) VALUES ('', 's', 1)",
        )


# ---------------------------------------------------------------- voice print binding, rotation, bad rows

async def stored_token(conninfo, tenant, speaker) -> bytes:
    async with await psycopg.AsyncConnection.connect(conninfo) as conn:
        await conn.execute("SELECT set_config('aiplane.tenant_id', %s, false)", (tenant,))
        row = await (await conn.execute(
            "SELECT embedding_enc FROM ai_voice_prints WHERE speaker_id = %s", (speaker,))).fetchone()
    return bytes(row[0])


async def overwrite_token(conninfo, tenant, speaker, token: bytes) -> None:
    async with await psycopg.AsyncConnection.connect(conninfo) as conn:
        await conn.execute("SELECT set_config('aiplane.tenant_id', %s, false)", (tenant,))
        await conn.execute(
            "INSERT INTO ai_voice_prints (tenant_id, speaker_id, embedding_enc) VALUES (%s, %s, %s)"
            " ON CONFLICT (tenant_id, speaker_id) DO UPDATE SET embedding_enc = EXCLUDED.embedding_enc",
            (tenant, speaker, token),
        )
        await conn.commit()


@pytest.mark.integration
async def test_a_ciphertext_copied_to_another_speaker_or_tenant_is_rejected(pg_speech, tenant):
    other = tenant + "-b"
    store = PostgresVoiceStore(KEY, pg_speech)
    await store.put(tenant, "alice", [1.0, 0.0])
    await store.put(tenant, "bob", [0.0, 1.0])
    alice = await stored_token(pg_speech, tenant, "alice")

    await overwrite_token(pg_speech, tenant, "bob", alice)  # impersonation: bob's row now holds alice's print
    await overwrite_token(pg_speech, other, "alice", alice)  # the same print copied into another tenant

    assert await store.all(tenant) == {"alice": [1.0, 0.0]}
    assert await store.all(other) == {}


@pytest.mark.integration
async def test_keys_rotate_with_the_first_key_encrypting(pg_speech, tenant):
    old, new = Fernet.generate_key(), Fernet.generate_key()
    await PostgresVoiceStore(old, pg_speech).put(tenant, "alice", [0.5])

    rotating = PostgresVoiceStore([new, old], pg_speech)
    assert await rotating.all(tenant) == {"alice": [0.5]}
    await rotating.put(tenant, "bob", [0.25])

    assert Fernet(new).decrypt(await stored_token(pg_speech, tenant, "bob"))
    assert await PostgresVoiceStore(new, pg_speech).all(tenant) == {"bob": [0.25]}  # alice still under the old key


@pytest.mark.integration
async def test_one_undecryptable_row_does_not_break_listing(pg_speech, tenant, caplog):
    store = PostgresVoiceStore(KEY, pg_speech)
    await store.put(tenant, "alice", [0.123456789])
    await store.put(tenant, "bob", [0.5])
    await overwrite_token(pg_speech, tenant, "alice", Fernet(Fernet.generate_key()).encrypt(b"{}"))

    with caplog.at_level(logging.DEBUG):
        assert await store.all(tenant) == {"bob": [0.5]}

    assert tenant in caplog.text and "alice" in caplog.text
    assert KEY.decode() not in caplog.text and "0.123456789" not in caplog.text


def test_voice_store_needs_at_least_one_key():
    with pytest.raises(ValueError):
        PostgresVoiceStore([], "host=x")
