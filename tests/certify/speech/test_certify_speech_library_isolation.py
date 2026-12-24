"""LIBRARY mode, FAKE engines. Tenant isolation of events and storage. Membership (who may read a session) is a deployed-mode check:
the library has no notion of a user, only of tenant and session."""
import pytest
from speech_kit import Rig, S, T, durable, ephemeral, final, interim, run

from aiplane.certify import ensure
from aiplane.core.events import session_subject
from aiplane.realtime import InMemoryPublisher
from aiplane.speech import InMemorySegmentStore
from aiplane.speech.store import visible_segments

pytestmark = pytest.mark.certify("isolation")
B = "tenant-b"


def two_tenants():
    store, pub = InMemorySegmentStore(), InMemoryPublisher()
    a = Rig([interim("alpha draft", 0, 400), final("alpha confidential", 0, 1000)], store=store, publisher=pub)
    b = Rig([interim("beta draft", 0, 400), final("beta numbers", 0, 1000)], store=store, publisher=pub)
    async def go():
        await a.run(T, S)
        await b.run(B, S)      # the SAME session id under another tenant
    run(go())
    return store, pub, a, b


def test_a_second_tenants_session_never_sees_the_first_tenants_events_and_each_has_a_positive_control():
    _, pub, _a, b = two_tenants()
    on_b = pub.on_channel(durable(B, S)) + pub.on_channel(ephemeral(B, S))
    on_a = pub.on_channel(durable(T, S)) + pub.on_channel(ephemeral(T, S))
    ensure(on_a and on_b, "positive control: a tenant got no events of its own")
    ensure("alpha" not in str([m.payload for m in on_b]), "tenant B's channels carry tenant A's text")
    ensure("beta" not in str([m.payload for m in on_a]), "tenant A's channels carry tenant B's text")
    ensure(all(m.payload["tenant_id"] == T for m in pub.messages if m.channel == durable(T, S)), "an event on A's channel names another tenant")
    ensure(all(sub.startswith("ai.tenant-b.") for sub, p in b.bus.published) and b.bus.published, "bus subjects of B are not in B's tenant segment")
    ensure(session_subject(B, S, "transcript") in {sub for sub, _ in b.bus.published}, "positive control: B's bus subject missing")


def test_storage_reads_are_scoped_by_tenant_even_for_the_same_session_id():
    store, _, _, _ = two_tenants()
    ensure([s.text for s in run(store.list(T, S))] == ["alpha confidential"], "tenant A's list is not exactly A's rows")
    ensure([s.text for s in run(store.list(B, S))] == ["beta numbers"], "tenant B's list is not exactly B's rows")
    ensure([s.text for s in run(visible_segments(store, B, S))] == ["beta numbers"], "visible_segments crosses tenants")
    ensure(run(store.list("tenant-c", S)) == [], "an unknown tenant sees rows")
    ids_a = {s.segment_id for s in run(store.list(T, S))}
    ensure(not (ids_a & {s.segment_id for s in run(store.list(B, S))}), "the same offsets in two tenants share a segment id")


def test_an_exclusion_in_one_tenant_does_not_touch_another_tenants_session_of_the_same_name():
    store, pub, a, _b = two_tenants()
    run(a.tr.exclude(T, S, 0, 1000, "reply"))
    ensure(run(visible_segments(store, T, S)) == [], "positive control: A's exclusion did not take A's segment back")
    ensure([s.text for s in run(visible_segments(store, B, S))] == ["beta numbers"], "A's exclusion hid B's segment")
    ensure(pub.history_removed == [durable(T, S)], "history was cleared on another channel than A's")
    ensure(not [m for m in [m for m in pub.messages if m.type == "segment.retracted"] if m.channel == durable(B, S)], "a retraction reached B's channel")


def test_an_acknowledged_offset_and_group_names_are_per_tenant():
    store, _, _a, _b = two_tenants()
    ensure(run(store.last_acked_offset_ms(T, S)) == 1000 and run(store.last_acked_offset_ms(B, S)) == 1000, "positive control: offsets not acknowledged")
    run(store.ack_offset(T, S, 9000))
    run(store.set_group_name(T, S, "vg-1", "alice"))
    ensure(run(store.last_acked_offset_ms(B, S)) == 1000, "A's offset moved B's")
    ensure(run(store.group_names(B, S)) == {} and run(store.group_names(T, S)) == {"vg-1": "alice"}, "group names cross tenants")
