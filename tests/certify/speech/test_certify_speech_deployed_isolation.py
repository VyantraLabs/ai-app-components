"""DEPLOYED mode: tenant isolation and access on the transcript route. Every "sees nothing" has a positive control."""
import pytest
from speech_kit import texts

from aiplane.certify import ensure

pytestmark = pytest.mark.certify("isolation")


def test_the_other_tenant_cannot_read_the_first_tenants_session_and_reads_only_its_own(api, alice, carol, seeded, contract):
    ensure(texts(api.rows(contract.member_session, alice)) == contract.visible, "positive control: the member cannot read")
    r = api.transcript(contract.member_session, carol)
    ensure(r.status_code == 403, f"tenant B reading tenant A's session answered {r.status_code}, expected 403")
    ensure(not any(t in r.text for t in contract.visible), "the refusal carries transcript text")
    ensure(texts(api.rows(contract.other_session, carol)) == contract.other_visible, "positive control: tenant B cannot read its own session")
    ensure(api.transcript(contract.other_session, alice).status_code == 403, "tenant A read tenant B's session")


def test_the_same_session_id_in_another_tenant_never_shows_up(api, alice, seeded, contract):
    # the seed holds a row of tenant globex under the id s-acme (contract.decoy): the member's transcript must not contain it
    shown = texts(api.rows(contract.member_session, alice))
    ensure(shown == contract.visible, "positive control: the member's own transcript is not as seeded")
    ensure(contract.decoy not in " ".join(shown), "another tenant's rows under the same session id are visible")


def test_tenant_and_user_in_the_request_are_ignored(api, alice, carol, seeded, contract):
    tricks = {"params": {"tenant_id": "globex", "user_id": "carol", "tenant": "globex"},
              "headers": {"X-Tenant-Id": "globex", "X-User-Id": "carol", "X-Forwarded-User": "carol"}}
    ensure(texts(api.rows(contract.member_session, alice)) == contract.visible, "positive control")
    r = api.transcript(contract.member_session, alice, **tricks)
    ensure(r.status_code == 200 and texts(r.json()["segments"]) == contract.visible, "tenant or user in the request changed the answer")
    ensure(api.transcript(contract.member_session, carol, **tricks).status_code == 403, "tenant or user in the request let tenant B in")


def test_a_user_outside_the_audience_of_a_session_in_the_same_tenant_gets_nothing(api, alice, bob, seeded, contract):
    ensure(api.transcript(contract.member_session, bob).status_code == 200, "positive control: bob is a member of the member session")
    for who in (alice, bob):
        r = api.transcript(contract.empty_session, who)
        ensure(r.status_code == 403 and "segments" not in r.text, "a non-member got a transcript")
