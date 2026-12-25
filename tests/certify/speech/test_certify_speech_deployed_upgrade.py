"""DEPLOYED mode upgrade: v0.2.0 with the seeded transcripts in place, then the current version: same transcripts, same access rules."""
import pytest
from speech_kit import wait_ready

from aiplane.certify import ensure

pytestmark = pytest.mark.certify("upgrade")


def snapshot(api, alice, bob, carol, c):
    rows = lambda s, t: [(x["segment_id"], x["text"], x["start_ms"], x["end_ms"]) for x in api.rows(s, t)]
    return {"member": rows(c.member_session, alice), "as_bob": rows(c.member_session, bob), "other": rows(c.other_session, carol),
            "refusals": [api.transcript(c.member_session, carol).status_code, api.transcript(c.empty_session, alice).status_code,
                         api.transcript(c.other_session, alice).status_code]}


def test_transcripts_and_access_rules_survive_an_upgrade(api, alice, bob, carol, contract, cfg, upgrade):
    upgrade.prepare_old()   # the hook installs the old version with the seed contract in place
    wait_ready(api, cfg.recovery_s)
    before = snapshot(api, alice, bob, carol, contract)
    ensure([t for _, t, _, _ in before["member"]] == contract.visible, "before the upgrade: the seeded transcript is not in place")
    upgrade.upgrade()
    wait_ready(api, cfg.recovery_s)
    ensure(snapshot(api, alice, bob, carol, contract) == before, "transcripts or access rules changed across the upgrade")
