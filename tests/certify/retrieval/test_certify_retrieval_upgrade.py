"""Upgrade: the old version with data in place, then the current one, same data and same access rules."""
import pytest
from retrieval_kit import doc_ids, wait_ready

from aiplane.certify import ensure

pytestmark = pytest.mark.certify("upgrade")


def snapshot(api, alice, bob, docs_a):
    return {d.doc_id: (api.call("GET", f"/v1/documents/{d.doc_id}/outline", alice).json(),
                       sorted(doc_ids(api.passages(bob, d.phrase)))) for d in docs_a}


def test_data_and_access_rules_survive_an_upgrade(api, alice, bob, docs_a, cfg, upgrade):
    upgrade.prepare_old()   # the hook installs the old version with the seed contract in place
    wait_ready(api, cfg.recovery_s)
    for d in docs_a:
        ensure(d.doc_id in doc_ids(api.passages(alice, d.phrase)), f"before the upgrade: {d.doc_id!r} not found")
    before = snapshot(api, alice, bob, docs_a)
    upgrade.upgrade()
    wait_ready(api, cfg.recovery_s)
    ensure(snapshot(api, alice, bob, docs_a) == before, "outlines or what the unauthorised user sees changed across the upgrade")
    for d in docs_a:
        ensure(d.doc_id in doc_ids(api.passages(alice, d.phrase)), f"after the upgrade: {d.doc_id!r} not found")
