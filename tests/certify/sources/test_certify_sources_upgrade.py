"""Upgrade: documents ingested by the old version stay, with the same chunks and access rules, and the new version re-ingests them
without duplicating anything."""
import pytest
from sources_kit import (
    A_DOCS,
    HIDDEN_FROM_BOB,
    VISIBLE_TO_BOB,
    chunk_ids,
    ingest,
    items,
    search,
    wait_ready,
)

from aiplane.certify import ensure

pytestmark = pytest.mark.certify("upgrade")


def snapshot(retr, alice, bob):
    return {d.doc_id: (chunk_ids(retr, alice, d), sorted(p["chunk_id"] for p in search(retr, bob, d.phrase, scope={"doc_ids": [d.doc_id]})))
            for d in A_DOCS}


def test_ingested_documents_and_their_access_rules_survive_an_upgrade(jobs, retr, alice, bob, cfg, upgrade):
    upgrade.prepare_old()   # the hook installs the old version; the data below is created through its public API
    wait_ready(jobs, cfg.recovery_s)
    wait_ready(retr, cfg.recovery_s)
    st = ingest(jobs, alice, [d.doc_id for d in A_DOCS])
    ensure(st["state"] == "completed", f"before the upgrade: the ingest ended {st['state']}")
    before = snapshot(retr, alice, bob)
    ensure(all(v[0] for v in before.values()) and all(before[d.doc_id][1] == [] for d in HIDDEN_FROM_BOB)
           and all(before[d.doc_id][1] for d in VISIBLE_TO_BOB), "before the upgrade: unexpected chunks or access rules")
    upgrade.upgrade()
    wait_ready(jobs, cfg.recovery_s)
    wait_ready(retr, cfg.recovery_s)
    ensure(snapshot(retr, alice, bob) == before, "chunks or access rules changed across the upgrade")
    st = ingest(jobs, alice, [d.doc_id for d in A_DOCS])
    ensure(st["state"] == "completed" and all(i["state"] == "done" for i in items(st).values()), "the new version cannot re-ingest the documents")
    ensure(snapshot(retr, alice, bob) == before, "re-ingesting on the new version changed or duplicated chunks")
