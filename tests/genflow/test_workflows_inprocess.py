"""Workflow orchestration run in-process through the shim (no Temporal server available offline).

Pack ingest and what every workflow shares. The recipes are exercised with a real pack in
tests/packs/meetings. Determinism and sandbox rules are only checked against a real Temporal.
"""
from __future__ import annotations

import pytest
from conftest import SESSION, TENANT
from shim import install

from aiplane.genflow.types import PackIngestInput
from aiplane.genflow.workflows import (
    ExtractOrGenerateWorkflow,
    MapReduceWorkflow,
    PackIngestWorkflow,
    PerItemWorkflow,
    TranslateWorkflow,
)


def subjects(stack, kind):
    return [p for s, p in stack.bus.published if s.endswith(f".{kind}")]


# ------------------------------------------------------------------ pack ingest

async def test_pack_ingest_parses_and_indexes_all_docs(monkeypatch, acts, stack):
    install(monkeypatch, acts, "t1:pack_ingest:k")
    wf = PackIngestWorkflow()
    res = await wf.run(PackIngestInput(tenant_id=TENANT, session_id=SESSION, doc_ids=["docA", "docB"]))
    assert res.state == "completed" and [r.doc_id for r in res.refs] == ["docA", "docB"]
    assert sorted(stack.ingestor.indexed) == ["docA", "docB"]
    assert wf.status().state == "completed" and wf.status().percent == 100
    assert len(subjects(stack, "outlined")) == 2
    assert subjects(stack, "completed")[-1]["detail"]["state"] == "completed"


async def test_pack_ingest_index_failure_is_a_gap_not_a_failure(monkeypatch, acts, stack):
    install(monkeypatch, acts, "t1:pack_ingest:k")
    stack.ingestor.fail_index_for = {"docB"}
    wf = PackIngestWorkflow()
    res = await wf.run(PackIngestInput(tenant_id=TENANT, doc_ids=["docA", "docB"]))
    assert res.state == "completed_with_gaps" and res.failed == ["docB"]
    assert {r.doc_id for r in res.refs} == {"docA", "docB"}  # parsed even though indexing failed


@pytest.mark.parametrize("wf_cls", [
    PackIngestWorkflow, ExtractOrGenerateWorkflow, MapReduceWorkflow, PerItemWorkflow, TranslateWorkflow,
])
def test_every_workflow_has_status_and_cancel(wf_cls):
    wf = wf_cls()
    assert wf.status().state == "queued"
    wf.cancel()
    assert wf._t.cancelled
