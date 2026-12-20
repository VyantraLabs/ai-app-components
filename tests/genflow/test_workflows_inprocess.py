"""Workflow orchestration run in-process through the shim (no Temporal server available offline).

Pack ingest and what every workflow shares. The recipes are exercised with a real pack in
tests/packs/meetings. Determinism and sandbox rules are only checked against a real Temporal.
"""
from __future__ import annotations

import ast
from types import SimpleNamespace

import httpx
import pytest
import yaml
from conftest import ROOT, SESSION, TENANT
from fake_temporal import FakeTemporalClient
from shim import install

from aiplane.core.adapters.memory import InMemoryTokenVerifier
from aiplane.core.config import load_config
from aiplane.core.models import Identity
from aiplane.genflow import workflows
from aiplane.genflow.api import create_app
from aiplane.genflow.orchestration import StatusTracker
from aiplane.genflow.policies import (
    BULK_QUEUE,
    INGEST_QUEUE,
    INTERACTIVE_QUEUE,
    PARSE_QUEUE,
    parse_opts,
    tenant_priority,
)
from aiplane.genflow.types import PackIngestInput
from aiplane.genflow.workflows import (
    ExtractOrGenerateWorkflow,
    MapReduceWorkflow,
    PackIngestWorkflow,
    PerItemWorkflow,
    TranslateWorkflow,
)
from aiplane_packs.meetings import CONFIG_PATH


def subjects(stack, kind):
    return [p for s, p in stack.bus.published if s.endswith(f".{kind}")]


# ------------------------------------------------------------------ pack ingest

async def test_every_parse_is_scheduled_with_the_parse_timeouts(monkeypatch, acts, stack):
    shim = install(monkeypatch, acts, "t1:pack_ingest:k")
    execute, scheduled = shim.execute_activity_method, []

    async def recording(method, **opts):
        if method.__name__ == "fetch_and_parse":
            scheduled.append((opts["start_to_close_timeout"], opts.get("task_queue")))
        else:
            assert "task_queue" not in opts, method.__name__  # only parsing leaves the job's own queue
        return await execute(method, **opts)

    shim.execute_activity_method = recording
    await PackIngestWorkflow().run(PackIngestInput(tenant_id=TENANT, doc_ids=["docA"]))
    inp = SimpleNamespace(tenant_id=TENANT, user_id="u")
    await workflows._parse_docs(StatusTracker(), inp, ["docB"], None, 1)

    assert scheduled == [(parse_opts()["start_to_close_timeout"], "aiplane-parse")] * 2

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


async def test_a_job_api_caller_cannot_set_the_audience():
    cfg = load_config(ROOT / "config" / "default.yaml", CONFIG_PATH)
    temporal = FakeTemporalClient()
    app = create_app(temporal, InMemoryTokenVerifier({"tok": Identity(tenant_id=TENANT, user_id="u1")}), cfg, None)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as http:
        res = await http.post("/v1/jobs", headers={"authorization": "Bearer tok"}, json={
            "type": "translation", "idempotency_key": "k",
            "inputs": {"artifacts": [], "language": "fr", "audience": ["everyone"]}})
    assert res.status_code == 202, res.text
    assert temporal.start_calls[0]["arg"].audience is None


async def test_jobs_start_with_their_tenants_fairness_key_and_queue_priority():
    cfg = load_config(ROOT / "config" / "default.yaml", CONFIG_PATH)
    temporal = FakeTemporalClient()
    users = {t: Identity(tenant_id=t, user_id="u1") for t in ("acme", "globex")}
    app = create_app(temporal, InMemoryTokenVerifier(users), cfg, None)
    bulk = {"type": "translation", "inputs": {"artifacts": [], "language": "fr"}}
    interactive = {"type": "agenda", "inputs": {"doc_ids": []}}
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as http:
        for tenant, key, job in (("acme", "a", interactive), ("acme", "b", bulk), ("globex", "c", bulk)):
            res = await http.post("/v1/jobs", headers={"authorization": f"Bearer {tenant}"},
                                  json={**job, "idempotency_key": key})
            assert res.status_code == 202, res.text
    assert [c["task_queue"] for c in temporal.start_calls] == [INTERACTIVE_QUEUE, BULK_QUEUE, BULK_QUEUE]
    assert [c["priority"].priority_key for c in temporal.start_calls] == [2, 3, 3]
    first, second, other = [c["priority"].fairness_key for c in temporal.start_calls]
    assert first == second == tenant_priority("acme", BULK_QUEUE).fairness_key
    assert other != first
    assert len(first) == 32 and "acme" not in first


def test_every_start_in_src_passes_a_priority():
    """A start without one gets no fairness key, so that tenant's work joins the unkeyed backlog."""
    found, missing = 0, []
    for path in (ROOT / "src").rglob("*.py"):
        for node in ast.walk(ast.parse(path.read_text())):
            if not isinstance(node, ast.Call):
                continue
            name = getattr(node.func, "attr", getattr(node.func, "id", ""))
            if name in ("start_workflow", "execute_workflow", "ScheduleActionStartWorkflow"):
                if name == "execute_workflow" and ast.unparse(node.func).startswith("super()"):
                    continue  # an interceptor passing a start through
                found += 1
                if "priority" not in {k.arg for k in node.keywords}:
                    missing.append(f"{path.name}:{node.lineno}")
    assert found >= 2 and not missing, missing


def test_dynamic_config_enables_fairness_on_the_bulk_queues():
    config = yaml.safe_load((ROOT / "deploy" / "temporal" / "dynamicconfig.yaml").read_text())
    entries = config["matching.enableFairness"]
    assert all(e["value"] is True for e in entries)
    assert [e["constraints"]["taskQueueName"] for e in entries] == [BULK_QUEUE, INGEST_QUEUE, PARSE_QUEUE]
