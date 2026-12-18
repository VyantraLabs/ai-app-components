"""Caches, Temporal data-converter round trips, and worker construction (no server needed)."""
from __future__ import annotations

from contextlib import asynccontextmanager

import psycopg
import pytest
from conftest import TENANT
from temporalio.contrib.pydantic import pydantic_data_converter

from aiplane.core.models import Artifact, Citation, DocumentTree, JobEvent
from aiplane.genflow import cache as cache_mod
from aiplane.genflow.cache import (
    InMemoryActivityCache,
    InMemoryTreeStore,
    PostgresActivityCache,
)
from aiplane.genflow.policies import ALL_QUEUES, JOB_ROUTES, queue_for
from aiplane.genflow.ports import AgendaCandidate, AgendaCandidateItem
from aiplane.genflow.types import (
    InsightsInput,
    InsightsResult,
    ParsedRef,
    SectionSummaryRef,
    TranslateInput,
)
from aiplane.genflow.workflows import ALL_WORKFLOWS

pytest_plugins = ["support.pg"]


async def test_in_memory_cache_roundtrip_and_isolation():
    c = InMemoryActivityCache()
    assert await c.get("k") is None
    value = {"tenant_id": "t", "parsed": {"a": 1}}
    await c.put("k", value)
    got = await c.get("k")
    assert got == value
    got["extra"] = "mutated"
    assert "extra" not in (await c.get("k"))  # callers get a copy
    assert len(c) == 1


async def test_tree_store_is_tenant_scoped():
    store = InMemoryTreeStore()
    tree = DocumentTree(tenant_id="t1", doc_id="d", title="x")
    await store.put("t1", "d", tree)
    assert await store.get("t1", "d") == tree
    assert await store.get("t2", "d") is None


class RecordingPool:
    def __init__(self):
        self.executed = []

    def connection(self):
        pool = self

        class Conn:
            async def __aenter__(self_inner):
                return self_inner

            async def __aexit__(self_inner, *a):
                return False

            async def execute(self_inner, sql, params=None):
                pool.executed.append((" ".join(sql.split()), params))

                class Cur:
                    async def fetchone(self_cur):
                        return ({"hit": True},)

                return Cur()

        return Conn()


async def test_postgres_cache_sql_text_and_params():
    pool = RecordingPool()
    c = PostgresActivityCache(pool)
    await c.ensure_schema()
    assert "CREATE TABLE IF NOT EXISTS ai_activity_cache" in pool.executed[0][0]
    for col in ("key text PRIMARY KEY", "tenant_id text", "value jsonb", "created_at timestamptz"):
        assert col in pool.executed[0][0]
    assert await c.get("k1") == {"hit": True}
    assert pool.executed[1] == ("SELECT value FROM ai_activity_cache WHERE key = %s", ("k1",))
    await c.put("k1", {"tenant_id": "t9", "parsed": {}})
    sql, params = pool.executed[2]
    assert sql.startswith("INSERT INTO ai_activity_cache (key, tenant_id, value, created_at)")
    assert "ON CONFLICT (key) DO UPDATE" in sql
    assert params[0] == "k1" and params[1] == "t9"
    assert cache_mod.PUT_SQL.count("%s") == 3


@pytest.mark.integration
async def test_postgres_cache_against_real_database(pg_app_conninfo):
    class Pool:
        @asynccontextmanager
        async def connection(self):
            async with await psycopg.AsyncConnection.connect(pg_app_conninfo) as conn:
                yield conn

    c = PostgresActivityCache(Pool())
    await c.ensure_schema()
    await c.put("itest-key", {"tenant_id": "t", "parsed": {"x": 1}})
    assert (await c.get("itest-key"))["parsed"] == {"x": 1}
    await c.put("itest-key", {"tenant_id": "t", "parsed": {"x": 2}})
    assert (await c.get("itest-key"))["parsed"] == {"x": 2}
    assert await c.get("missing") is None


async def roundtrip(value, hint):
    payloads = await pydantic_data_converter.encode([value])
    return (await pydantic_data_converter.decode(payloads, [hint]))[0]


async def test_models_survive_the_pydantic_data_converter():
    art = Artifact(artifact_id="a", tenant_id=TENANT, type="insights", content={"x": [1, "y"]},
                   citations=[Citation(doc_id="d", page=2)])
    cand = AgendaCandidate(items=[AgendaCandidateItem(title="t", citation=Citation(doc_id="d"))])
    assert await roundtrip(art, Artifact) == art
    assert await roundtrip(cand, AgendaCandidate | None) == cand
    assert await roundtrip(None, Artifact | None) is None
    ref = ParsedRef(doc_id="d", section_ids=["s1"], sizes={"s1": 3}, outline=[{"a": 1}])
    assert await roundtrip(ref, ParsedRef) == ref
    sref = SectionSummaryRef(doc_id="d", section_id="s", key="k")
    assert await roundtrip([sref], list[SectionSummaryRef]) == [sref]
    inp = InsightsInput(tenant_id="t", doc_ids=["d"], persona_ids=["p"], agenda_items=[{"a": 1}])
    assert await roundtrip(inp, InsightsInput) == inp
    assert await roundtrip(TranslateInput(tenant_id="t", artifacts=[art], language="fr"), TranslateInput)
    assert await roundtrip(JobEvent(tenant_id="t", job_id="j", kind="progress"), JobEvent)
    assert await roundtrip(InsightsResult(state="completed"), InsightsResult)


def test_job_routes_and_queues():
    assert queue_for("agenda") == "aiplane-interactive"
    assert queue_for("pack_ingest") == "aiplane-ingest"
    assert {queue_for(t) for t in ("insights", "translation", "minutes")} == {"aiplane-bulk"}
    assert set(ALL_QUEUES) == {q for _, q in JOB_ROUTES.values()}
    with pytest.raises(KeyError):
        queue_for("nope")


def test_workflow_and_activity_definitions_are_valid(stack):
    """Replayer construction validates every workflow definition (no server needed); activities
    are checked through Temporal's own definition lookup."""
    from temporalio import activity
    from temporalio.worker import Replayer

    from aiplane.genflow.activities import GenflowActivities

    Replayer(workflows=ALL_WORKFLOWS, data_converter=pydantic_data_converter)
    bound = GenflowActivities(stack.deps).all()
    names = {activity._Definition.must_from_callable(fn).name for fn in bound}
    assert {"fetch_and_parse", "summarise_section", "generate_insight", "publish_progress",
            "minutes_for_item", "translate_artifact"} <= names
    assert len(names) == len(bound) == 13


async def test_workflows_import_inside_the_temporal_sandbox():
    """Importing each workflow in the real sandbox catches restricted imports (offline check)."""
    from temporalio import workflow
    from temporalio.worker.workflow_sandbox import SandboxedWorkflowRunner

    from aiplane.genflow.policies import sandbox_runner

    for runner in (SandboxedWorkflowRunner(), sandbox_runner()):
        for cls in ALL_WORKFLOWS:
            runner.prepare_workflow(workflow._Definition.must_from_class(cls))
