"""Connector search tools in insight generation: opt-in, access, audit and failure isolation."""
from __future__ import annotations

import asyncio
import json
import logging
import re
import sys
from pathlib import Path

import httpx
import pytest
from temporalio.testing import ActivityEnvironment

from aiplane.connectors.contracts import ConnectorManifest, OperationSpec
from aiplane.connectors.tools import ConnectorToolProvider
from aiplane.core.models import Citation, Passage, Persona
from aiplane.core.ports import Tool
from aiplane.genflow import activities
from aiplane.genflow.ports import WorkItem
from aiplane.genflow.types import SectionSummaryRef

from .conftest import AUDIENCE, INSIGHTS, SESSION, TENANT, override

sys.path.append(str(Path(__file__).parents[2] / "connectors"))
from connectors_helpers import Graph, StubBroker, build, conn, m365_manifest

SEARCH = "m365.search_files"
ITEM = WorkItem(id="a1", title="Budget capex", description="risk")
SECRET = "hunter2-token"


def add_persona(stack, *, allowed=(SEARCH,), opt_in=True):
    stack.deps.config.personas.append(Persona(
        persona_id="tooled", name="Tooled", status="published", system_prompt="Advise.",
        retrieval_profile={"connector_tools": opt_in}, allowed_tools=list(allowed),
    ))


def cite_everything(stack):
    def reply(messages):
        ids = re.findall(r"\[(E\d+)\]", messages[-1].content)
        return {"insights": [{"title": "Capex", "body": "b", "severity": "low", "citation_ids": ids}]}

    override(stack, "insights", reply)


def org_manifest():
    """m365 search under the organisation's identity; only that may feed a shared artifact."""
    base = m365_manifest()
    oauth = base.oauth.model_copy(update={"flow": "client_credentials"})
    return base.model_copy(update={"auth_mode": "service_account", "oauth": oauth})


def shared(manifest, **kw):
    return conn(manifest, shared_in_artifacts=True, **kw)


def connect(stack, *, manifest=None, connections=None):
    manifest, graph, broker = manifest or org_manifest(), Graph(), StubBroker()
    harness, audit, registry, store = build(
        manifest, graph, connections=connections or [shared(manifest)], broker=broker
    )
    stack.deps.tools = ConnectorToolProvider(harness.generation_view(), registry, store)
    return graph, audit, broker


async def generate(acts, stack, *, user="u1", roles=("member",), summaries=None, persona="tooled",
                   session=None):
    """A personal job unless `session` is given; only personal jobs run tools."""
    await ActivityEnvironment().run(acts.fetch_and_parse, TENANT, "docA")
    return await ActivityEnvironment().run(
        acts.map_item, TENANT, session, "insights", INSIGHTS, persona, ITEM, ["docA"], summaries, user,
        None if roles is None else list(roles), None if session is None else AUDIENCE,
    )


def external(artifact):
    return [c for c in artifact.citations if c.external_source]


async def test_tool_passage_is_cited_and_audited_for_the_requester(acts, stack):
    add_persona(stack)
    cite_everything(stack)
    _, audit, broker = connect(stack)
    art = await generate(acts, stack)
    assert {c.external_source for c in external(art)} == {"m365"}
    assert art.content["tool_errors"] == []
    assert [(r.outcome, r.user_id, r.tenant_id) for r in audit.records] == [("ok", "u1", TENANT)]
    assert broker.calls == [("m365", "u1", None)]


@pytest.mark.parametrize(
    ("persona", "connection", "call"),
    [
        ({}, {"tenant": "t2"}, {}),
        ({"opt_in": False}, {}, {}),
        ({"allowed": ()}, {}, {}),
        ({"allowed": ("web.search",)}, {}, {}),
        ({}, {"roles": ("admin",)}, {}),
        ({}, {}, {"roles": None}),
        ({}, {}, {"user": ""}),
    ],
    ids=["other-tenant", "no-opt-in", "allows-nothing", "tool-not-allowed", "role-denied",
         "no-roles", "no-user"],
)
async def test_no_connector_call(acts, stack, persona, connection, call):
    add_persona(stack, **persona)
    graph, audit, _ = connect(stack, connections=[shared(org_manifest(), **connection)])
    art = await generate(acts, stack, **call)
    assert graph.requests == [] and audit.records == []
    assert external(art) == [] and art.content["tool_errors"] == []


@pytest.mark.parametrize(("user", "role", "connection"), [("u1", "member", "c1"), ("u2", "admin", "c2")])
async def test_each_user_searches_only_their_connections(acts, stack, user, role, connection):
    add_persona(stack)
    manifest = org_manifest()
    _, audit, _ = connect(stack, connections=[
        shared(manifest), shared(manifest, cid="c2", roles=("admin",)),
    ])
    await generate(acts, stack, user=user, roles=(role,))
    assert [(r.user_id, r.connection_id) for r in audit.records] == [(user, connection)]


@pytest.mark.parametrize("delegated", [True, False], ids=["delegated", "unflagged"])
async def test_generation_never_searches_an_unshared_connection(acts, stack, delegated):
    add_persona(stack)
    manifest = m365_manifest() if delegated else org_manifest()
    row = shared(manifest) if delegated else conn(manifest)
    graph, audit, broker = connect(stack, manifest=manifest, connections=[row])
    art = await generate(acts, stack)
    assert graph.requests == [] and broker.calls == [] and audit.records == []
    assert external(art) == [] and art.content["tool_errors"] == []


async def test_a_session_artifact_runs_no_connector_search(acts, stack):
    add_persona(stack)
    cite_everything(stack)
    graph, audit, broker = connect(stack)
    art = await generate(acts, stack, session=SESSION)
    assert graph.requests == [] and broker.calls == [] and audit.records == []
    assert external(art) == [] and art.content["tool_errors"] == []


async def test_a_session_artifact_does_not_depend_on_the_requesters_roles(acts, stack):
    add_persona(stack)
    cite_everything(stack)
    graph, audit, _ = connect(stack, connections=[shared(org_manifest(), roles=("admin",))])
    admin = await generate(acts, stack, user="u1", roles=("admin",), session=SESSION)
    member = await generate(acts, stack, user="u2", roles=("member",), session=SESSION)
    assert (admin.content, admin.citations) == (member.content, member.citations)
    assert graph.requests == [] and audit.records == []


async def test_a_session_artifact_never_lists_host_tools(acts, stack):
    listed = []

    class Recording:
        async def tools(self, identity):
            listed.append(identity)
            return []

    add_persona(stack)
    stack.deps.tools = Recording()
    await generate(acts, stack, session=SESSION)
    assert listed == []


async def test_the_pack_example_persona_searches_the_shared_knowledge_base(acts, stack):
    manifest = ConnectorManifest(
        name="knowledge_base", version="1", binding="rest", auth_mode="api_key",
        base_url="https://kb.example.com", allowed_hosts=["kb.example.com"],
        operations=[OperationSpec(
            name="search", kind="search", binding_config={"path": "/search"},
            input_schema={"type": "object", "additionalProperties": False,
                          "properties": {"query": {"type": "string"}}},
        )],
    )
    harness, audit, registry, store = build(
        manifest, lambda request: httpx.Response(200, json={}), connections=[shared(manifest)]
    )
    stack.deps.tools = ConnectorToolProvider(harness.generation_view(), registry, store)
    art = await generate(acts, stack, persona="research")
    assert [(r.connector, r.operation, r.outcome) for r in audit.records] == [("knowledge_base", "search", "ok")]
    assert art.content["tool_errors"] == []


async def test_cached_model_reply_does_not_cache_tool_results(acts, stack):
    add_persona(stack)
    _, audit, _ = connect(stack)
    await generate(acts, stack)
    await generate(acts, stack)
    assert len(stack.llm.calls) == 1
    assert len(audit.records) == 2


class Provider:
    def __init__(self, *tools):
        self._tools = list(tools)

    async def tools(self, identity):
        return self._tools


class BrokenProvider:
    async def tools(self, identity):
        raise ConnectionError(SECRET)


class HangingProvider:
    async def tools(self, identity):
        await asyncio.sleep(2)
        return []


async def _fail(args):
    raise ValueError(SECRET)


async def _hang(args):
    await asyncio.sleep(30)


async def _found(args):
    return [Passage(chunk_id="w1", text="web", score=1.0, citation=Citation(doc_id="w1"))]


@pytest.mark.parametrize(
    ("provider", "errors", "sources"),
    [
        (
            Provider(Tool("bad", "", _fail), Tool("slow", "", _hang, timeout_s=0.01),
                     Tool("good", "", _found)),
            ["bad: ValueError", "slow: TimeoutError"],
            {"good"},
        ),
        (BrokenProvider(), ["tools: ConnectionError"], set()),
        (HangingProvider(), ["tools: TimeoutError"], set()),
    ],
    ids=["tools-fail", "provider-fails", "provider-hangs"],
)
async def test_failures_are_isolated_and_carry_the_type_only(
    acts, stack, caplog, monkeypatch, provider, errors, sources
):
    monkeypatch.setattr(activities, "TOOL_LISTING_TIMEOUT_S", 0.01)
    add_persona(stack, allowed=("bad", "slow", "good"))
    cite_everything(stack)
    stack.deps.tools = provider
    with caplog.at_level(logging.DEBUG):
        art = await generate(acts, stack)
    assert art.content["tool_errors"] == errors
    assert {c.external_source for c in external(art)} == sources
    if sources:  # documents come first, so an over-budget prompt drops tool evidence first
        prompt = stack.llm.calls[0]["messages"][-1].content
        ids = re.findall(r"\[(E\d+)\]", prompt)
        assert re.search(r"\[(E\d+)\]\nweb", prompt)[1] == ids[-1] != "E1"
    logged = "".join(logging.Formatter().format(r) for r in caplog.records)
    assert SECRET not in logged + json.dumps(art.model_dump(mode="json"))
    assert all(e.split(":")[0] in logged for e in errors)


async def test_merge_keeps_tool_errors_and_translation_leaves_them_alone(acts, stack):
    add_persona(stack)
    stack.deps.tools = BrokenProvider()
    art = await generate(acts, stack)
    merged = await ActivityEnvironment().run(
        acts.merge_items, TENANT, None, "insights", INSIGHTS, [art.model_dump(mode="json")], 0, "u1", None,
    )
    assert merged.content["tool_errors"] == ["tools: ConnectionError"]
    french = await ActivityEnvironment().run(acts.translate_artifact, TENANT, merged, "fr")
    assert french.content["tool_errors"] == ["tools: ConnectionError"]


async def test_summaries_arriving_as_dicts_are_accepted(acts, stack):
    # Plain dicts passed straight to the activity; Temporal is not involved here.
    add_persona(stack)
    ref = SectionSummaryRef(doc_id="docA", section_id="s1", key="k", long_tokens=1, short_tokens=1)
    assert await generate(acts, stack, roles=None, summaries=[ref.model_dump()]) is not None
