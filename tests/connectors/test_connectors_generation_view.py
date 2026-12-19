"""The harness view for generation: only admin-shared organisation connections, search only, no user token."""
import pytest
from connectors_helpers import IDENT, Graph, StubBroker, build, conn, m365_manifest

from aiplane.connectors.contracts import ConnectorDenied, ConnectorHarness
from aiplane.connectors.tools import ConnectorToolProvider

SHARED = {"shared_in_artifacts": True}
ARGS = {"query": "budget"}


def manifest(auth_mode, flow=None):
    base = m365_manifest()
    oauth = base.oauth.model_copy(update={"flow": flow}) if flow else None
    return base.model_copy(update={"auth_mode": auth_mode, "oauth": oauth})


def world(m, **connection):
    graph, broker = Graph(), StubBroker()
    harness, audit, registry, store = build(m, graph, connections=[conn(m, **connection)], broker=broker)
    return harness, audit, registry, store, broker, graph


async def names(harness, registry, store, identity=IDENT):
    return [t.name for t in await ConnectorToolProvider(harness, registry, store).tools(identity)]


@pytest.mark.parametrize(("auth_mode", "flow"), [("api_key", None), ("service_account", "client_credentials")])
async def test_a_shared_organisation_connection_is_listed_and_usable(auth_mode, flow):
    harness, audit, registry, store, broker, _ = world(manifest(auth_mode, flow), **SHARED)
    view = harness.generation_view()
    assert isinstance(view, ConnectorHarness)
    assert await names(view, registry, store) == ["m365.search_files"]
    assert (await view.invoke(IDENT, "c1", "search_files", ARGS)).passages
    assert broker.calls == [("m365", "u1", None)]
    assert [(r.outcome, r.user_id) for r in audit.records] == [("ok", "u1")]


@pytest.mark.parametrize(("auth_mode", "flow", "settings", "code", "chat_allows"), [
    ("delegated_user", "obo", {}, "not_organisation_identity", True),
    ("delegated_user", "obo", SHARED, "not_organisation_identity", True),
    ("none", None, SHARED, "not_organisation_identity", True),
    # a service account on a per-user grant would read one person's stored token
    ("service_account", "auth_code", SHARED, "not_organisation_identity", False),
    ("api_key", None, {}, "not_shared_in_artifacts", True),
    ("api_key", None, {"shared_in_artifacts": "true"}, "not_shared_in_artifacts", True),
    ("api_key", None, {"shared_in_artifacts": 1}, "not_shared_in_artifacts", True),
    ("service_account", "client_credentials", {}, "not_shared_in_artifacts", False),
])
async def test_other_connections_are_refused_in_generation_only(auth_mode, flow, settings, code, chat_allows):
    harness, audit, registry, store, broker, graph = world(manifest(auth_mode, flow), **settings)
    view = harness.generation_view()
    assert await view.connections(IDENT) == [] and await names(view, registry, store) == []
    with pytest.raises(ConnectorDenied):
        await view.invoke(IDENT, "c1", "search_files", ARGS)
    assert broker.calls == [] and graph.requests == []
    assert [(r.outcome, r.detail) for r in audit.records] == [("denied", code)]
    assert await names(harness, registry, store) == (["m365.search_files"] if chat_allows else [])
    if chat_allows:
        assert (await harness.invoke(IDENT, "c1", "search_files", ARGS)).passages


@pytest.mark.parametrize(("connection", "operation", "kwargs", "code"), [
    ({}, "resolve_link", {}, "not_search"),
    ({}, "search_files", {"user_token": "host-jwt"}, "user_token_refused"),
    ({}, "search_files", {"persona_allowed": ["web"]}, "persona_denied"),
    ({"roles": ("admin",)}, "search_files", {}, "role_denied"),
    ({"enabled": False}, "search_files", {}, "connection_disabled"),
    ({"tenant": "t2"}, "search_files", {}, "connection_not_found"),
])
async def test_the_rest_of_the_policy_still_applies(connection, operation, kwargs, code):
    harness, audit, _, _, broker, graph = world(manifest("api_key"), **SHARED, **connection)
    view = harness.generation_view()
    with pytest.raises(ConnectorDenied):
        await view.invoke(IDENT, "c1", operation, ARGS, **kwargs)
    assert broker.calls == [] and graph.requests == []
    assert [r.detail for r in audit.records] == [code]
