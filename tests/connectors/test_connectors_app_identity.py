"""App-only identity: refused for interactive calls, the only identity scheduled sync can use."""
import ast
from pathlib import Path

import pytest
from connectors_helpers import CONFIG, Graph, StubBroker, build, conn, m365_manifest

from aiplane.connectors.contracts import ConnectorDenied, ConnectorHarness
from aiplane.connectors.errors import RateLimitExceeded
from aiplane.connectors.manifests import load_manifest
from aiplane.connectors.tools import ConnectorToolProvider
from aiplane.core.models import Identity

SRC = Path(__file__).resolve().parents[2] / "src" / "aiplane"
ADMIN = Identity(tenant_id="t1", user_id="root", roles=["member", "admin"])
ARGS = {"url": "https://contoso.sharepoint.com/sites/f/Budget.xlsx"}


def app_manifest():
    return load_manifest(CONFIG / "m365_app.yaml")


def world(*, delegated=None, app=None, app_manifest_=None, approve_app=True, approve_delegated=True):
    """The delegated connection `c1` points at the app connection `app`."""
    user, robot = m365_manifest(), app_manifest_ or app_manifest()
    rows = [
        conn(user, **{"sync_connection_id": "app", **(delegated or {})}),
        conn(robot, **{"cid": "app", "roles": ("member", "admin"), **(app or {})}),
    ]
    graph, broker = Graph(), StubBroker()
    harness, audit, registry, store = build(user, graph, connections=rows, broker=broker, approve=approve_delegated)
    registry.register(robot)
    if approve_app:
        registry.approve(robot, "tester")
    return harness, audit, registry, store, broker, graph


@pytest.mark.parametrize("name", ["m365", "google_workspace"])
def test_app_manifests_mirror_the_delegated_read_operations(name):
    user, robot = load_manifest(CONFIG / f"{name}.yaml"), load_manifest(CONFIG / f"{name}_app.yaml")
    assert robot.name == f"{name}_app" and robot.auth_mode == "service_account"
    assert robot.oauth.flow == "client_credentials"
    assert (robot.plugin_class, robot.base_url) == (user.plugin_class, user.base_url)
    assert [o for o in user.operations if o.name != "search_files"] == robot.operations
    assert all(o.kind != "action" for o in robot.operations)


@pytest.mark.parametrize("auth_mode,flow", [
    ("service_account", "client_credentials"), ("delegated_user", "client_credentials"),
    ("service_account", "obo"),
])
async def test_interactive_invoke_refuses_an_app_only_connection_before_any_token(auth_mode, flow):
    base = app_manifest()
    robot = base.model_copy(update={"auth_mode": auth_mode, "oauth": base.oauth.model_copy(update={"flow": flow})})
    harness, audit, _, _, broker, graph = world(app_manifest_=robot)
    for token in (None, "host-jwt"):
        with pytest.raises(ConnectorDenied):
            await harness.invoke(ADMIN, "app", "resolve_link", ARGS, user_token=token)
    assert broker.calls == [] and graph.requests == []
    assert {(r.detail, r.user_id, r.outcome) for r in audit.records} == {("app_only_interactive", "root", "denied")}


async def test_app_only_connections_and_tools_are_not_listed_to_interactive_callers():
    harness, _, registry, store, _, _ = world()
    assert [c.connection_id for c in await harness.connections(ADMIN)] == ["c1"]
    tools = await ConnectorToolProvider(harness, registry, store).tools(ADMIN)
    assert [t.name for t in tools] == ["m365.search_files"]


async def test_scheduled_view_uses_the_app_connection_and_audits_it():
    harness, audit, _, _, broker, _ = world(delegated={"roles": ()}, app={"roles": ()})
    view = harness.scheduled_view()
    assert isinstance(view, ConnectorHarness)
    result = await view.invoke(ADMIN, "c1", "resolve_link", ARGS)
    assert result.connector == "m365_app" and result.files
    assert broker.calls == [("m365_app", "__source_sync__", None)]
    (record,) = audit.records
    assert (record.connection_id, record.connector, record.user_id, record.outcome) == (
        "app", "m365_app", "__source_sync__", "ok")


async def test_scheduled_view_lists_the_delegated_connections_without_role_filtering():
    harness, *_ = world(delegated={"roles": ()})
    view = harness.scheduled_view()
    assert [c.connection_id for c in await view.connections(Identity(tenant_id="t1", user_id="x"))] == ["c1"]
    assert await view.connections(Identity(tenant_id="t2", user_id="x")) == []


@pytest.mark.parametrize("change,code", [
    ({"delegated": {"sync_connection_id": None}}, "no_sync_connection"),
    ({"delegated": {"sync_connection_id": "nope"}}, "connection_not_found"),
    ({"delegated": {"enabled": False}}, "connection_disabled"),
    ({"app": {"enabled": False}}, "connection_disabled"),
    ({"app": {"tenant": "t2"}}, "connection_not_found"),
    ({"delegated": {"sync_connection_id": "c1"}}, "sync_not_app_only"),
    ({"approve_app": False}, "manifest_not_approved"),
    ({"approve_delegated": False}, "manifest_not_approved"),
    ({"app": {"domain": "other.example.com"}}, "sync_mismatch"),
    ({"delegated": {"domain": "contoso.com"}}, "sync_mismatch"),
    ({"app": {"entra_tenant": "fabrikam.onmicrosoft.com"}}, "sync_mismatch"),
    ({"app_manifest_": "other_base_url"}, "sync_mismatch"),
    ({"app_manifest_": "other_plugin"}, "sync_mismatch"),
    ({"app_manifest_": "user_grant"}, "sync_not_app_only"),
])
async def test_scheduled_view_fails_closed(change, code):
    if which := change.get("app_manifest_"):
        base = app_manifest()
        change = {"app_manifest_": base.model_copy(update={
            "other_base_url": {"base_url": "https://graph.microsoft.com/beta"},
            "other_plugin": {"plugin_class": "aiplane.connectors.plugins.google_workspace:GoogleWorkspacePlugin"},
            # service_account but a per-user grant: it would read a stored user refresh token
            "user_grant": {"oauth": base.oauth.model_copy(update={"flow": "auth_code"})},
        }[which])}
    harness, audit, _, _, broker, graph = world(**change)
    with pytest.raises(ConnectorDenied):
        await harness.scheduled_view().invoke(ADMIN, "c1", "resolve_link", ARGS)
    assert broker.calls == [] and graph.requests == []
    assert [(r.detail, r.user_id) for r in audit.records] == [(code, "__source_sync__")]


async def test_scheduled_view_refuses_a_user_token_and_actions():
    base = app_manifest()
    act = base.operations[0].model_copy(update={"name": "wipe", "kind": "action"})
    harness, audit, _, _, broker, graph = world(
        app_manifest_=base.model_copy(update={"operations": [*base.operations, act]}))
    view = harness.scheduled_view()
    with pytest.raises(ConnectorDenied):
        await view.invoke(ADMIN, "c1", "resolve_link", ARGS, user_token="host-jwt")
    with pytest.raises(ConnectorDenied):
        await view.invoke(ADMIN, "c1", "wipe", ARGS, confirmation="yes")
    assert broker.calls == [] and graph.requests == []
    assert [r.detail for r in audit.records] == ["user_token_refused", "action_not_scheduled"]
    assert all("host-jwt" not in r.model_dump_json() for r in audit.records)


async def test_scheduled_view_keeps_the_rest_of_the_pipeline():
    harness, audit, *_ = world(app_manifest_=app_manifest().model_copy(update={"rate_limit_per_minute": 1}))
    view = harness.scheduled_view()
    await view.invoke(ADMIN, "c1", "resolve_link", ARGS)
    with pytest.raises(RateLimitExceeded):
        await view.invoke(ADMIN, "c1", "resolve_link", ARGS)
    assert audit.records[-1].detail == "rate_limited" and audit.records[-1].connection_id == "app"


def test_only_the_worker_may_build_a_scheduled_view():
    callers = {
        path.relative_to(SRC).as_posix()
        for path in SRC.rglob("*.py")
        for node in ast.walk(ast.parse(path.read_text("utf-8")))
        if (isinstance(node, ast.Attribute) and node.attr == "scheduled_view")
        or (isinstance(node, ast.Constant) and node.value == "scheduled_view")
    }
    # The conformance kit only calls it on a harness it builds itself, with a stub token broker.
    assert callers <= {"services/worker.py", "connectors/conformance.py"}
    # It calls it on whatever harness it is given, so nothing in the product may import the kit.
    importers = {
        path.relative_to(SRC).as_posix()
        for path in SRC.rglob("*.py")
        for node in ast.walk(ast.parse(path.read_text("utf-8")))
        if isinstance(node, ast.Import | ast.ImportFrom)
        for name in [getattr(node, "module", None) or "", *(a.name for a in node.names)]
        if "conformance" in name.split(".")
    }
    assert not importers
