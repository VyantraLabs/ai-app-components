import sys
import types

import pytest

from aiplane.core.adapters.registry import HostPorts, build_ports
from aiplane.core.models import Identity
from aiplane.core.ports import Tool
from aiplane_packs.meetings.context import MeetingContextSource


def mem_spec():
    return {
        "token_verifier": {"adapter": "memory", "tokens": {"tok": {"tenant_id": "t", "user_id": "u"}}},
        "principal_resolver": {"adapter": "memory", "mapping": {("t", "u"): {"a"}}},
        "document_source": {"adapter": "memory"},
        "result_sink": {"adapter": "memory"},
        "notification_sink": {"adapter": "memory"},
    }


async def test_memory_build_and_default_tool_provider():
    ports = build_ports(mem_spec())
    assert isinstance(ports, HostPorts)
    assert (await ports.token_verifier.verify("tok")).user_id == "u"
    assert await ports.principal_resolver.principals("t", "u") == {"a"}
    assert await ports.tool_provider.tools(Identity(tenant_id="t", user_id="u")) == []


def test_http_adapter_built_with_options():
    spec = mem_spec()
    spec["token_verifier"] = {"adapter": "http", "base_url": "http://h", "auth_header": ("k", "v")}
    ports = build_ports(spec)
    assert type(ports.token_verifier).__name__ == "HttpTokenVerifier"


def test_sqlmap_adapter_with_import_refs(monkeypatch):
    mod = types.ModuleType("fake_host_db")

    async def storage(key):
        return b""

    mod.connect = lambda: None
    mod.storage = storage
    monkeypatch.setitem(sys.modules, "fake_host_db", mod)
    spec = mem_spec()
    spec["principal_resolver"] = {
        "adapter": "sqlmap", "connect": "fake_host_db:connect",
        "mapping": {"table": "t", "tenant_column": "a", "user_column": "b", "principal_column": "c"},
    }
    spec["document_source"] = {
        "adapter": "sqlmap", "connect": "fake_host_db:connect", "storage": "fake_host_db:storage",
        "mapping": {"table": "t", "tenant_column": "a", "doc_column": "b", "filename_column": "c",
                    "media_type_column": "d", "storage_key_column": "e"},
    }
    ports = build_ports(spec)
    assert type(ports.principal_resolver).__name__ == "SqlMappedPrincipalResolver"
    assert type(ports.document_source).__name__ == "SqlMappedDocumentSource"


def test_sqlmap_not_allowed_for_other_ports():
    spec = mem_spec()
    spec["result_sink"] = {"adapter": "sqlmap", "connect": lambda: None}
    with pytest.raises(ValueError, match="sqlmap"):
        build_ports(spec)


class GoodTools:
    def __init__(self, label):
        self.label = label

    async def tools(self, identity):
        return [Tool(self.label, "d", None)]


class BadPlugin:
    pass


async def test_plugin_loading(monkeypatch):
    mod = types.ModuleType("fake_plugins")
    mod.GoodTools, mod.BadPlugin = GoodTools, BadPlugin
    monkeypatch.setitem(sys.modules, "fake_plugins", mod)
    spec = mem_spec()
    spec["tool_provider"] = {"adapter": "plugin", "class": "fake_plugins:GoodTools", "options": {"label": "x"}}
    ports = build_ports(spec)
    assert [t.name for t in await ports.tool_provider.tools(Identity(tenant_id="t", user_id="u"))] == ["x"]

    spec["tool_provider"] = {"adapter": "plugin", "class": "fake_plugins:BadPlugin"}
    with pytest.raises(TypeError, match="ToolProvider"):
        build_ports(spec)
    spec["tool_provider"] = {"adapter": "plugin", "class": "no_colon"}
    with pytest.raises(ValueError):
        build_ports(spec)


def test_validation_errors():
    spec = mem_spec()
    del spec["result_sink"]
    with pytest.raises(ValueError, match="result_sink"):
        build_ports(spec)
    with pytest.raises(ValueError, match="unknown adapter"):
        build_ports({**mem_spec(), "result_sink": {"adapter": "carrier-pigeon"}})
    with pytest.raises(ValueError, match="unknown port"):
        build_ports({**mem_spec(), "bogus": {"adapter": "memory"}})


class OnlyCurrent:
    async def current(self, tenant_id, session_id):
        return None


class WithAudience(OnlyCurrent):
    async def audience(self, tenant_id, session_id):
        return []


def test_a_session_context_plugin_needs_both_methods(monkeypatch):
    mod = types.ModuleType("fake_sessions")
    mod.OnlyCurrent, mod.WithAudience = OnlyCurrent, WithAudience
    monkeypatch.setitem(sys.modules, "fake_sessions", mod)
    spec = mem_spec()
    spec["session_context"] = {"adapter": "plugin", "class": "fake_sessions:OnlyCurrent"}
    with pytest.raises(TypeError, match="audience"):
        build_ports(spec)
    spec["session_context"] = {"adapter": "plugin", "class": "fake_sessions:WithAudience"}
    assert isinstance(build_ports(spec).session_context, WithAudience)


async def test_the_meetings_context_source_has_no_audience_unless_the_host_gives_one(monkeypatch):
    async def audience(tenant_id, session_id):
        return ["u2", "u1"]

    mod = types.ModuleType("fake_meetings_host")
    mod.state, mod.audience = None, audience
    monkeypatch.setitem(sys.modules, "fake_meetings_host", mod)
    mod.state = audience
    assert await MeetingContextSource("fake_meetings_host:state").audience("t", "s") == []
    source = MeetingContextSource("fake_meetings_host:state", "fake_meetings_host:audience")
    assert await source.audience("t", "s") == ["u2", "u1"]


async def test_hostports_selects_the_http_session_context():
    spec = mem_spec()
    spec["session_context"] = {
        "adapter": "http", "base_url": "http://host/api", "auth_header": ("Authorization", "Bearer x"), "timeout_s": 3,
    }
    context = build_ports(spec).session_context
    assert type(context).__name__ == "HttpSessionContext"
    await context.aclose()
    spec["session_context"] = {"adapter": "carrier-pigeon"}
    with pytest.raises(ValueError, match="session_context"):
        build_ports(spec)
