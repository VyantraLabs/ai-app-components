import sys
import types

import pytest

from aiplane.core.adapters.registry import HostPorts, build_ports
from aiplane.core.models import Identity
from aiplane.core.ports import Tool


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
