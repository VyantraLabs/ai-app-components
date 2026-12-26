"""Audit sinks from the host-port configuration."""
import sys
import types

import pytest

from aiplane.core.adapters.registry import build_audit_sinks, build_ports
from aiplane.core.bus import InMemoryBus
from aiplane.core.telemetry import AuditEventSink, BusSink, LogSink


class Plugin:
    def __init__(self, token):
        self.token = token

    async def record(self, event):
        pass


@pytest.fixture
def plugin_module(monkeypatch):
    mod = types.ModuleType("auditplug")
    mod.Sink = Plugin
    monkeypatch.setitem(sys.modules, "auditplug", mod)


def test_absent_list_defaults_to_log():
    assert [type(s) for s in build_audit_sinks(None)] == [LogSink]


def test_empty_list_is_refused_in_production_only():
    assert build_audit_sinks([]) == []
    with pytest.raises(ValueError, match="audit"):
        build_audit_sinks([], production=True)


def test_bus_needs_a_bus_and_unknown_adapter_is_refused():
    with pytest.raises(ValueError, match="bus"):
        build_audit_sinks([{"adapter": "bus"}])
    assert isinstance(build_audit_sinks([{"adapter": "bus"}], bus=InMemoryBus())[0], BusSink)
    with pytest.raises(ValueError, match="nope"):
        build_audit_sinks([{"adapter": "nope"}])


async def test_plugin_gets_options_with_secret_refs_resolved(plugin_module):
    from aiplane.services.compose import _resolve_secret_refs

    class Secrets:
        async def get(self, ref):
            return "s3cret" if ref == "audit-token" else None

    raw = [{"adapter": "plugin", "class": "auditplug:Sink", "options": {"token": {"secret_ref": "audit-token"}}}]
    sinks = build_audit_sinks(await _resolve_secret_refs(raw, Secrets()))
    assert isinstance(sinks[0], AuditEventSink) and sinks[0].token == "s3cret"


def test_plugin_that_is_not_a_sink_is_refused(plugin_module):
    with pytest.raises(TypeError):
        build_audit_sinks([{"adapter": "plugin", "class": "builtins:object"}])


def test_build_ports_carries_the_audit_sinks():
    from test_registry import mem_spec

    ports = build_ports(mem_spec() | {"audit": [{"adapter": "log"}]})
    assert [type(s) for s in ports.audit] == [LogSink]
    assert [type(s) for s in build_ports(mem_spec()).audit] == [LogSink]
