"""Shared fixtures: a dev-mode settings factory and a host-port spec with one dev token.

This directory is a package so that this module is `services.conftest`: other test directories do
`from conftest import ...`, which a second top-level `conftest` module would shadow."""
from __future__ import annotations

from pathlib import Path

import pytest

from aiplane.core.models import Identity
from aiplane.services.settings import Settings

ROOT = Path(__file__).resolve().parents[2]
TOKEN = "dev-token"
IDENTITY = Identity(tenant_id="t1", user_id="u1", session_id="s1")

DEV_PORTS = f"""
token_verifier:
  adapter: memory
  tokens:
    {TOKEN}: {{tenant_id: t1, user_id: u1, session_id: s1}}
principal_resolver: {{adapter: memory}}
document_source: {{adapter: memory}}
result_sink: {{adapter: memory}}
notification_sink: {{adapter: memory}}
"""


@pytest.fixture
def ports_file(tmp_path: Path) -> Path:
    path = tmp_path / "host-ports.yaml"
    path.write_text(DEV_PORTS)
    return path


@pytest.fixture
def session_member(ports_file: Path) -> None:
    """For tests whose token names session s1: the host's audience port lists its user."""
    ports_file.write_text(ports_file.read_text() + (
        'session_context: {adapter: plugin, class: "aiplane.agents:StaticSessionContext", '
        "options: {context: null, audience: [u1]}}\n"
    ))


@pytest.fixture
def dev_settings(ports_file: Path):
    """Dev mode with only the YAML inputs set: every infrastructure client is a stand-in."""

    def make(**overrides) -> Settings:
        values = {
            "mode": "dev", "config_path": ROOT / "config" / "default.yaml", "host_ports_path": ports_file,
            "packs": "aiplane_packs.meetings",
            "temporal_address": "temporal.invalid:7233",
        }
        return Settings(**{**values, **overrides})

    return make


@pytest.fixture
def m365_manifests(tmp_path: Path) -> Path:
    """Manifest dir with the one shipped connector that needs no writable secret store."""
    target = tmp_path / "manifests"
    target.mkdir()
    (target / "m365.yaml").write_text((ROOT / "config" / "connectors" / "m365.yaml").read_text())
    return target
