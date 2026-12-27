"""migrate fails with the missing extra's name, before any DDL, and imports no component at load."""
from __future__ import annotations

import subprocess
import sys

import pytest
from pydantic import SecretStr

from aiplane.services import migrate
from aiplane.services.settings import Settings, SettingsError

UNREACHABLE = Settings(pg_migrate_url=SecretStr("postgresql://nobody@127.0.0.1:1/none"), embedding_dim=8)


def test_importing_migrate_loads_no_component_schema_module():
    code = (
        "import sys, aiplane.services.migrate\n"
        "print(','.join(m for m in ('aiplane.speech.pgstore', 'aiplane.agents.pgstore', 'cryptography', 'psycopg')"
        " if m in sys.modules))"
    )
    out = subprocess.run([sys.executable, "-I", "-c", code], capture_output=True, text=True, check=True)
    assert out.stdout.strip() == ""


@pytest.mark.parametrize(("module", "extra"), [
    ("aiplane.speech.pgstore", "speech"), ("aiplane.connectors.pgstores", "connectors"),
    ("aiplane.agents.pgstore", "agents"),
])
async def test_a_missing_extra_is_named_and_nothing_is_attempted(monkeypatch, module, extra):
    monkeypatch.setitem(sys.modules, module, None)  # what an absent dependency looks like to import
    with pytest.raises(SettingsError) as raised:
        await migrate.run(UNREACHABLE)  # an attempt to connect would raise a different error
    assert f"needs the '{extra}' extra" in str(raised.value) and module in str(raised.value)


def test_every_component_schema_is_a_step():
    assert {s.module for s in migrate.STEPS} == {
        "aiplane.retrieval.pgstore", "aiplane.retrieval.sources.pgstore", "aiplane.genflow.cache",
        "aiplane.genflow.pgstore", "aiplane.agents.pgstore", "aiplane.connectors.pgstores",
        "aiplane.speech.pgstore", "aiplane.services.jobwatch_pg",
    }


async def test_an_unreachable_database_is_a_startup_error_that_echoes_no_dsn_detail():
    from aiplane.services.settings import StartupError

    settings = Settings(pg_migrate_url=SecretStr("postgresql://owner:pw-leaky@127.0.0.1:1/aiplane"), embedding_dim=8)
    with pytest.raises(StartupError, match="PostgreSQL at AIPLANE_PG_MIGRATE_URL") as raised:
        await migrate.run(settings)
    assert "pw-leaky" not in str(raised.value) and "127.0.0.1" not in str(raised.value)
