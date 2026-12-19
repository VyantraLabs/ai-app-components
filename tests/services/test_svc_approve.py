"""The approve command writes and removes approval rows; running services follow within the TTL."""
from __future__ import annotations

import asyncio
import time

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import make_conninfo
from pydantic import SecretStr

from aiplane.connectors.errors import ManifestChanged, ManifestNotApproved
from aiplane.connectors.manifests import load_manifest, manifest_fingerprint
from aiplane.connectors.pgstores import PostgresApprovalStore
from aiplane.connectors.registry import InMemoryApprovalStore, ManifestRegistry
from aiplane.services import approve, compose, migrate
from aiplane.services.compose import Resources
from aiplane.services.settings import Settings, SettingsError

pytest_plugins = ["support.pg"]


def test_the_command_takes_either_a_manifest_with_an_approver_or_a_revocation():
    assert approve.parse_args(["m.yaml", "--approved-by", "rishi"]).approved_by == "rishi"
    assert approve.parse_args(["--revoke", "m365", "1.0"]).revoke == ["m365", "1.0"]
    for bad in ([], ["m.yaml"], ["--approved-by", "x"], ["m.yaml", "--approved-by", "x", "--revoke", "a", "1"]):
        with pytest.raises(SystemExit):
            approve.parse_args(bad)


async def wait_until(check, timeout=5.0):
    deadline = time.monotonic() + timeout
    while not check():
        assert time.monotonic() < deadline, "condition not reached"
        await asyncio.sleep(0.02)


async def test_an_approval_that_is_removed_or_changed_takes_effect_without_a_restart(m365_manifests):
    manifest = load_manifest(m365_manifests / "m365.yaml")
    key = (manifest.name, manifest.version)
    store, registry = InMemoryApprovalStore(), ManifestRegistry()
    registry.register(manifest)
    await store.save(*key, manifest_fingerprint(manifest), "admin")
    await registry.load_approvals(store)
    refresher = asyncio.create_task(compose._refresh_approvals(registry, store, Settings(connector_approval_ttl_s=0.02)))

    def denied(error: type[Exception]) -> bool:
        try:
            registry.get(*key)
        except (ManifestChanged, ManifestNotApproved) as raised:
            return type(raised) is error
        return False

    try:
        assert registry.get(*key) == manifest
        await store.save(*key, "f" * 64, "admin")  # re-approved at a different fingerprint
        await wait_until(lambda: denied(ManifestChanged))
        await store.delete(*key)
        await wait_until(lambda: denied(ManifestNotApproved))
    finally:
        refresher.cancel()


async def test_a_failing_reload_keeps_the_last_approvals_and_leaks_nothing(m365_manifests, caplog):
    manifest = load_manifest(m365_manifests / "m365.yaml")
    registry = ManifestRegistry()
    registry.register(manifest)
    registry.approve(manifest, "admin")

    class Broken:
        async def load(self):
            raise RuntimeError("postgresql://svc:pw-leaky@db/x unreachable")

    task = asyncio.create_task(
        compose._refresh_approvals(registry, Broken(), Settings(connector_approval_ttl_s=0.01, pg_url=SecretStr("postgresql://svc:pw-leaky@db/x")))
    )
    await asyncio.sleep(0.1)
    task.cancel()
    assert registry.get(manifest.name, manifest.version) == manifest
    assert "reloading connector approvals failed" in caplog.text and "pw-leaky" not in caplog.text


# ------------------------------------------------------------------ against PostgreSQL

SERVICE_ROLE = "aiplane_chat"


@pytest.fixture(scope="module")
def owner_settings(pg_admin_conninfo, pg_app_conninfo):
    with psycopg.connect(pg_admin_conninfo, autocommit=True) as admin:
        if not admin.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (SERVICE_ROLE,)).fetchone():
            admin.execute(sql.SQL("CREATE ROLE {} LOGIN").format(sql.Identifier(SERVICE_ROLE)))
    settings = Settings(pg_migrate_url=SecretStr(pg_app_conninfo), embedding_dim=4)
    asyncio.run(migrate.run(settings))
    return settings


def approvals(settings: Settings, role: str | None = None) -> set[tuple[str, str, str]]:
    conninfo = settings.pg_migrate_url.get_secret_value()
    with psycopg.connect(make_conninfo(conninfo, user=role) if role else conninfo) as conn:
        return set(conn.execute("SELECT name, version, approved_by FROM ai_manifest_approvals").fetchall())


@pytest.mark.integration
async def test_approve_prints_the_fingerprint_and_writes_the_row_and_revoke_removes_it(owner_settings, m365_manifests):
    path = m365_manifests / "m365.yaml"
    manifest = load_manifest(path)
    said = await approve.run(owner_settings, approve.parse_args([str(path), "--approved-by", "rishi"]))
    assert manifest_fingerprint(manifest) in said
    assert (manifest.name, manifest.version, "rishi") in approvals(owner_settings)
    assert (manifest.name, manifest.version, "rishi") in approvals(owner_settings, SERVICE_ROLE)

    assert await approve.run(owner_settings, approve.parse_args(["--revoke", manifest.name, manifest.version])) == (
        f"revoked {manifest.name} {manifest.version}"
    )
    assert approvals(owner_settings) == set()

    await approve.run(owner_settings, approve.parse_args([str(path), "--approved-by", "rishi"]))
    store = PostgresApprovalStore(owner_settings.pg_migrate_url.get_secret_value())
    assert await store.block(manifest.name, manifest.version, manifest_fingerprint(manifest))
    assert await approve.run(owner_settings, approve.parse_args(["--revoke", manifest.name, manifest.version])) == (
        f"revoked {manifest.name} {manifest.version}"
    )
    assert approvals(owner_settings) == set()
    with pytest.raises(SettingsError, match="no approval for m365"):
        await approve.run(owner_settings, approve.parse_args(["--revoke", manifest.name, manifest.version]))


@pytest.mark.integration
async def test_an_unreadable_manifest_is_a_settings_error(owner_settings, tmp_path):
    (tmp_path / "bad.yaml").write_text("- not a mapping\n")
    with pytest.raises(SettingsError, match="cannot load manifest"):
        await approve.run(owner_settings, approve.parse_args([str(tmp_path / "bad.yaml"), "--approved-by", "x"]))
    with pytest.raises(SettingsError, match="cannot load manifest"):
        await approve.run(owner_settings, approve.parse_args([str(tmp_path / "missing.yaml"), "--approved-by", "x"]))


@pytest.mark.integration
async def test_a_running_service_follows_an_approval_and_its_revocation(owner_settings, m365_manifests):
    path = m365_manifests / "m365.yaml"
    manifest = load_manifest(path)
    url = owner_settings.pg_migrate_url
    settings = Settings(mode="dev", pg_url=url, connector_manifest_dir=m365_manifests, connector_approval_ttl_s=0.05)
    res = Resources(settings)
    pool = await compose.open_pg_pool(res)
    connectors = await compose.build_connectors(res, compose.build_secret_store(res), pool)

    def approved() -> bool:
        try:
            connectors.manifests.get(manifest.name, manifest.version)
        except ManifestNotApproved:
            return False
        return True

    try:
        assert not approved()  # a fresh install approves nothing
        await approve.run(owner_settings, approve.parse_args([str(path), "--approved-by", "rishi"]))
        await wait_until(approved)
        await approve.run(owner_settings, approve.parse_args(["--revoke", manifest.name, manifest.version]))
        await wait_until(lambda: not approved())
    finally:
        await res.aclose()
