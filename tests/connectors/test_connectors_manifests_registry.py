import pytest
from connectors_helpers import CONFIG, google_manifest, m365_manifest

from aiplane.connectors.contracts import (
    ConnectorDenied,
    ConnectorError,
    ConnectorManifest,
    OperationSpec,
)
from aiplane.connectors.errors import ManifestChanged, ManifestNotApproved
from aiplane.connectors.manifests import (
    ManifestError,
    load_manifest,
    load_manifests,
    manifest_fingerprint,
    validate_manifest,
)
from aiplane.connectors.registry import InMemoryConnectionStore, ManifestRegistry
from aiplane.connectors.secrets import (
    EncryptedFileSecretStore,
    EnvSecretStore,
    InMemorySecretStore,
)


def base(**kw):
    d = {
        "name": "demo", "version": "1", "binding": "rest", "base_url": "https://api.example.com/v1",
        "allowed_hosts": ["api.example.com"], "auth_mode": "none",
        "operations": [OperationSpec(name="ping", kind="search", binding_config={"path": "/ping"})],
    }
    d.update(kw)
    return ConnectorManifest(**d)


def test_shipped_manifests_load_and_validate():
    ms = load_manifests(CONFIG)
    assert set(ms) == {(n, "1") for n in ("m365", "google_workspace", "m365_app", "google_workspace_app")}


def test_base_url_host_must_be_allowed():
    with pytest.raises(ManifestError, match="base_url"):
        validate_manifest(base(base_url="https://other.example.com/v1"))
    with pytest.raises(ManifestError, match="https"):
        validate_manifest(base(base_url="http://api.example.com"))
    with pytest.raises(ManifestError, match="userinfo"):
        validate_manifest(base(base_url="https://u:p@api.example.com"))


def test_oauth_urls_must_be_allowed():
    from aiplane.connectors.contracts import OAuthConfig
    oauth = OAuthConfig(token_url="https://evil.example.net/token", flow="client_credentials")
    with pytest.raises(ManifestError, match="token_url"):
        validate_manifest(base(auth_mode="service_account", oauth=oauth))
    oauth = OAuthConfig(token_url="https://api.example.com/t", authorize_url="https://evil.example.net/a")
    with pytest.raises(ManifestError, match="authorize_url"):
        validate_manifest(base(auth_mode="delegated_user", oauth=oauth))


def test_binding_requirements():
    with pytest.raises(ManifestError, match="base_url"):
        validate_manifest(base(base_url=None))
    with pytest.raises(ManifestError, match="plugin_class"):
        validate_manifest(base(binding="plugin"))
    with pytest.raises(ManifestError, match="plugin_class"):
        validate_manifest(base(binding="plugin", plugin_class="nocolon"))


def test_delegated_needs_oauth_unless_plugin_handles_auth():
    with pytest.raises(ManifestError, match="oauth"):
        validate_manifest(base(auth_mode="delegated_user"))
    validate_manifest(base(auth_mode="delegated_user"), plugin_handles_auth=True)
    with pytest.raises(ManifestError, match="oauth"):
        validate_manifest(base(auth_mode="service_account"))


def test_operations_unique_and_actions_need_schema_and_no_auth_headers():
    ops = [OperationSpec(name="a", kind="search", binding_config={"path": "/a"})] * 2
    with pytest.raises(ManifestError, match="duplicate"):
        validate_manifest(base(operations=ops))
    act = OperationSpec(name="send", kind="action", binding_config={"path": "/s"})
    with pytest.raises(ManifestError, match="input_schema"):
        validate_manifest(base(operations=[act]))
    hdr = OperationSpec(name="a", kind="search", binding_config={"path": "/a", "headers": {"Authorization": "x"}})
    with pytest.raises(ManifestError, match="auth headers"):
        validate_manifest(base(operations=[hdr]))
    bad = OperationSpec(name="a", kind="search", input_schema={"type": "nonsense"}, binding_config={"path": "/a"})
    with pytest.raises(ManifestError, match="input_schema"):
        validate_manifest(base(operations=[bad]))


def test_wildcard_all_hosts_rejected():
    with pytest.raises(ManifestError):
        validate_manifest(base(allowed_hosts=["*"]))


def test_load_manifest_rejects_non_mapping(tmp_path):
    p = tmp_path / "x.yaml"
    p.write_text("- a\n- b\n")
    with pytest.raises(ManifestError):
        load_manifest(p)


def test_fingerprint_is_stable_and_sensitive():
    a, b = m365_manifest(), m365_manifest()
    assert manifest_fingerprint(a) == manifest_fingerprint(b)
    b.operations[0].timeout_s += 1
    assert manifest_fingerprint(a) != manifest_fingerprint(b)
    assert manifest_fingerprint(a) != manifest_fingerprint(google_manifest())


def test_registry_pinning():
    reg = ManifestRegistry()
    m = m365_manifest()
    with pytest.raises(ManifestNotApproved):
        reg.get("m365", "1")
    reg.register(m)
    with pytest.raises(ManifestNotApproved):
        reg.get("m365", "1")
    fp = reg.approve(m, "alice")
    assert reg.get("m365", "1") is m and reg.approved_by("m365", "1") == "alice"
    assert reg.approvals() == {("m365", "1"): fp}
    m.allowed_hosts.append("evil.example.net")           # definition changes after approval
    with pytest.raises(ManifestChanged):
        reg.get("m365", "1")
    reg.approve(m, "bob")                                # re-approval unblocks
    assert reg.get("m365", "1") is m


def test_registry_restored_approvals_block_changed_reload():
    reg = ManifestRegistry()
    m = m365_manifest()
    reg.approve(m, "alice")
    reg2 = ManifestRegistry(reg.approvals())
    changed = m365_manifest()
    changed.rate_limit_per_minute = 9999
    reg2.register(changed)
    with pytest.raises(ManifestChanged):
        reg2.get("m365", "1")
    reg2.register(m365_manifest())
    assert reg2.get("m365", "1")


async def test_connection_store_is_per_tenant():
    from connectors_helpers import conn
    m = m365_manifest()
    store = InMemoryConnectionStore()
    await store.put(conn(m, "c1", "tA"))
    await store.put(conn(m, "c1", "tB"))
    assert (await store.get("tA", "c1")).tenant_id == "tA"
    assert await store.get("tC", "c1") is None
    assert len(await store.list("tA")) == 1
    await store.delete("tA", "c1")
    assert await store.get("tA", "c1") is None and await store.get("tB", "c1")


async def test_secret_stores(tmp_path, monkeypatch):
    mem = InMemorySecretStore()
    await mem.put("a/b", "v")
    assert await mem.get("a/b") == "v"
    await mem.delete("a/b")
    assert await mem.get("a/b") is None
    assert "v" not in repr(mem)

    env = EnvSecretStore(prefix="TESTSEC_", environ={"TESTSEC_S_C1_CLIENT_ID": "abc"})
    assert await env.get("s/c1/client_id") == "abc"
    assert await env.get("other") is None
    with pytest.raises(ConnectorError):
        await env.put("x", "y")
    with pytest.raises(ConnectorError):
        await env.delete("x")
    with pytest.raises(ValueError):
        EnvSecretStore(prefix="")

    from cryptography.fernet import Fernet
    monkeypatch.setenv("AIPLANE_SECRET_KEY", Fernet.generate_key().decode())
    path = tmp_path / "secrets.bin"
    enc = EncryptedFileSecretStore(path)
    await enc.put("k", "super-secret-value")
    assert b"super-secret-value" not in path.read_bytes()
    assert await EncryptedFileSecretStore(path).get("k") == "super-secret-value"
    await enc.delete("k")
    assert await enc.get("k") is None
    monkeypatch.setenv("AIPLANE_SECRET_KEY", Fernet.generate_key().decode())
    await enc.put("k2", "v2")
    with pytest.raises(ConnectorError):
        await EncryptedFileSecretStore(path).get("k2")
    monkeypatch.delenv("AIPLANE_SECRET_KEY")
    with pytest.raises(ConnectorError):
        EncryptedFileSecretStore(path)


def test_denied_is_connector_error():
    assert issubclass(ManifestChanged, ConnectorDenied)


async def test_approval_is_not_in_memory_when_saving_it_fails():
    class FailingStore:
        async def save(self, name, version, fingerprint, approved_by):
            raise OSError("database down")

        async def load(self):
            return {}

    registry = ManifestRegistry()
    manifest = m365_manifest()
    with pytest.raises(OSError):
        await registry.approve_and_save(manifest, "admin", FailingStore())

    assert registry.approvals() == {}
    with pytest.raises(ManifestNotApproved):
        registry.get(manifest.name, manifest.version)
