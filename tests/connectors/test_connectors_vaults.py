"""Vault SecretStore adapters against fakes that mimic the SDK surface they call.

The fakes enforce each vault's documented naming rules, so a ref that maps to an invalid name
fails the contract tests. Real-vault tests at the bottom skip unless their environment is set.
"""
from __future__ import annotations

import asyncio
import hashlib
import logging
import os
import re
import subprocess
import sys
import threading
import traceback
import uuid
from types import SimpleNamespace
from urllib.parse import parse_qs

import httpx
import hvac.exceptions as hvac_errors
import pytest
from azure.core.exceptions import (
    HttpResponseError,
    ResourceExistsError,
    ResourceNotFoundError,
)
from botocore.exceptions import ClientError, EndpointConnectionError
from connectors_helpers import IDENT, conn, google_manifest, public

from aiplane.connectors.contracts import (
    AuthorizationRequired,
    ConnectorDenied,
    ConnectorError,
    SecretStore,
)
from aiplane.connectors.egress import client_factory_for
from aiplane.connectors.oauth import TokenBroker
from aiplane.connectors.secrets import InMemorySecretStore
from aiplane.connectors.vaults import (
    AwsSecretsManagerSecretStore,
    AzureKeyVaultSecretStore,
    HashicorpVaultSecretStore,
)

VALUE = "VALUE-secret-abc-123"
SENSITIVE_REF = "s/tenant-sensitive-77/c1/client_secret"
USER_HASH = hashlib.sha256(b"user-1").hexdigest()


# ---------------------------------------------------------------- fakes

class FakeAzureClient:
    """azure.keyvault.secrets.aio.SecretClient: case-insensitive names, soft-deleted names stay reserved until purged."""

    NAME = re.compile(r"^[0-9a-zA-Z-]{1,127}$")

    def __init__(self, fail: Exception | None = None, *, purge_protection: bool = False):
        self.live: dict[str, str] = {}
        self.deleted: dict[str, str] = {}
        self.fail = fail
        self.purge_protection = purge_protection

    def _key(self, name: str) -> str:
        if self.fail:
            raise self.fail
        if not self.NAME.match(name):
            raise HttpResponseError("invalid secret name")
        return name.lower()

    async def get_secret(self, name, version=None, **kwargs):
        key = self._key(name)
        if key not in self.live:
            raise ResourceNotFoundError("not found")
        return SimpleNamespace(value=self.live[key])

    async def set_secret(self, name, value, **kwargs):
        key = self._key(name)
        if key in self.deleted:
            raise ResourceExistsError("name is in a deleted state")
        self.live[key] = value
        return SimpleNamespace(value=value)

    async def delete_secret(self, name, **kwargs):
        key = self._key(name)
        if key not in self.live:
            raise ResourceNotFoundError("not found")
        self.deleted[key] = self.live.pop(key)

    async def purge_deleted_secret(self, name, **kwargs):
        key = self._key(name)
        if self.purge_protection:
            raise HttpResponseError("purge is not allowed while purge protection is enabled")
        if key not in self.deleted:
            raise ResourceNotFoundError("not found")
        del self.deleted[key]

    async def recover_deleted_secret(self, name, **kwargs):
        key = self._key(name)
        if key not in self.deleted:
            raise ResourceNotFoundError("not found")
        self.live[key] = self.deleted.pop(key)


def aws_error(code: str, operation: str = "Op") -> ClientError:
    return ClientError({"Error": {"Code": code, "Message": f"body mentions {VALUE} {SENSITIVE_REF}"}}, operation)


class FakeAwsClient:
    """boto3 'secretsmanager' client: keyword-only calls, 512-character names, the hyphen-plus-six rule."""

    NAME = re.compile(r"^[A-Za-z0-9/_+=.@-]{1,512}$")

    def __init__(self, fail: Exception | None = None):
        self.secrets: dict[str, str] = {}
        self.fail = fail
        self.calls: list[tuple[str, dict]] = []
        self.create_race = False

    def _check(self, op: str, kwargs: dict, name: str) -> None:
        self.calls.append((op, kwargs))
        if self.fail:
            raise self.fail
        if not self.NAME.match(name) or re.search(r"-.{6}$", name):
            raise aws_error("InvalidParameterException", op)

    def get_secret_value(self, *, SecretId):
        self._check("get_secret_value", {"SecretId": SecretId}, SecretId)
        if SecretId not in self.secrets:
            raise aws_error("ResourceNotFoundException", "GetSecretValue")
        return {"Name": SecretId, "SecretString": self.secrets[SecretId]}

    def put_secret_value(self, *, SecretId, SecretString):
        self._check("put_secret_value", {"SecretId": SecretId}, SecretId)
        if SecretId not in self.secrets:
            raise aws_error("ResourceNotFoundException", "PutSecretValue")
        self.secrets[SecretId] = SecretString
        return {}

    def create_secret(self, *, Name, SecretString):
        self._check("create_secret", {"Name": Name}, Name)
        if Name in self.secrets or self.create_race:
            if self.create_race:
                self.secrets[Name] = "written-by-someone-else"
                self.create_race = False
            raise aws_error("ResourceExistsException", "CreateSecret")
        self.secrets[Name] = SecretString
        return {}

    def delete_secret(self, *, SecretId, ForceDeleteWithoutRecovery):
        self._check("delete_secret", {"SecretId": SecretId, "Force": ForceDeleteWithoutRecovery}, SecretId)
        assert ForceDeleteWithoutRecovery is True
        self.secrets.pop(SecretId, None)
        return {}


class FakeKvV2:
    PATH = re.compile(r"^[A-Za-z0-9_-]+(/[A-Za-z0-9_-]+)*$")

    def __init__(self, mount: str, fail: Exception | None = None):
        self.mount, self.fail = mount, fail
        self.data: dict[str, dict] = {}
        self.forbidden_once = False

    def _check(self, path: str, mount_point: str) -> None:
        if self.fail:
            raise self.fail
        if self.forbidden_once:
            self.forbidden_once = False
            raise hvac_errors.Forbidden("permission denied")
        assert mount_point == self.mount and self.PATH.match(path), (mount_point, path)

    def read_secret_version(self, path, version=None, mount_point="secret", raise_on_deleted_version=None):
        self._check(path, mount_point)
        if path not in self.data:
            raise hvac_errors.InvalidPath()
        return {"data": {"data": dict(self.data[path]), "metadata": {"version": 1}}}

    def create_or_update_secret(self, path, secret, cas=None, mount_point="secret"):
        self._check(path, mount_point)
        self.data[path] = dict(secret)
        return {"data": {"version": 1}}

    def delete_metadata_and_all_versions(self, path, mount_point="secret"):
        self._check(path, mount_point)
        self.data.pop(path, None)


class FakeHvacClient:
    def __init__(self, mount: str = "secret", fail: Exception | None = None):
        self.kv = FakeKvV2(mount, fail)
        self.secrets = SimpleNamespace(kv=SimpleNamespace(v2=self.kv))
        self.token: str | None = None
        self.logins: list[dict] = []
        self.auth = SimpleNamespace(kubernetes=SimpleNamespace(login=self._login))

    def _login(self, role, jwt, use_token=True, mount_point="kubernetes"):
        self.logins.append({"role": role, "jwt": jwt, "mount_point": mount_point})
        self.token = "k8s-issued-token"


def azure_store(fail=None):
    return AzureKeyVaultSecretStore("https://v.vault.azure.net", client=FakeAzureClient(fail))


def aws_store(fail=None):
    return AwsSecretsManagerSecretStore("eu-west-1", client=FakeAwsClient(fail))


def vault_store(fail=None):
    return HashicorpVaultSecretStore("https://vault.example.com", mount="kv", client=FakeHvacClient("kv", fail))


FAILURES = {
    "azure_keyvault": lambda: azure_store(HttpResponseError(f"403 body {VALUE} {SENSITIVE_REF}")),
    "aws_secrets_manager": lambda: aws_store(aws_error("AccessDeniedException")),
    "hashicorp_vault": lambda: vault_store(hvac_errors.VaultDown(f"sealed {VALUE} {SENSITIVE_REF}")),
}


@pytest.fixture(params=["memory", "azure", "aws", "vault"])
def store(request) -> SecretStore:
    return {"memory": InMemorySecretStore, "azure": azure_store, "aws": aws_store, "vault": vault_store}[request.param]()


# ---------------------------------------------------------------- contract, run against every store

REFS = [
    "s/c1/client_secret",
    f"s/c1/users/{USER_HASH}/refresh",
    "s/c1/pending/Zk-_9aBcDeFgHiJkLmNoPq-abcdef",  # urlsafe nonce ending in hyphen plus six characters
    "s/" + "c" * 2000,
    "tenant/ünï/c ode+=@",
]


async def test_satisfies_the_port(store):
    assert isinstance(store, SecretStore)


async def test_get_missing_is_none(store):
    assert await store.get("s/c1/nothing") is None


@pytest.mark.parametrize("ref", REFS)
async def test_put_then_get_roundtrip(store, ref):
    await store.put(ref, VALUE)
    assert await store.get(ref) == VALUE


async def test_put_overwrites(store):
    await store.put("s/c1/k", "one")
    await store.put("s/c1/k", "two")
    assert await store.get("s/c1/k") == "two"


async def test_delete_removes_and_missing_delete_is_quiet(store):
    await store.put("s/c1/k", VALUE)
    await store.delete("s/c1/k")
    assert await store.get("s/c1/k") is None
    await store.delete("s/c1/k")
    await store.delete("s/c1/never-existed")


async def test_put_after_delete_reuses_the_name(store):
    await store.put("s/c1/k", "one")
    await store.delete("s/c1/k")
    await store.put("s/c1/k", "two")
    assert await store.get("s/c1/k") == "two"


async def test_refs_that_differ_only_by_case_or_prefix_do_not_collide(store):
    await store.put("s/C1/k", "upper")
    await store.put("s/c1/k", "lower")
    await store.put("s/c1/k/", "slash")
    assert [await store.get(r) for r in ("s/C1/k", "s/c1/k", "s/c1/k/")] == ["upper", "lower", "slash"]


async def test_delete_only_touches_its_own_ref(store):
    await store.put("s/c1/a", "a")
    await store.put("s/c1/b", "b")
    await store.delete("s/c1/a")
    assert await store.get("s/c1/b") == "b"


# ---------------------------------------------------------------- naming

def test_names_are_deterministic_and_within_each_vaults_limits():
    ref = "s/" + "x" * 5000
    azure, aws, vault = azure_store(), aws_store(), vault_store()
    for first, second in ((azure._name(ref), azure._name(ref)), (aws._name(ref), aws._name(ref)), (vault._path(ref), vault._path(ref))):
        assert first == second
    assert FakeAzureClient.NAME.match(azure._name(ref)) and len(azure._name(ref)) <= 127
    assert FakeAwsClient.NAME.match(aws._name(ref)) and len(aws._name(ref)) <= 512
    assert FakeKvV2.PATH.match(vault._path(ref))
    assert azure._name(ref) != azure._name(ref + "y")


def test_prefix_is_validated_not_repaired():
    with pytest.raises(ValueError):
        AzureKeyVaultSecretStore("https://v", prefix="bad/prefix")
    with pytest.raises(ValueError):
        AwsSecretsManagerSecretStore("eu-west-1", prefix="trailing/")
    with pytest.raises(ValueError):
        HashicorpVaultSecretStore("https://v", prefix="a b", token_file="/t")
    with pytest.raises(ValueError):
        AzureKeyVaultSecretStore("https://v", prefix="x" * 51)


def test_names_do_not_reveal_the_ref():
    ref = SENSITIVE_REF
    for name in (azure_store()._name(ref), aws_store()._name(ref), vault_store()._path(ref)):
        assert "tenant-sensitive" not in name and "client_secret" not in name


# ---------------------------------------------------------------- adapter specifics

async def test_azure_delete_purges_so_the_name_is_free():
    client = FakeAzureClient()
    s = AzureKeyVaultSecretStore("https://v", client=client)
    await s.put("s/c1/k", "one")
    await s.delete("s/c1/k")
    assert not client.live and not client.deleted


async def test_azure_purge_protection_delete_succeeds_and_the_secret_is_unreadable():
    client = FakeAzureClient(purge_protection=True)
    s = AzureKeyVaultSecretStore("https://v", client=client)
    await s.put("s/c1/k", "one")
    await s.delete("s/c1/k")
    assert await s.get("s/c1/k") is None
    assert client.deleted


async def test_azure_purge_protection_put_after_delete_recovers_the_name_then_sets():
    client = FakeAzureClient(purge_protection=True)
    s = AzureKeyVaultSecretStore("https://v", client=client)
    await s.put("s/c1/k", "one")
    await s.delete("s/c1/k")
    await s.put("s/c1/k", "two")
    assert await s.get("s/c1/k") == "two"
    assert not client.deleted


async def test_azure_put_conflict_that_recovery_cannot_resolve_is_a_connector_error():
    class NoRecover(FakeAzureClient):
        async def recover_deleted_secret(self, name, **kwargs):
            raise HttpResponseError("forbidden")

    s = AzureKeyVaultSecretStore("https://v", client=NoRecover(purge_protection=True))
    await s.put("s/c1/k", "one")
    await s.delete("s/c1/k")
    with pytest.raises(ConnectorError, match=r"^secret store put failed \(azure_keyvault\)$"):
        await s.put("s/c1/k", "two")


async def test_azure_delete_fails_when_the_soft_delete_itself_is_refused():
    class NoDelete(FakeAzureClient):
        async def delete_secret(self, name, **kwargs):
            raise HttpResponseError("forbidden")

    s = AzureKeyVaultSecretStore("https://v", client=NoDelete())
    with pytest.raises(ConnectorError, match=r"^secret store delete failed \(azure_keyvault\)$"):
        await s.delete("s/c1/k")


async def test_aws_put_creates_when_missing_and_retries_after_a_create_race():
    client = FakeAwsClient()
    s = AwsSecretsManagerSecretStore("eu-west-1", client=client)
    await s.put("s/c1/k", "one")
    assert [op for op, _ in client.calls] == ["put_secret_value", "create_secret"]
    client.create_race = True
    await s.put("s/c1/other", "mine")
    assert await s.get("s/c1/other") == "mine"


async def test_aws_delete_skips_the_recovery_window_and_runs_off_the_event_loop():
    loop_thread = threading.get_ident()
    seen: list[int] = []

    class Spy(FakeAwsClient):
        def get_secret_value(self, *, SecretId):
            seen.append(threading.get_ident())
            return super().get_secret_value(SecretId=SecretId)

    client = Spy()
    s = AwsSecretsManagerSecretStore("eu-west-1", client=client)
    await s.put("s/c1/k", "v")
    await s.get("s/c1/k")
    await s.delete("s/c1/k")
    assert seen and seen[0] != loop_thread
    assert client.calls[-1][1]["Force"] is True


async def test_aws_builds_the_boto3_client_off_the_event_loop(monkeypatch):
    loop_thread = threading.get_ident()
    built: list[int] = []

    def build(service, **kwargs):
        built.append(threading.get_ident())
        return FakeAwsClient()

    monkeypatch.setattr("boto3.client", build)
    s = AwsSecretsManagerSecretStore("eu-west-1")
    await s.put("s/c1/k", "v")
    assert await s.get("s/c1/k") == "v"
    assert len(built) == 1 and built[0] != loop_thread


async def test_aws_get_reaches_the_client_with_the_hashed_name():
    client = FakeAwsClient()
    s = AwsSecretsManagerSecretStore("eu-west-1", prefix="platform/prod", client=client)
    await s.put("s/c1/k", "v")
    assert next(iter(client.secrets)) == f"platform/prod/{hashlib.sha256(b's/c1/k').hexdigest()}"


@pytest.fixture
def hvac_factory(monkeypatch):
    clients: list[FakeHvacClient] = []

    def build(url=None, **kwargs):
        clients.append(FakeHvacClient())
        return clients[-1]

    monkeypatch.setattr("hvac.Client", build)
    return clients


async def test_vault_reads_token_from_file_and_reloads_it_after_a_403(tmp_path, hvac_factory):
    token_file = tmp_path / "token"
    token_file.write_text("old-token\n")
    s = HashicorpVaultSecretStore("https://vault.example.com", mount="secret", token_file=token_file)
    await s.put("s/c1/k", VALUE)
    assert hvac_factory[0].token == "old-token"
    token_file.write_text("rotated-token\n")
    hvac_factory[0].kv.forbidden_once = True
    assert await s.get("s/c1/k") == VALUE
    assert hvac_factory[0].token == "rotated-token"


async def test_vault_kubernetes_login_uses_role_and_service_account_jwt(tmp_path, hvac_factory):
    jwt = tmp_path / "jwt"
    jwt.write_text("service.account.jwt\n")
    s = HashicorpVaultSecretStore(
        "https://vault.example.com", kubernetes_role="aiplane", kubernetes_mount="k8s-prod", jwt_file=jwt
    )
    await s.put("s/c1/k", VALUE)
    assert hvac_factory[0].logins == [{"role": "aiplane", "jwt": "service.account.jwt", "mount_point": "k8s-prod"}]
    await s.get("s/c1/k")
    assert len(hvac_factory[0].logins) == 1


async def test_vault_persistent_403_is_a_connector_error_after_one_retry(tmp_path, hvac_factory):
    token_file = tmp_path / "token"
    token_file.write_text("t")
    s = HashicorpVaultSecretStore("https://vault.example.com", token_file=token_file)
    await s.put("s/c1/k", VALUE)
    hvac_factory[0].kv.fail = hvac_errors.Forbidden(f"denied {VALUE}")
    with pytest.raises(ConnectorError, match=r"^secret store get failed \(hashicorp_vault\)$"):
        await s.get("s/c1/k")


def test_vault_needs_exactly_one_authentication_method(tmp_path):
    with pytest.raises(ValueError):
        HashicorpVaultSecretStore("https://v")
    with pytest.raises(ValueError):
        HashicorpVaultSecretStore("https://v", token_file=tmp_path / "t", kubernetes_role="r")


async def test_vault_unreadable_token_file_is_a_connector_error(tmp_path):
    s = HashicorpVaultSecretStore("https://vault.example.com", token_file=tmp_path / "missing")
    with pytest.raises(ConnectorError, match=r"^secret store get failed \(hashicorp_vault\)$"):
        await s.get("s/c1/k")


# ---------------------------------------------------------------- failures never leak

@pytest.mark.parametrize("kind", FAILURES)
@pytest.mark.parametrize("operation", ["get", "put", "delete"])
async def test_failure_names_operation_and_vault_only(kind, operation, caplog):
    caplog.set_level(logging.DEBUG)
    s = FAILURES[kind]()
    call = {"get": lambda: s.get(SENSITIVE_REF), "put": lambda: s.put(SENSITIVE_REF, VALUE), "delete": lambda: s.delete(SENSITIVE_REF)}
    with pytest.raises(ConnectorError) as ei:
        await call[operation]()
    exc = ei.value
    assert str(exc) == f"secret store {operation} failed ({kind})"
    assert exc.__cause__ is None and exc.__suppress_context__
    blob = "".join(traceback.format_exception(exc)) + repr(exc) + caplog.text + repr(s)
    for leaked in (VALUE, "tenant-sensitive", "client_secret", hashlib.sha256(SENSITIVE_REF.encode()).hexdigest()):
        assert leaked not in blob


async def test_aws_network_failure_is_a_connector_error():
    s = aws_store(EndpointConnectionError(endpoint_url=f"https://x/{VALUE}"))
    with pytest.raises(ConnectorError, match=r"^secret store get failed \(aws_secrets_manager\)$"):
        await s.get("s/c1/k")


# ---------------------------------------------------------------- the SDKs are optional

def test_package_imports_without_any_sdk_installed():
    code = (
        "import sys\n"
        "for m in ('azure', 'boto3', 'botocore', 'hvac', 'requests'): sys.modules[m] = None\n"
        "import aiplane.connectors.vaults as v\n"
        "v.AzureKeyVaultSecretStore('https://v'); v.AwsSecretsManagerSecretStore('r')\n"
        "v.HashicorpVaultSecretStore('https://v', token_file='/t')\n"
    )
    done = subprocess.run([sys.executable, "-I", "-c", code], check=False, capture_output=True, text=True)
    assert done.returncode == 0, done.stderr


# ---------------------------------------------------------------- token broker end to end

@pytest.mark.parametrize("purge_protection", [False, True])
async def test_auth_code_flow_end_to_end_on_a_vault_adapter(purge_protection):
    posts: list[dict[str, str]] = []

    def idp(request: httpx.Request) -> httpx.Response:
        form = {k: v[0] for k, v in parse_qs(request.content.decode()).items()}
        posts.append(form)
        body = {"access_token": f"AT-{len(posts)}", "expires_in": 3600}
        if form["grant_type"] == "authorization_code":
            body["refresh_token"] = "REFRESH-from-idp"
        return httpx.Response(200, json=body)

    client = FakeAzureClient(purge_protection=purge_protection)
    store = AzureKeyVaultSecretStore("https://v", client=client)
    await store.put("s/c1/client_id", "app-id")
    await store.put("s/c1/client_secret", "app-secret")
    manifest, connection = google_manifest(), conn(google_manifest())
    broker = TokenBroker(store, client_factory_for(httpx.MockTransport(idp), public))

    with pytest.raises(AuthorizationRequired) as ei:
        await broker.access_token(manifest, connection, IDENT)
    state = parse_qs(ei.value.authorize_url.split("?", 1)[1])["state"][0]
    pending_before = len(client.live)

    await broker.complete_authorization(manifest, connection, state, "CODE-1", user_id="u1")
    assert len(client.live) == pending_before  # pending record removed, refresh token added
    assert await store.get(f"s/c1/users/{hashlib.sha256(b'u1').hexdigest()}/refresh") == "REFRESH-from-idp"
    assert bool(client.deleted) is purge_protection  # soft-deleted pending record stays reserved

    assert await broker.access_token(manifest, connection, IDENT) == "AT-2"
    assert posts[1]["grant_type"] == "refresh_token" and posts[1]["refresh_token"] == "REFRESH-from-idp"
    with pytest.raises(ConnectorDenied):  # replaying the state fails: the pending record is gone
        await broker.complete_authorization(manifest, connection, state, "CODE-1", user_id="u1")


# ---------------------------------------------------------------- real vaults (skip unless configured)

def _roundtrip(make):
    async def run():
        s = make()
        ref = f"aiplane-test/{uuid.uuid4()}/client_secret"
        try:
            assert await s.get(ref) is None
            await s.put(ref, "one")
            await s.put(ref, "two")
            assert await s.get(ref) == "two"
            await s.delete(ref)
            assert await s.get(ref) is None
            await s.delete(ref)
            await s.put(ref, "three")
            assert await s.get(ref) == "three"
        finally:
            await s.delete(ref)

    asyncio.run(run())


@pytest.mark.integration
@pytest.mark.skipif(not os.environ.get("AIPLANE_TEST_AZURE_KEYVAULT_URL"), reason="AIPLANE_TEST_AZURE_KEYVAULT_URL not set")
def test_azure_key_vault_for_real():
    _roundtrip(lambda: AzureKeyVaultSecretStore(os.environ["AIPLANE_TEST_AZURE_KEYVAULT_URL"], prefix="aiplane-test"))


@pytest.mark.integration
@pytest.mark.skipif(not os.environ.get("AIPLANE_TEST_AWS_REGION"), reason="AIPLANE_TEST_AWS_REGION not set")
def test_aws_secrets_manager_for_real():
    _roundtrip(lambda: AwsSecretsManagerSecretStore(os.environ["AIPLANE_TEST_AWS_REGION"], prefix="aiplane-test"))


@pytest.mark.integration
@pytest.mark.skipif(
    not (os.environ.get("AIPLANE_TEST_VAULT_ADDR") and os.environ.get("AIPLANE_TEST_VAULT_TOKEN_FILE")),
    reason="AIPLANE_TEST_VAULT_ADDR and AIPLANE_TEST_VAULT_TOKEN_FILE not set",
)
def test_hashicorp_vault_for_real():
    _roundtrip(lambda: HashicorpVaultSecretStore(
        os.environ["AIPLANE_TEST_VAULT_ADDR"],
        mount=os.environ.get("AIPLANE_TEST_VAULT_MOUNT", "secret"),
        prefix="aiplane-test",
        token_file=os.environ["AIPLANE_TEST_VAULT_TOKEN_FILE"],
    ))
