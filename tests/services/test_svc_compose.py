"""Builders and their refusals. Nothing here opens a network connection."""
from __future__ import annotations

import inspect
import logging
import sys
from dataclasses import replace
from pathlib import Path

import httpx
import pytest
from cryptography.fernet import Fernet
from pydantic import SecretStr
from retrieval import parse_doubles
from support import landlock

from aiplane.core.adapters import http as http_adapters
from aiplane.core.models import DocumentBlob, Identity
from aiplane.core.ports import Tool
from aiplane.retrieval import ParseLimitExceeded, ParseLimits, sandbox
from aiplane.retrieval.parsing import MarkdownParser
from aiplane.services import chat_api, compose, job_api, retrieval_api, worker
from aiplane.services.compose import Resources
from aiplane.services.settings import Settings, SettingsError

REPO = Path(__file__).resolve().parents[2]
SPEC_HEAD = """
principal_resolver: {adapter: http, base_url: "http://host.invalid/ai"}
document_source: {adapter: http, base_url: "http://host.invalid/ai"}
result_sink: {adapter: http, base_url: "http://host.invalid/ai"}
notification_sink: {adapter: http, base_url: "http://host.invalid/ai"}
"""


def write_spec(tmp_path, verifier: str):
    path = tmp_path / "ports.yaml"
    path.write_text(f"token_verifier: {verifier}\n{SPEC_HEAD}")
    return path


# ------------------------------------------------------------------ Resources

async def test_dev_stand_in_is_recorded_and_announced(caplog):
    res = Resources(Settings(mode="dev"))
    with caplog.at_level(logging.WARNING, logger="aiplane.services"):
        res.stand_in("redis")
    assert res.in_memory == ["redis"]
    assert "AIPLANE DEV MODE: redis is in memory; nothing is persisted or shared between processes" in caplog.text


def test_production_refuses_any_stand_in():
    with pytest.raises(SettingsError, match="production mode refuses an in-memory redis"):
        Resources(Settings()).stand_in("redis")


async def test_aclose_runs_closers_in_reverse_and_survives_a_failing_one(caplog):
    settings = Settings(mode="dev")
    res = Resources(settings)
    order: list[str] = []

    async def closer(name: str, fail: bool = False) -> None:
        order.append(name)
        if fail:
            raise RuntimeError("boom")

    res.on_close(lambda: closer("first"))
    res.on_close(lambda: closer("second", fail=True))
    res.on_close(lambda: closer("third"))
    with caplog.at_level(logging.WARNING, logger="aiplane.services"):
        await res.aclose()
    assert order == ["third", "second", "first"]
    assert "RuntimeError" in caplog.text


async def test_closes_on_error_releases_what_was_opened_and_reraises():
    res = Resources(Settings(mode="dev"))
    closed: list[str] = []

    async def close() -> None:
        closed.append("pool")

    res.on_close(close)
    with pytest.raises(SettingsError):
        async with compose.closes_on_error(res):
            raise SettingsError("bad config")
    assert closed == ["pool"]


# ------------------------------------------------------------------ production refuses stand-ins

async def test_every_builder_refuses_a_missing_dependency_in_production():
    res = Resources(Settings())
    with pytest.raises(SettingsError, match="postgres"):
        await compose.open_pg_pool(res)
    with pytest.raises(SettingsError, match="redis"):
        compose.open_redis(res)
    with pytest.raises(SettingsError, match="nats"):
        await compose.connect_bus(res)
    with pytest.raises(SettingsError, match="llm gateway"):
        compose.build_llm(res)
    with pytest.raises(SettingsError, match="realtime publisher"):
        compose.build_publisher(res)
    with pytest.raises(SettingsError, match="AIPLANE_TEMPORAL_ADDRESS"):
        await compose.connect_temporal(res)
    with pytest.raises(SettingsError, match="AIPLANE_CONFIG_PATH"):
        compose.load_platform_config(res)
    with pytest.raises(SettingsError, match="AIPLANE_HOST_PORTS_PATH"):
        await compose.load_host_port_spec(res, compose.build_secret_store(res))
    assert res.in_memory == []


@pytest.mark.parametrize("module", [retrieval_api, job_api, chat_api, worker])
async def test_empty_environment_fails_on_require_before_opening_anything(module):
    build = module.build_app if hasattr(module, "build_app") else (lambda s: module.build(s, "all"))
    with pytest.raises(SettingsError) as raised:
        await build(Settings())
    for field in module.REQUIRED:
        assert f"AIPLANE_{field.upper()}" in str(raised.value)


async def test_bridge_and_migrate_fail_on_require_too():
    from aiplane.services import bridge, migrate

    with pytest.raises(SettingsError, match="AIPLANE_NATS_URL"):
        await bridge.build(Settings())
    with pytest.raises(SettingsError, match="AIPLANE_PG_MIGRATE_URL.*AIPLANE_EMBEDDING_DIM"):
        await migrate.run(Settings(mode="dev"))  # a migration has no dev stand-in


async def test_production_refuses_the_memory_adapter_in_the_host_port_spec(tmp_path, dev_settings):
    spec = write_spec(tmp_path, "{adapter: memory, tokens: {}}")
    res = Resources(dev_settings(mode="production", host_ports_path=spec))
    with pytest.raises(SettingsError, match="host port token_verifier: the memory adapter"):
        await compose.build_host_ports(res, compose.build_secret_store(res))


async def test_production_refuses_a_memory_tool_provider(tmp_path, dev_settings):
    path = write_spec(tmp_path, '{adapter: http, base_url: "http://h.invalid"}')
    path.write_text(path.read_text() + "tool_provider: {adapter: memory}\n")
    res = Resources(dev_settings(mode="production", host_ports_path=path))
    with pytest.raises(SettingsError, match="host port tool_provider"):
        await compose.build_host_ports(res, compose.build_secret_store(res))


async def test_production_refuses_a_plain_string_auth_header_without_echoing_it(tmp_path, dev_settings):
    spec = write_spec(tmp_path, '{adapter: http, base_url: "http://h.invalid", auth_header: [Authorization, plain-token-value]}')
    res = Resources(dev_settings(mode="production", host_ports_path=spec))
    with pytest.raises(SettingsError, match=r"token_verifier\.auth_header") as raised:
        await compose.build_host_ports(res, compose.build_secret_store(res))
    assert "plain-token-value" not in str(raised.value)


@pytest.mark.parametrize("key", ["dsn", "password", "token", "api_key"])
async def test_production_refuses_a_plain_string_for_secret_keys(tmp_path, dev_settings, key):
    spec = write_spec(tmp_path, f'{{adapter: plugin, class: "x:Y", options: {{{key}: plain-value}}}}')
    res = Resources(dev_settings(mode="production", host_ports_path=spec))
    with pytest.raises(SettingsError, match=rf"options\.{key}") as raised:
        await compose.build_host_ports(res, compose.build_secret_store(res))
    assert "plain-value" not in str(raised.value)


@pytest.mark.parametrize(("spec", "path"), [
    ('{adapter: http, base_url: "https://svc-user:pw-leaky@host.invalid/ai"}', r"token_verifier\.base_url"),
    ('{adapter: http, base_url: "https://tok-leaky@host.invalid/ai"}', r"token_verifier\.base_url"),
    ('{adapter: http, base_url: "http://h.invalid", auth_header: "Authorization: Bearer pw-leaky"}', r"auth_header"),
    ('{adapter: http, base_url: "http://h.invalid", auth_header: [Authorization, 8675309]}', r"auth_header"),
    ('{adapter: plugin, class: "x:Y", options: {password: 8675309}}', r"options\.password"),
    ('{adapter: plugin, class: "x:Y", options: {api_key: [pw-leaky]}}', r"options\.api_key"),
    ('{adapter: plugin, class: "x:Y", options: {dsn: {value: pw-leaky}}}', r"options\.dsn"),
    ('{adapter: plugin, class: "x:Y", options: {endpoints: ["https://u:pw-leaky@h.invalid/x"]}}', r"endpoints\[0\]"),
])
async def test_production_refuses_credentials_the_old_check_missed(tmp_path, dev_settings, spec, path):
    res = Resources(dev_settings(mode="production", host_ports_path=write_spec(tmp_path, spec)))
    with pytest.raises(SettingsError, match=path) as raised:
        await compose.build_host_ports(res, compose.build_secret_store(res))
    assert "pw-leaky" not in str(raised.value) and "8675309" not in str(raised.value)


def test_secret_refs_urls_without_credentials_and_empty_secrets_are_not_flagged():
    spec = {"a": {"auth_header": ["Authorization", {"secret_ref": "x/y"}], "token": {"secret_ref": "t"}, "password": None,
                  "base_url": "https://host.invalid:8443/ai?x=1", "note": "see https://a.invalid/b"}}
    assert compose._plain_secret_at(spec, "ports") is None


async def test_an_unknown_adapter_is_a_settings_error_not_a_traceback(tmp_path, dev_settings):
    res = Resources(dev_settings(host_ports_path=write_spec(tmp_path, "{adapter: nonesuch}")))
    with pytest.raises(SettingsError, match="AIPLANE_HOST_PORTS_PATH: unknown adapter 'nonesuch'"):
        await compose.build_host_ports(res, compose.build_secret_store(res))


async def test_malformed_yaml_inputs_name_their_variable_and_do_not_echo_the_file(tmp_path, dev_settings):
    bad = tmp_path / "bad.yaml"
    bad.write_text("a: [pw-leaky\nb: 1\n")
    for field, load in (
        ("host_ports_path", lambda res: compose.load_host_port_spec(res, compose.build_secret_store(res))),
        ("config_path", compose.load_platform_config),
        ("rate_limits_path", lambda res: compose.build_limiter(res, None)),
    ):
        res = Resources(dev_settings(**{field: bad}))
        with pytest.raises(SettingsError, match=f"AIPLANE_{field.upper()} is not valid YAML at line") as raised:
            if inspect.isawaitable(result := load(res)):
                await result
        assert "pw-leaky" not in str(raised.value)


async def test_unreachable_nats_and_temporal_are_startup_errors_that_echo_nothing(dev_settings, monkeypatch):
    from nats.errors import NoServersError
    from temporalio.client import Client

    from aiplane.core.bus import NatsBus
    from aiplane.services.settings import StartupError

    async def no_nats(url):
        raise NoServersError("nats://u:pw-leaky@h: refused")

    async def no_temporal(*args, **kwargs):
        raise RuntimeError("Failed client connect: tls detail pw-leaky")

    monkeypatch.setattr(NatsBus, "connect", no_nats)
    monkeypatch.setattr(Client, "connect", no_temporal)
    with pytest.raises(StartupError, match="NATS at AIPLANE_NATS_URL \\(NoServersError\\)") as nats_error:
        await compose.connect_bus(Resources(dev_settings(nats_url=SecretStr("nats://u:pw-leaky@h"))))
    with pytest.raises(StartupError, match="Temporal at AIPLANE_TEMPORAL_ADDRESS") as temporal_error:
        await compose.connect_temporal(Resources(dev_settings()), lazy=False)
    assert "pw-leaky" not in str(nats_error.value) + str(temporal_error.value)


def test_production_refuses_the_file_secret_store(tmp_path):
    settings = Settings(secret_store="file", secret_file_path=tmp_path / "s.bin")
    with pytest.raises(SettingsError, match="AIPLANE_SECRET_STORE=file"):
        compose.build_secret_store(Resources(settings))


def test_dev_allows_the_file_secret_store(tmp_path, monkeypatch):
    from aiplane.connectors.secrets import EncryptedFileSecretStore

    monkeypatch.setenv("AIPLANE_SECRET_KEY", Fernet.generate_key().decode())
    settings = Settings(mode="dev", secret_store="file", secret_file_path=tmp_path / "s.bin")
    assert isinstance(compose.build_secret_store(Resources(settings)), EncryptedFileSecretStore)


@pytest.mark.parametrize("mode", ["production", "dev"])
async def test_unresolved_secret_ref_is_a_startup_error_naming_the_ref(tmp_path, dev_settings, monkeypatch, mode):
    monkeypatch.delenv("AIPLANE_SECRET_HOST_API_TOKEN", raising=False)
    spec = write_spec(tmp_path, '{adapter: http, base_url: "http://h.invalid", auth_header: [Authorization, {secret_ref: host-api/token}]}')
    res = Resources(dev_settings(mode=mode, host_ports_path=spec))
    with pytest.raises(SettingsError, match="secret_ref 'host-api/token' is not set"):
        await compose.build_host_ports(res, compose.build_secret_store(res))


# ------------------------------------------------------------------ secret resolution

async def test_secret_ref_becomes_the_http_header_and_never_reaches_a_log(tmp_path, dev_settings, monkeypatch, caplog):
    secret = "tok-Zq81-do-not-log"
    monkeypatch.setenv("AIPLANE_SECRET_HOST_API_TOKEN", secret)
    spec = write_spec(tmp_path, '{adapter: http, base_url: "http://host.invalid/ai/auth", auth_header: [Authorization, {secret_ref: host-api/token}]}')
    seen: list[httpx.Request] = []

    def respond(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json={"tenant_id": "t1", "user_id": "u1"})

    real_client = httpx.AsyncClient

    class MockedClient(real_client):
        def __init__(self, **kwargs):
            super().__init__(**{**kwargs, "transport": httpx.MockTransport(respond)})

    monkeypatch.setattr(http_adapters.httpx, "AsyncClient", MockedClient)
    res = Resources(dev_settings(mode="production", host_ports_path=spec))
    with caplog.at_level(logging.DEBUG):
        ports = await compose.build_host_ports(res, compose.build_secret_store(res))
        identity = await ports.token_verifier.verify("user-jwt")
        await res.aclose()
    assert identity == Identity(tenant_id="t1", user_id="u1")
    assert seen[0].headers["authorization"] == secret and seen[0].url.path == "/ai/auth/verify"
    assert secret not in caplog.text and secret not in repr(res.settings)


async def test_dev_announces_every_memory_port_and_converts_headers_to_tuples(dev_settings):
    res = Resources(dev_settings())
    spec = await compose.load_host_port_spec(res, compose.build_secret_store(res))
    assert set(spec) == {"token_verifier", "principal_resolver", "document_source", "result_sink", "notification_sink"}
    ports = await compose.build_host_ports(res, compose.build_secret_store(res))
    assert ports.token_verifier is not None
    assert res.in_memory == [f"host port {p}" for p in spec]


async def test_dev_without_a_spec_file_makes_every_port_memory(dev_settings):
    res = Resources(dev_settings(host_ports_path=None))
    ports = await compose.build_host_ports(res, compose.build_secret_store(res))
    assert len(res.in_memory) == 5
    with pytest.raises(PermissionError):
        await ports.token_verifier.verify("anything")


async def test_malformed_secret_ref_mapping_is_rejected(tmp_path, dev_settings):
    spec = write_spec(tmp_path, '{adapter: http, base_url: "http://h.invalid", auth_header: [A, {secret_ref: x, other: y}]}')
    res = Resources(dev_settings(host_ports_path=spec))
    with pytest.raises(SettingsError, match="exactly one non-empty string"):
        await compose.build_host_ports(res, compose.build_secret_store(res))


# ------------------------------------------------------------------ assemblies

async def test_dev_retrieval_uses_the_in_memory_store_and_announces_postgres(dev_settings):
    res = Resources(dev_settings())
    secrets = compose.build_secret_store(res)
    ports = await compose.build_host_ports(res, secrets)
    pool = await compose.open_pg_pool(res)
    service = compose.build_retrieval(res, compose.load_platform_config(res), compose.build_llm(res), pool, ports)
    assert pool is None and type(service._store).__name__ == "InMemoryChunkStore"
    assert any(name.startswith("postgres") for name in res.in_memory) and "llm gateway" in res.in_memory


async def test_reranker_is_built_only_when_configured(dev_settings):
    res = Resources(dev_settings(reranker_url="http://rerank.invalid/score"))
    ports = await compose.build_host_ports(res, compose.build_secret_store(res))
    service = compose.build_retrieval(res, compose.load_platform_config(res), compose.build_llm(res), None, ports)
    assert type(service._reranker).__name__ == "HttpReranker" and service._min_rerank_score == 0.2
    await res.aclose()


def test_rate_limits_file_configures_the_limiter(tmp_path, dev_settings):
    path = tmp_path / "rates.yaml"
    path.write_text("default_tpm: 1000\nper_tenant: {t1: 50}\n")
    limiter = compose.build_limiter(Resources(dev_settings(rate_limits_path=path)), None)
    assert limiter.config.tpm("t1", "m") == 50 and limiter.config.tpm("t2", "m") == 1000


async def test_connectors_are_off_without_a_manifest_dir_and_loaded_with_one(dev_settings, m365_manifests):
    res = Resources(dev_settings())
    secrets = compose.build_secret_store(res)
    assert await compose.build_connectors(res, secrets, None) is None
    res = Resources(dev_settings(connector_manifest_dir=m365_manifests))
    connectors = await compose.build_connectors(res, compose.build_secret_store(res), None)
    assert connectors is not None
    assert await connectors.tools.tools(Identity(tenant_id="t1", user_id="u1")) == []  # no connections yet
    await res.aclose()


class _HostTools:
    async def tools(self, identity: Identity) -> list[Tool]:
        return []


async def test_connectors_and_a_host_tool_provider_together_are_a_startup_error(dev_settings, m365_manifests):
    res = Resources(dev_settings(connector_manifest_dir=m365_manifests))
    secrets = compose.build_secret_store(res)
    ports = await compose.build_host_ports(res, secrets)
    connectors = await compose.build_connectors(res, secrets, None)
    args = (res, compose.load_platform_config(res), compose.build_llm(res), compose.build_limiter(res, None),
            compose.build_retrieval(res, compose.load_platform_config(res), compose.build_llm(res), None, ports))
    compose.build_agent_runtime(*args, ports, connectors, None, None)  # the default empty provider is "absent"
    with pytest.raises(SettingsError, match="both configured"):
        compose.build_agent_runtime(*args, replace(ports, tool_provider=_HostTools()), connectors, None, None)
    await res.aclose()


async def test_temporal_connects_lazily_so_start_order_does_not_matter(dev_settings):
    res = Resources(dev_settings(temporal_address="127.0.0.1:1"))
    client = await compose.connect_temporal(res)  # nothing listens on port 1
    assert client.namespace == "default" and "temporal" in res.checks


# ------------------------------------------------------------------ secret store selection

@pytest.fixture
def sdks_present(monkeypatch):
    monkeypatch.setattr(compose, "_sdk_installed", lambda module: True)


@pytest.mark.parametrize(("settings", "adapter"), [
    ({"secret_store": "azure_keyvault", "secret_store_azure_vault_url": "https://kv.vault.azure.net"}, "AzureKeyVaultSecretStore"),
    ({"secret_store": "aws_secrets_manager", "secret_store_aws_region": "eu-west-1"}, "AwsSecretsManagerSecretStore"),
    ({"secret_store": "vault", "secret_store_vault_address": "https://vault:8200", "secret_store_vault_token_file": Path("/t")},
     "HashicorpVaultSecretStore"),
    ({"secret_store": "vault", "secret_store_vault_address": "https://vault:8200", "secret_store_vault_kubernetes_role": "aiplane"},
     "HashicorpVaultSecretStore"),
])
def test_each_vault_store_is_selectable_in_production(sdks_present, settings, adapter):
    store = compose.build_secret_store(Resources(Settings(secret_store_prefix="prod-eu", **settings)))
    assert type(store).__name__ == adapter and store._prefix == "prod-eu"


@pytest.mark.parametrize(("settings", "missing"), [
    ({"secret_store": "azure_keyvault", "secret_store_azure_vault_url": "https://kv"}, "AIPLANE_SECRET_STORE_PREFIX"),
    ({"secret_store": "azure_keyvault"}, "AIPLANE_SECRET_STORE_AZURE_VAULT_URL"),
    ({"secret_store": "aws_secrets_manager"}, "AIPLANE_SECRET_STORE_AWS_REGION"),
    ({"secret_store": "vault"}, "AIPLANE_SECRET_STORE_VAULT_ADDRESS"),
    ({"secret_store": "vault", "secret_store_vault_address": "https://v"}, "AIPLANE_SECRET_STORE_VAULT_TOKEN_FILE"),
    ({"secret_store": "vault", "secret_store_vault_address": "https://v", "secret_store_vault_token_file": Path("/t"),
          "secret_store_vault_kubernetes_role": "r"}, "not both"),
])
def test_a_vault_store_names_what_is_missing(sdks_present, settings, missing):
    settings = {"secret_store_prefix": "prod", **settings} if missing != "AIPLANE_SECRET_STORE_PREFIX" else settings
    with pytest.raises(SettingsError, match=missing):
        compose.build_secret_store(Resources(Settings(**settings)))


def test_an_invalid_prefix_is_a_settings_error_not_a_value_error(sdks_present):
    settings = Settings(secret_store="azure_keyvault", secret_store_azure_vault_url="https://kv", secret_store_prefix="bad_prefix!")
    with pytest.raises(SettingsError, match="AIPLANE_SECRET_STORE_PREFIX is invalid"):
        compose.build_secret_store(Resources(settings))


def test_a_missing_sdk_names_the_extra_at_startup(monkeypatch):
    monkeypatch.setattr(compose, "_sdk_installed", lambda module: False)
    settings = Settings(secret_store="aws_secrets_manager", secret_store_aws_region="r", secret_store_prefix="prod")
    with pytest.raises(SettingsError, match="'vaults' extra.*boto3"):
        compose.build_secret_store(Resources(settings))


async def test_the_read_only_env_store_is_refused_when_a_manifest_needs_auth_code(dev_settings):
    res = Resources(dev_settings(connector_manifest_dir=REPO / "config" / "connectors"))
    with pytest.raises(SettingsError, match=r"google_workspace.*AIPLANE_SECRET_STORE=env is read-only") as raised:
        await compose.build_connectors(res, compose.build_secret_store(res), None)
    assert "m365" not in str(raised.value)  # obo stores nothing


async def test_a_writable_store_lets_auth_code_connectors_start(dev_settings, sdks_present):
    settings = dev_settings(
        connector_manifest_dir=REPO / "config" / "connectors", secret_store="aws_secrets_manager",
        secret_store_aws_region="eu-west-1", secret_store_prefix="dev",
    )
    res = Resources(settings)
    connectors = await compose.build_connectors(res, compose.build_secret_store(res), None)
    assert connectors is not None
    await res.aclose()


# ------------------------------------------------------------------ secrets stay out of logs, reprs and bodies

async def test_no_secret_value_appears_in_logs_reprs_or_health_bodies(dev_settings, caplog):
    from pydantic import SecretStr

    from aiplane.services import retrieval_api

    secrets = {"gateway_api_key": "gw-secret-1", "pg_migrate_url": SecretStr("postgresql://o:pw-owner@h/db"),
               "centrifugo_api_key": "cf-secret-2"}
    settings = dev_settings(
        gateway_url="http://gateway.invalid", gateway_api_key=SecretStr("gw-secret-1"),
        centrifugo_api_key=SecretStr("cf-secret-2"), pg_migrate_url=secrets["pg_migrate_url"],
    )
    with caplog.at_level(logging.DEBUG):
        app, res = await retrieval_api.build_app(settings)
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://svc") as client:
            bodies = [(await client.get("/healthz")).text, (await client.get("/readyz")).text]
        await res.aclose()
    everything = " ".join([caplog.text, repr(res), repr(settings), *bodies])
    for leaked in ("gw-secret-1", "cf-secret-2", "pw-owner"):
        assert leaked not in everything


async def test_a_publisher_url_without_its_key_is_a_startup_error_naming_the_key():
    settings = Settings(centrifugo_api_url="http://centrifugo.invalid")
    with pytest.raises(SettingsError, match="AIPLANE_CENTRIFUGO_API_KEY"):
        compose.build_publisher(Resources(settings))


@pytest.mark.skipif(
    landlock.skip_without(sys.platform == "linux" and sandbox._landlock_abi() == 0),
    reason="two parse slots require Landlock and this kernel has none",
)
async def test_the_composed_retrieval_service_parses_under_the_configured_limits(dev_settings):
    res = Resources(dev_settings(parse_timeout_s=1, parse_memory_mib=512, parse_slots=2))
    service = (await compose.build_genflow_deps(res)).ingestor._service
    assert service._parse_limits == ParseLimits(timeout_s=1, memory_bytes=512 * 1024**2, slots=2)
    blob = DocumentBlob(tenant_id="t", doc_id="d", filename="a.md", media_type="text/markdown", data=b"x")
    with pytest.raises(ParseLimitExceeded, match="limit of 1 s"):
        await service.parse_and_outline(blob, parse_doubles.STALLING[MarkdownParser]())
    await res.aclose()
