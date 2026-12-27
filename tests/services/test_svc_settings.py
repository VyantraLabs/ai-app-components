from __future__ import annotations

from pathlib import Path

import pytest
from pydantic import SecretStr

from aiplane.services import (
    bridge,
    chat_api,
    compose,
    job_api,
    migrate,
    retrieval_api,
    worker,
)
from aiplane.services.settings import Settings, SettingsError, load_settings


def test_every_env_var_maps_to_its_field():
    env = {
        "AIPLANE_MODE": "dev", "AIPLANE_LOG_LEVEL": "DEBUG", "AIPLANE_HTTP_PORT": "9000",
        "AIPLANE_HEALTH_PORT": "9001", "AIPLANE_CONFIG_PATH": "/etc/aiplane/config.yaml",
        "AIPLANE_HOST_PORTS_PATH": "/etc/aiplane/ports.yaml", "AIPLANE_RATE_LIMITS_PATH": "/etc/aiplane/rates.yaml",
        "AIPLANE_CONNECTOR_MANIFEST_DIR": "/etc/aiplane/connectors", "AIPLANE_CONNECTOR_APPROVAL_TTL_S": "5", "AIPLANE_SECRET_STORE": "vault",
        "AIPLANE_CONNECTOR_MCP_CHECK_INTERVAL_S": "90",
        "AIPLANE_SECRET_FILE_PATH": "/var/secrets.bin", "AIPLANE_SECRET_STORE_PREFIX": "prod-eu",
        "AIPLANE_SECRET_STORE_AZURE_VAULT_URL": "https://kv", "AIPLANE_SECRET_STORE_AWS_REGION": "eu-west-1",
        "AIPLANE_SECRET_STORE_VAULT_ADDRESS": "https://vault:8200", "AIPLANE_SECRET_STORE_VAULT_TOKEN_FILE": "/vt",
        "AIPLANE_SECRET_STORE_VAULT_KUBERNETES_ROLE": "aiplane", "AIPLANE_PG_URL": "postgresql://a", "AIPLANE_PG_POOL_MAX": "3",
        "AIPLANE_PG_MIGRATE_URL": "postgresql://b", "AIPLANE_EMBEDDING_DIM": "1536",
        "AIPLANE_REDIS_URL": "redis://c", "AIPLANE_TEMPORAL_ADDRESS": "temporal:7233",
        "AIPLANE_TEMPORAL_NAMESPACE": "prod", "AIPLANE_TEMPORAL_TLS_CERT_PATH": "/tls/cert",
        "AIPLANE_TEMPORAL_TLS_KEY_PATH": "/tls/key", "AIPLANE_NATS_URL": "nats://d",
        "AIPLANE_GATEWAY_URL": "http://gateway", "AIPLANE_GATEWAY_API_KEY": "gw-key",
        "AIPLANE_GATEWAY_TIMEOUT_S": "12.5", "AIPLANE_RERANKER_URL": "http://rerank", "AIPLANE_MIN_RERANK_SCORE": "0.4",
        "AIPLANE_CENTRIFUGO_API_URL": "http://centrifugo", "AIPLANE_CENTRIFUGO_API_KEY": "cf-key",
        "AIPLANE_WORKER_MAX_CONCURRENT_ACTIVITIES": "16", "AIPLANE_WORKER_GRACEFUL_SHUTDOWN_INTERACTIVE_S": "60",
        "AIPLANE_WORKER_GRACEFUL_SHUTDOWN_BULK_S": "61", "AIPLANE_WORKER_GRACEFUL_SHUTDOWN_INGEST_S": "62",
        "AIPLANE_SOURCE_ADMIN_ROLES": "kb-owner,source-admin",
    }
    s = load_settings(env)
    assert (s.mode, s.log_level, s.http_port, s.health_port) == ("dev", "DEBUG", 9000, 9001)
    assert s.connector_approval_ttl_s == 5.0 and s.connector_mcp_check_interval_s == 90.0
    assert s.source_admin_roles == "kb-owner,source-admin" and Settings().source_admin_roles == ""
    assert s.config_path == Path("/etc/aiplane/config.yaml") and s.connector_manifest_dir == Path("/etc/aiplane/connectors")
    assert (s.secret_store, s.pg_pool_max, s.embedding_dim) == ("vault", 3, 1536)
    assert (s.secret_store_prefix, s.secret_store_azure_vault_url, s.secret_store_aws_region) == ("prod-eu", "https://kv", "eu-west-1")
    assert (s.secret_store_vault_address, s.secret_store_vault_token_file, s.secret_store_vault_kubernetes_role) == (
        "https://vault:8200", Path("/vt"), "aiplane")
    assert s.temporal_address == "temporal:7233" and s.temporal_namespace == "prod"
    assert s.temporal_tls_key_path == Path("/tls/key")
    assert (s.gateway_url, s.gateway_timeout_s, s.reranker_url) == ("http://gateway", 12.5, "http://rerank")
    assert s.worker_max_concurrent_activities == 16 and s.min_rerank_score == 0.4 and Settings().min_rerank_score == 0.2
    assert (s.worker_graceful_shutdown_interactive_s, s.worker_graceful_shutdown_bulk_s,
            s.worker_graceful_shutdown_ingest_s) == (60, 61, 62)
    assert s.pg_url.get_secret_value() == "postgresql://a"
    assert s.nats_url.get_secret_value() == "nats://d" and s.gateway_api_key.get_secret_value() == "gw-key"
    assert s.centrifugo_api_key.get_secret_value() == "cf-key" and s.redis_url.get_secret_value() == "redis://c"
    assert s.pg_migrate_url.get_secret_value() == "postgresql://b"


def test_defaults_and_ignored_variables():
    s = load_settings({"AIPLANE_SOMETHING_NEW": "x", "AIPLANE_PG_URL": ""})
    assert s == Settings()
    assert (s.mode, s.http_port, s.health_port, s.pg_pool_max) == ("production", 8080, 8081, 10)
    assert (s.temporal_namespace, s.gateway_timeout_s, s.secret_store, s.pg_url) == ("default", 60.0, "env", None)
    assert (s.worker_graceful_shutdown_interactive_s, s.worker_graceful_shutdown_bulk_s,
            s.worker_graceful_shutdown_ingest_s) == (100, 570, 570)
    assert s.connector_approval_ttl_s == 60.0 and s.connector_mcp_check_interval_s == 3600.0
    assert (s.connector_intent_alert_after_s, s.connector_audit_sweep_interval_s, s.connector_outcome_spool_dir) == (900.0, 60.0, None)
    assert (s.parse_timeout_s, s.parse_memory_mib, s.parse_slots) == (180, 3072, 1)


def test_parse_limits_come_from_the_environment():
    s = load_settings({"AIPLANE_PARSE_TIMEOUT_S": "1.5", "AIPLANE_PARSE_MEMORY_MIB": "2048", "AIPLANE_PARSE_SLOTS": "2"})
    assert (s.parse_timeout_s, s.parse_memory_mib, s.parse_slots) == (1.5, 2048, 2)


def test_source_sync_concurrency_defaults_to_four_and_comes_from_the_environment():
    assert load_settings({}).source_sync_concurrency == 4
    assert load_settings({"AIPLANE_SOURCE_SYNC_CONCURRENCY": "9"}).source_sync_concurrency == 9


@pytest.mark.parametrize("name", [
    "AIPLANE_PARSE_TIMEOUT_S", "AIPLANE_PARSE_MEMORY_MIB", "AIPLANE_PARSE_SLOTS", "AIPLANE_SOURCE_SYNC_CONCURRENCY",
])
@pytest.mark.parametrize("value", ["0", "-1", "nan", "inf"])
def test_parse_limits_must_be_positive(name, value):
    with pytest.raises(SettingsError, match=name):
        load_settings({name: value})


@pytest.mark.parametrize("value", ["0", "-1", "nan", "inf"])
def test_the_mcp_check_cannot_be_switched_off(value):
    with pytest.raises(SettingsError, match="AIPLANE_CONNECTOR_MCP_CHECK_INTERVAL_S must be a number above 0"):
        load_settings({"AIPLANE_CONNECTOR_MCP_CHECK_INTERVAL_S": value})


@pytest.mark.parametrize(
    ("env", "value"),
    [("AIPLANE_HTTP_PORT", "s3cret-eight"), ("AIPLANE_MODE", "s3cret-staging"),
     ("AIPLANE_GATEWAY_TIMEOUT_S", "s3cret-slow"), ("AIPLANE_SECRET_STORE", "s3cret-vault")],
)
def test_malformed_value_names_the_variable_not_the_value(env, value):
    with pytest.raises(SettingsError) as raised:
        load_settings({env: value})
    assert env in str(raised.value) and value not in str(raised.value)


def test_tls_paths_come_as_a_pair():
    with pytest.raises(SettingsError, match="AIPLANE_TEMPORAL_TLS_CERT_PATH.*AIPLANE_TEMPORAL_TLS_KEY_PATH"):
        load_settings({"AIPLANE_TEMPORAL_TLS_CERT_PATH": "/tls/cert"})


def test_require_lists_every_missing_variable_at_once():
    with pytest.raises(SettingsError) as raised:
        load_settings({"AIPLANE_GATEWAY_URL": "http://g"}).require(*worker.REQUIRED)
    message = str(raised.value)
    for missing in ("AIPLANE_CONFIG_PATH", "AIPLANE_HOST_PORTS_PATH", "AIPLANE_PG_URL", "AIPLANE_REDIS_URL",
                    "AIPLANE_TEMPORAL_ADDRESS", "AIPLANE_NATS_URL"):
        assert missing in message
    assert "AIPLANE_GATEWAY_URL" not in message


@pytest.mark.parametrize("module", [retrieval_api, job_api, chat_api, worker, bridge, migrate])
def test_required_names_are_real_settings_fields(module):
    assert set(module.REQUIRED) <= set(Settings.model_fields)


def test_secrets_stay_out_of_repr_dumps_and_errors():
    env = {"AIPLANE_PG_URL": "postgresql://u:pw-pg@h/db", "AIPLANE_REDIS_URL": "redis://:pw-redis@h",
           "AIPLANE_NATS_URL": "nats://u:pw-nats@h", "AIPLANE_GATEWAY_API_KEY": "pw-gateway",
           "AIPLANE_CENTRIFUGO_API_KEY": "pw-cf", "AIPLANE_PG_MIGRATE_URL": "postgresql://o:pw-owner@h/db"}
    s = load_settings(env)
    rendered = " ".join([repr(s), str(s), s.model_dump_json(), str(s.model_dump())])
    assert "pw-" not in rendered
    with pytest.raises(SettingsError) as raised:
        s.require("config_path")
    assert "pw-" not in str(raised.value)


def test_redact_replaces_secret_values_in_text():
    s = Settings(pg_url=SecretStr("postgresql://u:pw-pg@h/db"), redis_url=None)
    assert s.redact('connection to "postgresql://u:pw-pg@h/db" failed') == 'connection to "[redacted]" failed'


TLS_ENV = {"AIPLANE_TEMPORAL_ADDRESS": "temporal:7233", "AIPLANE_TEMPORAL_TLS_CERT": "CERT-PEM\nline",
           "AIPLANE_TEMPORAL_TLS_KEY": "pw-KEY-PEM\nline", "AIPLANE_TEMPORAL_TLS_CA": "CA-PEM"}


async def _tls_used_by_connect(monkeypatch, env):
    client = pytest.importorskip("temporalio.client")
    seen = {}

    async def connect(address, **kwargs):
        seen.update(kwargs)
        return object()

    monkeypatch.setattr(client.Client, "connect", connect)
    res = compose.Resources(load_settings(env))
    await compose.connect_temporal(res)
    return seen["tls"]


async def test_temporal_tls_comes_from_environment_values(monkeypatch):
    tls = await _tls_used_by_connect(monkeypatch, TLS_ENV)
    assert (tls.client_cert, tls.client_private_key, tls.server_root_ca_cert) == (
        b"CERT-PEM\nline", b"pw-KEY-PEM\nline", b"CA-PEM")


async def test_temporal_ca_alone_turns_tls_on(monkeypatch):
    tls = await _tls_used_by_connect(monkeypatch, {
        "AIPLANE_TEMPORAL_ADDRESS": "t:7233", "AIPLANE_TEMPORAL_TLS_CA": "CA-PEM"})
    assert (tls.server_root_ca_cert, tls.client_cert, tls.client_private_key) == (b"CA-PEM", None, None)


def test_the_tls_key_stays_out_of_repr_and_is_redacted():
    s = load_settings(TLS_ENV)
    assert "pw-" not in repr(s) + str(s) + s.model_dump_json()
    assert s.redact("bad key pw-KEY-PEM\nline") == "bad key [redacted]"


@pytest.mark.parametrize("name", ["AIPLANE_TEMPORAL_TLS_CERT", "AIPLANE_TEMPORAL_TLS_KEY"])
def test_tls_values_come_as_a_pair(name):
    with pytest.raises(SettingsError, match="AIPLANE_TEMPORAL_TLS_CERT.*AIPLANE_TEMPORAL_TLS_KEY"):
        load_settings({name: "pw-PEM"})


def test_tls_is_given_as_paths_or_as_values_not_both():
    env = TLS_ENV | {"AIPLANE_TEMPORAL_TLS_CERT_PATH": "/tls/cert", "AIPLANE_TEMPORAL_TLS_KEY_PATH": "/tls/key"}
    with pytest.raises(SettingsError) as raised:
        load_settings(env)
    assert "AIPLANE_TEMPORAL_TLS_CERT_PATH" in str(raised.value) and "pw-" not in str(raised.value)


def test_the_tenant_job_cap_defaults_to_four_and_reads_the_environment():
    assert Settings().tenant_job_cap == 4
    assert load_settings({"AIPLANE_TENANT_JOB_CAP": "1"}).tenant_job_cap == 1


@pytest.mark.parametrize("value", ["0", "-1", "1.5", "many"])
def test_the_tenant_job_cap_is_at_least_one(value):
    with pytest.raises(SettingsError, match="AIPLANE_TENANT_JOB_CAP must be an integer above 0"):
        load_settings({"AIPLANE_TENANT_JOB_CAP": value})


def test_the_chat_partial_interval_defaults_to_50_ms_and_is_settable():
    assert load_settings({}).chat_partial_interval_s == 0.05
    assert load_settings({"AIPLANE_CHAT_PARTIAL_INTERVAL_S": "0"}).chat_partial_interval_s == 0.0
