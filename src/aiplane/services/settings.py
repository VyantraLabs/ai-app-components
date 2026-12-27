"""Settings read from environment variables, and nothing else.

Why: infrastructure addresses and secrets reach a pod as environment variables (projected by the
cluster), so each value has exactly one source. Secret fields are `SecretStr`, which keeps them
out of `repr` and out of validation errors. Errors name environment variables, never values.
"""
from __future__ import annotations

import os
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, SecretStr

Mode = Literal["production", "dev"]


class SettingsError(ValueError):
    """Startup misconfiguration. The message names environment variables and config keys, never values."""


class StartupError(Exception):
    """A required dependency could not be reached at startup. The message never carries the library's own text."""


def _interval(raw: str) -> float:
    value = float(raw)
    if not 0 < value < float("inf"):
        raise ValueError(raw)
    return value


def _count(raw: str) -> int:
    value = int(raw)
    if value <= 0:
        raise ValueError(raw)
    return value


def _choice(*options: str) -> Callable[[str], str]:
    def parse(raw: str) -> str:
        if raw not in options:
            raise ValueError(f"one of {', '.join(options)}")
        return raw

    return parse


class Settings(BaseModel):
    model_config = ConfigDict(frozen=True)

    mode: Mode = "production"
    log_level: str = "INFO"
    log_format: Literal["json", "text"] | None = None  # None: json in production, text in dev
    otlp_endpoint: str | None = None  # OTEL_EXPORTER_OTLP_ENDPOINT: telemetry export is off while it is unset
    otlp_headers: SecretStr | None = None  # OTEL_EXPORTER_OTLP_HEADERS, "name=value,..." (the values are credentials)
    http_port: int = 8080
    health_port: int = 8081
    config_path: Path | None = None
    packs: str = ""  # comma-separated module names of domain packs
    host_ports_path: Path | None = None
    rate_limits_path: Path | None = None
    connector_manifest_dir: Path | None = None
    connector_approval_ttl_s: float = 60.0
    connector_mcp_check_interval_s: float = 3600.0
    connector_intent_alert_after_s: float = 900.0  # an intent with no outcome this long is logged at ERROR
    connector_audit_sweep_interval_s: float = 60.0  # outcome retry and stale-intent check
    connector_outcome_spool_dir: Path | None = None  # unwritten outcomes; mount a volume that outlives the pod
    source_admin_roles: str = ""  # comma-separated roles that may schedule sources with assigned access
    secret_store: Literal["env", "file", "azure_keyvault", "aws_secrets_manager", "vault"] = "env"
    secret_file_path: Path | None = None
    secret_store_prefix: str | None = None
    secret_store_azure_vault_url: str | None = None
    secret_store_aws_region: str | None = None
    secret_store_vault_address: str | None = None
    secret_store_vault_token_file: Path | None = None
    secret_store_vault_kubernetes_role: str | None = None
    pg_url: SecretStr | None = None
    pg_pool_max: int = 10
    pg_migrate_url: SecretStr | None = None
    embedding_dim: int | None = None
    redis_url: SecretStr | None = None
    temporal_address: str | None = None
    temporal_namespace: str = "default"
    temporal_tls_cert_path: Path | None = None
    temporal_tls_key_path: Path | None = None
    # PEM text instead of files, for pods whose parse child could read a mounted key
    temporal_tls_cert: SecretStr | None = None
    temporal_tls_key: SecretStr | None = None
    temporal_tls_ca: SecretStr | None = None
    nats_url: SecretStr | None = None
    # off: job events go to a no-op sink and NATS is not required. Only an install with no consumer (no bridge) says so.
    events: Literal["on", "off"] = "on"
    # jetstream: final job events (completed, failed) are kept in a JetStream stream until the bridge has delivered them.
    # core: every event is NATS core, so one published while the bridge is down is lost (loss accepted).
    events_durability: Literal["jetstream", "core"] = "jetstream"
    gateway_url: str | None = None
    gateway_api_key: SecretStr | None = None
    gateway_timeout_s: float = 60.0
    reranker_url: str | None = None
    min_rerank_score: float = 0.2  # best reranker score below this means no passages; fused scores are never thresholded
    chat_partial_interval_s: float = 0.05  # chat interim text: at most one publish per interval; 0 sends every delta
    centrifugo_api_url: str | None = None
    centrifugo_api_key: SecretStr | None = None
    worker_max_concurrent_activities: int | None = None
    tenant_job_cap: int = 4  # bulk and ingest jobs one tenant may run at once; the rest queue
    # One document's parse child; memory x slots + 1 GiB must fit a parsing pod's limit.
    parse_timeout_s: float = 180
    parse_memory_mib: int = 3072
    parse_slots: int = 1
    source_sync_concurrency: int = 4  # items of one source sync staged, parsed and committed at once
    # Staged bytes of source sync go to this bucket under staging/ (credentials: the AWS_* variables).
    # Unset: they stay inline in PostgreSQL, the behaviour before T62.
    staging_s3_bucket: str | None = None
    staging_s3_endpoint: str | None = None  # MinIO or another S3-compatible server
    # Just under the chart's termination grace periods (120 s interactive, 600 s bulk and ingest).
    worker_graceful_shutdown_interactive_s: int = 100
    worker_graceful_shutdown_bulk_s: int = 570
    worker_graceful_shutdown_ingest_s: int = 570

    def require(self, *fields: str) -> None:
        missing = [env_name(f) for f in fields if getattr(self, f) is None]
        if missing:
            raise SettingsError(f"missing required settings: {', '.join(missing)}")

    def redact(self, text: str) -> str:
        """`text` with every secret value replaced, for the few log lines that echo library errors."""
        secrets = [v.get_secret_value() for v in vars(self).values() if isinstance(v, SecretStr)]
        if self.otlp_headers:  # each header value is a credential on its own, not only the joined string
            for pair in self.otlp_headers.get_secret_value().split(","):
                value = pair.partition("=")[2].strip()
                secrets += [value, *value.split()[-1:]]  # "Bearer abc": the scheme is not secret, the token is
        for secret in filter(None, secrets):
            text = text.replace(secret, "[redacted]")
        return text


_TABLE: tuple[tuple[str, str, Callable[[str], Any], str], ...] = (
    # field, env var, parser, what the parser expects (for the error message)
    ("mode", "AIPLANE_MODE", _choice("production", "dev"), "production or dev"),
    ("log_level", "AIPLANE_LOG_LEVEL", str, "text"),
    ("log_format", "AIPLANE_LOG_FORMAT", _choice("json", "text"), "json or text"),
    ("otlp_endpoint", "OTEL_EXPORTER_OTLP_ENDPOINT", str, "text"),
    ("otlp_headers", "OTEL_EXPORTER_OTLP_HEADERS", SecretStr, "text"),
    ("http_port", "AIPLANE_HTTP_PORT", int, "an integer"),
    ("health_port", "AIPLANE_HEALTH_PORT", int, "an integer"),
    ("config_path", "AIPLANE_CONFIG_PATH", Path, "a path"),
    ("packs", "AIPLANE_PACKS", str, "a comma-separated list of module names"),
    ("host_ports_path", "AIPLANE_HOST_PORTS_PATH", Path, "a path"),
    ("rate_limits_path", "AIPLANE_RATE_LIMITS_PATH", Path, "a path"),
    ("connector_manifest_dir", "AIPLANE_CONNECTOR_MANIFEST_DIR", Path, "a path"),
    ("connector_approval_ttl_s", "AIPLANE_CONNECTOR_APPROVAL_TTL_S", float, "a number"),
    ("connector_mcp_check_interval_s", "AIPLANE_CONNECTOR_MCP_CHECK_INTERVAL_S", _interval, "a number above 0"),
    ("connector_intent_alert_after_s", "AIPLANE_CONNECTOR_INTENT_ALERT_AFTER_S", _interval, "a number above 0"),
    ("connector_audit_sweep_interval_s", "AIPLANE_CONNECTOR_AUDIT_SWEEP_INTERVAL_S", _interval, "a number above 0"),
    ("connector_outcome_spool_dir", "AIPLANE_CONNECTOR_OUTCOME_SPOOL_DIR", Path, "a path"),
    ("source_admin_roles", "AIPLANE_SOURCE_ADMIN_ROLES", str, "a comma-separated list of roles"),
    (
        "secret_store", "AIPLANE_SECRET_STORE",
        _choice("env", "file", "azure_keyvault", "aws_secrets_manager", "vault"),
        "env, file, azure_keyvault, aws_secrets_manager or vault",
    ),
    ("secret_file_path", "AIPLANE_SECRET_FILE_PATH", Path, "a path"),
    ("secret_store_prefix", "AIPLANE_SECRET_STORE_PREFIX", str, "text"),
    ("secret_store_azure_vault_url", "AIPLANE_SECRET_STORE_AZURE_VAULT_URL", str, "text"),
    ("secret_store_aws_region", "AIPLANE_SECRET_STORE_AWS_REGION", str, "text"),
    ("secret_store_vault_address", "AIPLANE_SECRET_STORE_VAULT_ADDRESS", str, "text"),
    ("secret_store_vault_token_file", "AIPLANE_SECRET_STORE_VAULT_TOKEN_FILE", Path, "a path"),
    ("secret_store_vault_kubernetes_role", "AIPLANE_SECRET_STORE_VAULT_KUBERNETES_ROLE", str, "text"),
    ("pg_url", "AIPLANE_PG_URL", SecretStr, "text"),
    ("pg_pool_max", "AIPLANE_PG_POOL_MAX", int, "an integer"),
    ("pg_migrate_url", "AIPLANE_PG_MIGRATE_URL", SecretStr, "text"),
    ("embedding_dim", "AIPLANE_EMBEDDING_DIM", int, "an integer"),
    ("redis_url", "AIPLANE_REDIS_URL", SecretStr, "text"),
    ("temporal_address", "AIPLANE_TEMPORAL_ADDRESS", str, "text"),
    ("temporal_namespace", "AIPLANE_TEMPORAL_NAMESPACE", str, "text"),
    ("temporal_tls_cert_path", "AIPLANE_TEMPORAL_TLS_CERT_PATH", Path, "a path"),
    ("temporal_tls_key_path", "AIPLANE_TEMPORAL_TLS_KEY_PATH", Path, "a path"),
    ("temporal_tls_cert", "AIPLANE_TEMPORAL_TLS_CERT", SecretStr, "text"),
    ("temporal_tls_key", "AIPLANE_TEMPORAL_TLS_KEY", SecretStr, "text"),
    ("temporal_tls_ca", "AIPLANE_TEMPORAL_TLS_CA", SecretStr, "text"),
    ("nats_url", "AIPLANE_NATS_URL", SecretStr, "text"),
    ("events", "AIPLANE_EVENTS", _choice("on", "off"), "on or off"),
    ("events_durability", "AIPLANE_EVENTS_DURABILITY", _choice("jetstream", "core"), "jetstream or core"),
    ("gateway_url", "AIPLANE_GATEWAY_URL", str, "text"),
    ("gateway_api_key", "AIPLANE_GATEWAY_API_KEY", SecretStr, "text"),
    ("gateway_timeout_s", "AIPLANE_GATEWAY_TIMEOUT_S", float, "a number"),
    ("reranker_url", "AIPLANE_RERANKER_URL", str, "text"),
    ("min_rerank_score", "AIPLANE_MIN_RERANK_SCORE", float, "a number"),
    ("chat_partial_interval_s", "AIPLANE_CHAT_PARTIAL_INTERVAL_S", float, "a number"),
    ("centrifugo_api_url", "AIPLANE_CENTRIFUGO_API_URL", str, "text"),
    ("centrifugo_api_key", "AIPLANE_CENTRIFUGO_API_KEY", SecretStr, "text"),
    ("parse_timeout_s", "AIPLANE_PARSE_TIMEOUT_S", _interval, "a number above 0"),
    ("parse_memory_mib", "AIPLANE_PARSE_MEMORY_MIB", _count, "an integer above 0"),
    ("parse_slots", "AIPLANE_PARSE_SLOTS", _count, "an integer above 0"),
    ("source_sync_concurrency", "AIPLANE_SOURCE_SYNC_CONCURRENCY", _count, "an integer above 0"),
    ("staging_s3_bucket", "AIPLANE_STAGING_S3_BUCKET", str, "text"),
    ("staging_s3_endpoint", "AIPLANE_STAGING_S3_ENDPOINT", str, "text"),
    (
        "worker_max_concurrent_activities", "AIPLANE_WORKER_MAX_CONCURRENT_ACTIVITIES", int, "an integer",
    ),
    ("tenant_job_cap", "AIPLANE_TENANT_JOB_CAP", _count, "an integer above 0"),
    (
        "worker_graceful_shutdown_interactive_s", "AIPLANE_WORKER_GRACEFUL_SHUTDOWN_INTERACTIVE_S", int,
        "an integer",
    ),
    ("worker_graceful_shutdown_bulk_s", "AIPLANE_WORKER_GRACEFUL_SHUTDOWN_BULK_S", int, "an integer"),
    ("worker_graceful_shutdown_ingest_s", "AIPLANE_WORKER_GRACEFUL_SHUTDOWN_INGEST_S", int, "an integer"),
)
_ENV_BY_FIELD = {field: env for field, env, _, _ in _TABLE}


def env_name(field: str) -> str:
    return _ENV_BY_FIELD[field]


def load_settings(environ: Mapping[str, str] = os.environ) -> Settings:
    values: dict[str, Any] = {}
    for field, env, parse, expected in _TABLE:
        raw = environ.get(env)
        if not raw:
            continue
        try:
            values[field] = parse(raw)
        except ValueError:
            raise SettingsError(f"{env} must be {expected}") from None
    for cert, key in (("temporal_tls_cert_path", "temporal_tls_key_path"), ("temporal_tls_cert", "temporal_tls_key")):
        if (values.get(cert) is None) != (values.get(key) is None):
            raise SettingsError(f"{env_name(cert)} and {env_name(key)} must be set together")
    paths = [f for f in ("temporal_tls_cert_path", "temporal_tls_key_path") if f in values]
    texts = [f for f in ("temporal_tls_cert", "temporal_tls_key", "temporal_tls_ca") if f in values]
    if paths and texts:
        raise SettingsError(f"set either {env_name(paths[0])} or {env_name(texts[0])}, not both")
    return Settings(**values)
