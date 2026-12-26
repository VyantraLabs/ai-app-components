"""The composition root: opens infrastructure clients and assembles each component from Settings.

Why: components never import each other, so something must connect them. Every builder imports
the component and the third-party package it needs inside the function, so an image that lacks
one of them can still import this module. Production refuses every in-memory stand-in; dev
announces each one it falls back to.
"""
from __future__ import annotations

import asyncio
import contextlib
import importlib
import importlib.util
import logging
import tempfile
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from dataclasses import dataclass, field, fields
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit

import yaml
from pydantic import ValidationError

from ..core import telemetry
from ..core.bus import InMemoryBus, NatsBus
from ..core.config import DuplicateName, PlatformConfig, load_config
from ..core.llm import FakeLLM, GatewayLLMClient
from .settings import Settings, SettingsError, StartupError, env_name
from .telemetry import configure_telemetry

if TYPE_CHECKING:
    from psycopg_pool import AsyncConnectionPool
    from redis.asyncio import Redis
    from temporalio.client import Client

    from ..agents.runtime import AgentRuntime
    from ..connectors.contracts import AuditRecord, SecretStore
    from ..connectors.harness import DefaultConnectorHarness
    from ..connectors.registry import ApprovalStore, ConnectionStore, ManifestRegistry
    from ..connectors.tools import ConnectorToolProvider
    from ..core.adapters.registry import HostPorts
    from ..core.ports import EventBus, LLMClient, ToolProvider
    from ..genflow.deps import GenflowDeps
    from ..genflow.ports import ItemSource, StructureExtractor
    from ..limiter import TokenLimiter
    from ..realtime import Publisher
    from ..retrieval.service import RetrievalService
    from ..retrieval.sources.staging import SyncStagingStore

log = logging.getLogger("aiplane.services")

Check = Callable[[], Awaitable[None]]

_HOST_PORTS = ("token_verifier", "principal_resolver", "document_source", "result_sink", "notification_sink")
_SECRET_KEYS = frozenset({"dsn", "password", "token", "api_key"})
DEV_CONFIG_PATH = Path("config/default.yaml")


@dataclass
class Resources:
    """What one process opened: readiness checks, liveness probes, close order and dev stand-ins."""

    settings: Settings
    service: str = "aiplane"  # names this process in audit events, metrics and logs
    checks: dict[str, Check] = field(default_factory=dict)
    alive: list[Callable[[], bool]] = field(default_factory=list)
    in_memory: list[str] = field(default_factory=list)
    # The process's one pool and one set of connectors, for builders that run after the genflow deps.
    pg_pool: AsyncConnectionPool | None = None
    connectors: Connectors | None = None
    # The one staging store of source sync: the parse activity and the sync service must share it.
    staging: SyncStagingStore | None = None
    bus: EventBus | None = None  # the one bus connection of this process, shared by the audit sink and the component
    _closers: list[Callable[[], Awaitable[None]]] = field(default_factory=list, init=False, repr=False)

    def __post_init__(self) -> None:
        if (stop := configure_telemetry(self.service, self.settings)) is not None:  # first: Temporal's runtime must precede its client
            self.on_close(lambda: asyncio.to_thread(stop))

    def on_close(self, fn: Callable[[], Awaitable[None]]) -> None:
        self._closers.append(fn)

    def stand_in(self, name: str) -> None:
        if self.settings.mode == "production":
            raise SettingsError(f"production mode refuses an in-memory {name}; configure the real one")
        self.in_memory.append(name)
        log.warning(
            "AIPLANE DEV MODE: %s is in memory; nothing is persisted or shared between processes", name
        )

    async def aclose(self) -> None:
        while self._closers:
            closer = self._closers.pop()
            try:
                await closer()
            except Exception as exc:  # noqa: BLE001 - one failing closer must not leak the rest
                log.warning("closing a resource failed: %s", self.settings.redact(f"{type(exc).__name__}: {exc}"))


@contextlib.asynccontextmanager
async def closes_on_error(res: Resources) -> AsyncIterator[None]:
    """Close what a half-finished build already opened before its error propagates."""
    try:
        yield
    except BaseException:
        await res.aclose()
        raise


@contextlib.contextmanager
def yaml_input(field: str) -> Iterator[None]:
    """A malformed YAML input is a SettingsError naming its variable and line; the parser's text echoes file content."""
    try:
        yield
    except yaml.YAMLError as exc:
        mark = getattr(exc, "problem_mark", None)
        where = f" at line {mark.line + 1}" if mark is not None else ""
        raise SettingsError(f"{env_name(field)} is not valid YAML{where}") from None


# ------------------------------------------------------------------ infrastructure clients

async def open_pg_pool(res: Resources) -> AsyncConnectionPool | None:
    url = res.settings.pg_url
    if url is None:
        res.stand_in("postgres (chunk, conversation, tree, activity, job slot, connector and transcript stores)")
        return None
    from psycopg_pool import AsyncConnectionPool

    max_size = res.settings.pg_pool_max
    pool = AsyncConnectionPool(url.get_secret_value(), min_size=min(4, max_size), max_size=max_size, open=False)
    await pool.open(wait=False)  # start order in the cluster must not matter; readiness reports the gap

    async def select_one() -> None:
        async with pool.connection() as conn:
            await conn.execute("SELECT 1")

    res.checks["pg"] = select_one
    res.on_close(pool.close)
    res.pg_pool = pool
    return pool


def open_redis(res: Resources) -> Redis | None:
    url = res.settings.redis_url
    if url is None:
        res.stand_in("redis (rate limits and job watch)")
        return None
    import redis.asyncio as aioredis

    client = aioredis.from_url(url.get_secret_value())

    async def ping() -> None:
        await client.ping()

    res.checks["redis"] = ping
    res.on_close(client.aclose)
    return client


async def connect_temporal(res: Resources, *, lazy: bool = True) -> Client:
    """Temporal has no in-memory stand-in, so its address is required in dev too.

    A lazy client connects on first use, so start order does not matter, but Temporal refuses to
    run a worker on one: workers connect eagerly and the process exits if the server is not there.
    """
    from temporalio.client import Client, TLSConfig
    from temporalio.contrib.opentelemetry import TracingInterceptor
    from temporalio.contrib.pydantic import pydantic_data_converter

    s = res.settings
    s.require("temporal_address")
    tls = None
    if s.temporal_tls_cert_path and s.temporal_tls_key_path:
        tls = TLSConfig(
            client_cert=s.temporal_tls_cert_path.read_bytes(),
            client_private_key=s.temporal_tls_key_path.read_bytes(),
        )
    elif s.temporal_tls_cert or s.temporal_tls_ca:
        cert, key, ca = (
            value.get_secret_value().encode() if value else None
            for value in (s.temporal_tls_cert, s.temporal_tls_key, s.temporal_tls_ca)
        )
        tls = TLSConfig(client_cert=cert, client_private_key=key, server_root_ca_cert=ca)
    try:
        client = await Client.connect(
            str(s.temporal_address), namespace=s.temporal_namespace, data_converter=pydantic_data_converter,
            tls=tls, lazy=lazy, interceptors=[TracingInterceptor()],  # workers made from this client inherit it
        )
    except RuntimeError:  # how the SDK reports an unreachable server; its text can echo the address and TLS detail
        raise StartupError(f"cannot connect to Temporal at {env_name('temporal_address')}") from None

    async def serving() -> None:
        if not await client.service_client.check_health():
            raise RuntimeError("temporal health check reports not serving")

    res.checks["temporal"] = serving
    return client


class NullBus:
    """Drops every event. Chosen only by AIPLANE_EVENTS=off, never by a missing URL."""

    async def publish(self, subject: str, payload: dict[str, Any]) -> None:
        return None


async def connect_bus(res: Resources) -> EventBus:
    if res.bus is None:
        res.bus = await _open_bus(res)
    return res.bus


async def _open_bus(res: Resources) -> EventBus:
    if res.settings.events == "off":
        log.warning("job events disabled: no bus configured")
        return NullBus()
    url = res.settings.nats_url
    if url is None:
        res.stand_in("nats (event bus)")
        return InMemoryBus()
    try:
        bus = await NatsBus.connect(url.get_secret_value())
    except ImportError:
        raise
    except Exception as exc:  # noqa: BLE001 - nats-py has its own error tree; only the type is reported
        raise StartupError(f"cannot connect to NATS at {env_name('nats_url')} ({type(exc).__name__})") from None
    res.checks["nats"] = lambda: bus.flush(1.0)
    res.on_close(bus.close)
    return bus


def build_llm(res: Resources) -> LLMClient:
    s = res.settings
    if s.gateway_url is None:
        res.stand_in("llm gateway")
        return FakeLLM()
    key = s.gateway_api_key.get_secret_value() if s.gateway_api_key else None
    llm = GatewayLLMClient(s.gateway_url, api_key=key, timeout_s=s.gateway_timeout_s)
    res.on_close(llm.aclose)
    return llm


def build_limiter(res: Resources, redis: Redis | None) -> TokenLimiter:
    from ..limiter import InMemoryTokenLimiter, RateConfig, RedisTokenLimiter

    path = res.settings.rate_limits_path
    with yaml_input("rate_limits_path"):
        config = RateConfig.model_validate(yaml.safe_load(path.read_text("utf-8"))) if path else RateConfig()
    return InMemoryTokenLimiter(config) if redis is None else RedisTokenLimiter(redis, config)


def build_publisher(res: Resources) -> Publisher:
    from ..realtime import InMemoryPublisher, RealtimePublisher

    s = res.settings
    if s.centrifugo_api_url is None:
        res.stand_in("realtime publisher")
        return InMemoryPublisher()
    s.require("centrifugo_api_key")
    publisher = RealtimePublisher(s.centrifugo_api_url, s.centrifugo_api_key.get_secret_value())  # type: ignore[union-attr]
    res.on_close(publisher.aclose)
    return publisher


_VAULT_SDK = {"azure_keyvault": "azure.keyvault.secrets", "aws_secrets_manager": "boto3", "vault": "hvac"}


def build_secret_store(res: Resources) -> SecretStore:
    from ..connectors.secrets import EncryptedFileSecretStore, EnvSecretStore

    s = res.settings
    if s.secret_store == "env":
        return EnvSecretStore()
    if s.secret_store == "file":
        if s.mode == "production":
            raise SettingsError(
                f"{env_name('secret_store')}=file is single-process and for development only; production refuses it"
            )
        s.require("secret_file_path")
        return EncryptedFileSecretStore(s.secret_file_path)  # type: ignore[arg-type]
    return _build_vault_store(s)


def _sdk_installed(module: str) -> bool:
    try:
        return importlib.util.find_spec(module) is not None
    except ModuleNotFoundError:  # a parent package is absent
        return False


def _build_vault_store(s: Settings) -> SecretStore:
    from ..connectors import vaults

    if not _sdk_installed(_VAULT_SDK[s.secret_store]):
        raise SettingsError(
            f"{env_name('secret_store')}={s.secret_store} needs the 'vaults' extra in this image "
            f"(missing package: {_VAULT_SDK[s.secret_store]})"
        )
    s.require("secret_store_prefix")  # one prefix per environment keeps staging and production secrets apart
    if s.secret_store == "azure_keyvault":
        s.require("secret_store_azure_vault_url")
        return _construct(s, vaults.AzureKeyVaultSecretStore, s.secret_store_azure_vault_url)
    if s.secret_store == "aws_secrets_manager":
        s.require("secret_store_aws_region")
        return _construct(s, vaults.AwsSecretsManagerSecretStore, s.secret_store_aws_region)
    s.require("secret_store_vault_address")
    if (s.secret_store_vault_token_file is None) == (s.secret_store_vault_kubernetes_role is None):
        raise SettingsError(
            f"{env_name('secret_store_vault_token_file')} or {env_name('secret_store_vault_kubernetes_role')} "
            "must be set, and not both"
        )
    return _construct(
        s, vaults.HashicorpVaultSecretStore, s.secret_store_vault_address,
        token_file=s.secret_store_vault_token_file, kubernetes_role=s.secret_store_vault_kubernetes_role,
    )


def _construct(s: Settings, adapter: Any, address: Any, **options: Any) -> SecretStore:
    try:
        return adapter(address, prefix=s.secret_store_prefix, **options)  # type: ignore[no-any-return]
    except ValueError as exc:  # only the prefix can be invalid here; the message states the rule, not a value
        raise SettingsError(f"{env_name('secret_store_prefix')} is invalid for {s.secret_store}: {exc}") from None


# ------------------------------------------------------------------ data loaded from YAML

@dataclass
class Packs:
    config_paths: list[Path]
    extractors: dict[str, StructureExtractor]
    item_sources: dict[str, ItemSource]


def load_packs(settings: Settings) -> Packs:
    """Import the modules in AIPLANE_PACKS. A pack exposes CONFIG_PATH and optionally
    STRUCTURE_EXTRACTORS and ITEM_SOURCES, both by name."""
    from ..genflow.ports import RequestItems

    packs = Packs([], {}, {"request": RequestItems()})
    for name in filter(None, (n.strip() for n in settings.packs.split(","))):
        try:
            module = importlib.import_module(name)
        except ImportError as exc:
            raise SettingsError(f"{env_name('packs')}: cannot import {name!r} (missing: {exc.name})") from None
        where = f"{env_name('packs')}: pack {name!r}"
        packs.config_paths.append(_pack_config(module, where))
        for attribute, into in (("STRUCTURE_EXTRACTORS", packs.extractors), ("ITEM_SOURCES", packs.item_sources)):
            found = getattr(module, attribute, {})
            if not isinstance(found, dict):
                raise SettingsError(f"{where}: {attribute} must be a mapping of name to plug-in")
            if clash := sorted(into.keys() & found.keys()):
                raise SettingsError(f"{env_name('packs')}: duplicate {attribute} names: {', '.join(clash)}")
            into.update(found)
    return packs


def _pack_config(module: Any, where: str) -> Path:
    """The pack's fragment, read once here so that a broken one is reported against its pack."""
    try:
        path = Path(module.CONFIG_PATH)
        content = yaml.safe_load(path.read_text("utf-8"))
    except (AttributeError, TypeError):
        raise SettingsError(f"{where} has no CONFIG_PATH naming its configuration file") from None
    except (OSError, UnicodeDecodeError):
        raise SettingsError(f"{where}: its configuration file cannot be read") from None
    except yaml.YAMLError:  # the parser's text echoes file content
        raise SettingsError(f"{where}: its configuration file is not valid YAML") from None
    if not isinstance(content, dict):
        raise SettingsError(f"{where}: its configuration file must hold a mapping")
    return path


def load_platform_config(res: Resources) -> PlatformConfig:
    path = res.settings.config_path
    if path is None:
        if res.settings.mode == "production":
            res.settings.require("config_path")
        path = DEV_CONFIG_PATH
    fragments = load_packs(res.settings).config_paths
    with yaml_input("config_path"):
        try:
            return load_config(path, *fragments)
        except DuplicateName as exc:  # names only, never values
            raise SettingsError(f"{env_name('packs')}: {exc}") from None


def check_recipes(config: PlatformConfig, packs: Packs) -> None:
    """Refuse to start on a recipe that is invalid or names a plug-in no loaded pack provides."""
    from ..genflow.recipes import check_plugins

    try:
        check_plugins(config, packs.extractors, packs.item_sources)
    except ValidationError as exc:  # its text quotes the configured values
        fields_ = sorted({".".join(map(str, e["loc"])) for e in exc.errors()})
        raise SettingsError(f"invalid recipe_config fields: {', '.join(fields_)}") from None
    except ValueError as exc:
        raise SettingsError(str(exc)) from None


def _is_secret_ref(value: Any) -> bool:
    return isinstance(value, dict) and "secret_ref" in value


def _has_url_credentials(text: str) -> bool:
    if "://" not in text:
        return False
    try:
        parts = urlsplit(text)
    except ValueError:
        return False
    return parts.username is not None or parts.password is not None


def _plain_secret_at(node: Any, path: str) -> str | None:
    """Path of the first plain value sitting where the spec expects a secret.

    That is a value under a secret key or an `auth_header` that is not a `secret_ref`, whatever its
    type, and any string carrying credentials in a URL (`https://user:pass@host`)."""
    if isinstance(node, dict):
        if "secret_ref" in node:
            return None
        for key, value in node.items():
            here = f"{path}.{key}"
            if key in _SECRET_KEYS and value is not None and not _is_secret_ref(value):
                return here
            if key == "auth_header" and (
                isinstance(value, str) or (isinstance(value, list) and len(value) == 2 and not _is_secret_ref(value[1]))
            ):
                return here
            if (found := _plain_secret_at(value, here)) is not None:
                return found
    elif isinstance(node, list):
        for i, item in enumerate(node):
            if (found := _plain_secret_at(item, f"{path}[{i}]")) is not None:
                return found
    elif isinstance(node, str) and _has_url_credentials(node):
        return path
    return None


async def _resolve_secret_refs(node: Any, secrets: SecretStore) -> Any:
    if isinstance(node, dict):
        if "secret_ref" in node:
            ref = node["secret_ref"]
            if len(node) != 1 or not isinstance(ref, str) or not ref:
                raise SettingsError("a secret_ref mapping holds exactly one non-empty string")
            value = await secrets.get(ref)
            if value is None:
                raise SettingsError(f"secret_ref {ref!r} is not set in the secret store")
            return value
        out = {key: await _resolve_secret_refs(value, secrets) for key, value in node.items()}
        if isinstance(out.get("auth_header"), list):
            out["auth_header"] = tuple(out["auth_header"])  # build_ports expects a (name, value) tuple
        return out
    if isinstance(node, list):
        return [await _resolve_secret_refs(item, secrets) for item in node]
    return node


async def load_host_port_spec(res: Resources, secrets: SecretStore) -> dict[str, dict[str, Any]]:
    s = res.settings
    if s.host_ports_path is None:
        if s.mode == "production":
            s.require("host_ports_path")
        return {port: {"adapter": "memory"} for port in _HOST_PORTS}
    with yaml_input("host_ports_path"):
        raw = yaml.safe_load(s.host_ports_path.read_text("utf-8")) or {}
    if not isinstance(raw, dict):
        raise SettingsError(f"{env_name('host_ports_path')} must hold a mapping of port name to port spec")
    if s.mode == "production":
        for port, spec in raw.items():
            if isinstance(spec, dict) and spec.get("adapter") == "memory":
                raise SettingsError(f"host port {port}: the memory adapter is for development only")
        if (plain := _plain_secret_at(raw, "host ports")) is not None:
            raise SettingsError(f"{plain} holds a plain value where a secret is expected; use secret_ref")
    return await _resolve_secret_refs(raw, secrets)


async def build_host_ports(res: Resources, secrets: SecretStore) -> HostPorts:
    from ..core.adapters.registry import build_ports

    spec = await load_host_port_spec(res, secrets)
    bus = None
    if any(s.get("adapter") == "bus" for s in spec.get("audit") or []):
        if res.settings.events == "off":
            raise SettingsError(f"the bus audit sink needs the event bus, but {env_name('events')}=off")
        bus = await connect_bus(res)
    try:
        ports = build_ports(spec, bus=bus, production=res.settings.mode == "production")
    except ValueError as exc:  # the registry's messages name the port and adapter, never an option value
        raise SettingsError(f"{env_name('host_ports_path')}: {exc}") from None
    for port, port_spec in spec.items():
        if port != "audit" and port_spec.get("adapter") == "memory":
            res.stand_in(f"host port {port}")
    for f in fields(ports):
        close = getattr(getattr(ports, f.name), "aclose", None)
        if close is not None:
            res.on_close(close)
    emitter = telemetry.AuditEmitter(ports.audit)
    telemetry.install(emitter, service=res.service)

    async def close_audit() -> None:
        await emitter.aclose()  # drains for at most telemetry.DRAIN_TIMEOUT_S, before the bus it may publish to closes
        telemetry.install(None)

    res.on_close(close_audit)
    return ports


# ------------------------------------------------------------------ component assemblies

def build_retrieval(
    res: Resources, config: PlatformConfig, llm: LLMClient, pool: AsyncConnectionPool | None, ports: HostPorts
) -> RetrievalService:
    from ..retrieval.embedder import CachedEmbedder
    from ..retrieval.isolated import ParseLimits
    from ..retrieval.pgstore import PostgresChunkStore
    from ..retrieval.rerank import HttpReranker
    from ..retrieval.service import RetrievalService
    from ..retrieval.store import InMemoryChunkStore

    store = PostgresChunkStore(connection_factory=pool.connection) if pool else InMemoryChunkStore()
    reranker = None
    if res.settings.reranker_url:
        reranker = HttpReranker(res.settings.reranker_url)
        res.on_close(reranker.aclose)
    limits = ParseLimits(
        timeout_s=res.settings.parse_timeout_s, memory_bytes=res.settings.parse_memory_mib * 1024**2,
        slots=res.settings.parse_slots,
    )
    return RetrievalService(
        store, CachedEmbedder(llm, config.embed_model), ports.principal_resolver, reranker, parse_limits=limits,
    )


async def _refresh_approvals(manifests: ManifestRegistry, approvals: ApprovalStore, settings: Settings) -> None:
    while True:
        await asyncio.sleep(settings.connector_approval_ttl_s)
        try:
            await manifests.load_approvals(approvals)
        except Exception as exc:  # noqa: BLE001 - keep the last known approvals and retry next interval
            log.warning("reloading connector approvals failed: %s", settings.redact(f"{type(exc).__name__}: {exc}"))


async def _sweep_audit(harness: DefaultConnectorHarness, settings: Settings) -> None:
    while True:
        await asyncio.sleep(settings.connector_audit_sweep_interval_s)
        try:
            await harness.drain_outcomes()
            await harness.alert_stale_intents()
        except Exception as exc:  # noqa: BLE001 - the ledger may be down; the next sweep retries
            log.warning("connector audit sweep failed type=%s", type(exc).__name__)


async def _cancel(task: asyncio.Task[None]) -> None:
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)


class AuditToEvents:
    """The connector ledger's sink plus one `connector.call` audit event per record (ids and codes only)."""

    def __init__(self, inner: Any):
        self._inner = inner

    async def record(self, record: AuditRecord) -> None:
        telemetry.audit(
            "connector.call", tenant_id=record.tenant_id, user_id=record.user_id,
            target={"connection_id": record.connection_id} if record.connection_id else {},
            outcome={"ok": "success", "denied": "denied"}.get(record.outcome, "error"),  # type: ignore[arg-type]
            reason="" if record.outcome == "ok" else record.detail or record.outcome,
            attributes={
                "connector": record.connector, "operation": record.operation, "kind": record.kind or "",
                "args_hash": record.args_hash, "result_bytes": record.result_bytes,
            },
            duration_ms=record.duration_ms,
        )
        await self._inner.record(record)


@dataclass
class Connectors:
    harness: DefaultConnectorHarness
    manifests: ManifestRegistry
    connections: ConnectionStore
    tools: ConnectorToolProvider
    approvals: ApprovalStore
    secrets: SecretStore


async def build_connectors(
    res: Resources, secrets: SecretStore, pool: AsyncConnectionPool | None
) -> Connectors | None:
    """Approvals are re-read every `connector_approval_ttl_s`, so a revoked one stops working without a restart."""
    manifest_dir = res.settings.connector_manifest_dir
    if manifest_dir is None:
        return None
    from ..connectors.calls import InMemoryCallLedger, OutcomeSpool
    from ..connectors.egress import client_factory_for
    from ..connectors.harness import DefaultConnectorHarness, InMemoryAuditSink
    from ..connectors.manifests import load_manifests
    from ..connectors.oauth import TokenBroker
    from ..connectors.pgstores import (
        PostgresApprovalStore,
        PostgresAuditSink,
        PostgresCallLedger,
        PostgresConnectionStore,
    )
    from ..connectors.registry import (
        InMemoryApprovalStore,
        InMemoryConnectionStore,
        ManifestRegistry,
    )
    from ..connectors.tools import ConnectorToolProvider

    if pool is None:
        connections, approvals, audit = InMemoryConnectionStore(), InMemoryApprovalStore(), InMemoryAuditSink()
        ledger = InMemoryCallLedger()
    else:
        connections = PostgresConnectionStore(connection_factory=pool.connection)
        approvals = PostgresApprovalStore(connection_factory=pool.connection)
        audit = PostgresAuditSink(connection_factory=pool.connection)
        ledger = PostgresCallLedger(connection_factory=pool.connection)
    loaded = load_manifests(manifest_dir).values()
    needs_writes = sorted(m.name for m in loaded if m.oauth is not None and m.oauth.flow == "auth_code")
    if needs_writes and res.settings.secret_store == "env":
        raise SettingsError(
            f"connectors {', '.join(needs_writes)} use the auth_code flow, which stores refresh tokens, but "
            f"{env_name('secret_store')}=env is read-only; use azure_keyvault, aws_secrets_manager or vault"
        )
    manifests = ManifestRegistry()
    for manifest in loaded:
        manifests.register(manifest)
    await manifests.load_approvals(approvals)
    refresher = asyncio.create_task(_refresh_approvals(manifests, approvals, res.settings))
    res.on_close(lambda: _cancel(refresher))
    spool_dir = res.settings.connector_outcome_spool_dir or Path(tempfile.gettempdir()) / "aiplane-outcome-spool"
    harness = DefaultConnectorHarness(
        manifests, connections, TokenBroker(secrets, client_factory_for()), AuditToEvents(audit),
        ledger=ledger, spool=OutcomeSpool(spool_dir), intent_alert_after_s=res.settings.connector_intent_alert_after_s,
    )
    sweeper = asyncio.create_task(_sweep_audit(harness, res.settings))
    res.on_close(lambda: _cancel(sweeper))
    res.on_close(harness.aclose)
    tools = ConnectorToolProvider(harness, manifests, connections)
    return Connectors(harness, manifests, connections, tools, approvals, secrets)


def _tool_provider(ports: HostPorts, connectors: Connectors | None) -> ToolProvider | None:
    """Connector tools or the host's, never both; None when neither is configured."""
    from ..core.adapters.memory import InMemoryToolProvider

    host_tools = not isinstance(ports.tool_provider, InMemoryToolProvider)  # the default, empty one is "absent"
    if connectors is not None and host_tools:
        raise SettingsError("connector manifests and a host tool_provider are both configured; use one of them")
    if connectors is not None:
        return connectors.tools
    return ports.tool_provider if host_tools else None


async def build_genflow_deps(res: Resources) -> GenflowDeps:
    """Everything a worker process needs, opened and assembled from its settings."""
    from ..genflow.cache import (
        InMemoryActivityCache,
        InMemoryJobSlotStore,
        InMemoryTreeStore,
        PostgresActivityCache,
    )
    from ..genflow.deps import GenflowDeps
    from ..genflow.pgstore import PostgresJobSlotStore, PostgresTreeStore
    from ..retrieval.sources.pgstore import PostgresStagingStore
    from ..retrieval.sources.staging import InMemoryStagingStore
    from ..speech.pgstore import PostgresSegmentStore
    from ..speech.store import InMemorySegmentStore
    from ..wiring import RetrievalIngestor, SegmentTranscripts, SyncStagingAdapter

    secrets = build_secret_store(res)
    config = load_platform_config(res)
    packs = load_packs(res.settings)
    check_recipes(config, packs)
    ports = await build_host_ports(res, secrets)  # local files first: a bad spec fails before any connection opens
    pool = await open_pg_pool(res)
    llm = build_llm(res)
    limiter = build_limiter(res, open_redis(res))
    bus = await connect_bus(res)
    retrieval = build_retrieval(res, config, llm, pool, ports)
    res.connectors = await build_connectors(res, secrets, pool)
    if pool is None:
        cache, trees, segments = InMemoryActivityCache(), InMemoryTreeStore(), InMemorySegmentStore()
        slots = InMemoryJobSlotStore()
    else:
        cache = PostgresActivityCache(pool)
        trees = PostgresTreeStore(connection_factory=pool.connection)
        slots = PostgresJobSlotStore(connection_factory=pool.connection)
        segments = PostgresSegmentStore(connection_factory=pool.connection)
    res.staging = (
        with_staged_bytes_in_s3(res, PostgresStagingStore(connection_factory=pool.connection))
        if pool else InMemoryStagingStore()
    )
    _tool_provider(ports, res.connectors)  # only for its "both configured" refusal; host tools are chat only
    tools = None
    if res.connectors is not None:  # artifacts are shared: never the interactive harness here
        from ..connectors.tools import ConnectorToolProvider

        c = res.connectors
        tools = ConnectorToolProvider(c.harness.generation_view(), c.manifests, c.connections)
    return GenflowDeps(
        llm=llm, limiter=limiter, config=config, bus=bus,
        documents=ports.document_source, results=ports.result_sink, notifications=ports.notification_sink,
        ingestor=RetrievalIngestor(retrieval), retriever=retrieval, cache=cache,
        transcripts=SegmentTranscripts(segments), trees=trees, tools=tools,
        slots=slots, tenant_job_cap=res.settings.tenant_job_cap, staging=SyncStagingAdapter(res.staging),
        extractors=packs.extractors, item_sources=packs.item_sources,
        session_context=ports.session_context, principals=ports.principal_resolver,
    )


def with_staged_bytes_in_s3(res: Resources, store: SyncStagingStore) -> SyncStagingStore:
    """`store` with document bytes kept in the staging bucket; unchanged when none is configured."""
    bucket = res.settings.staging_s3_bucket
    if not bucket:
        return store
    import boto3

    from ..retrieval.sources.staging_blobs import BlobStagingStore
    from ..retrieval.sources.staging_s3 import S3StagingBlobs

    client = boto3.client("s3", endpoint_url=res.settings.staging_s3_endpoint)
    return BlobStagingStore(store, S3StagingBlobs(client, bucket))


def build_agent_runtime(
    res: Resources, config: PlatformConfig, llm: LLMClient, limiter: TokenLimiter,
    retrieval: RetrievalService, ports: HostPorts, connectors: Connectors | None,
    publisher: Publisher | None, pool: AsyncConnectionPool | None,
) -> AgentRuntime:
    from ..agents.pgstore import PostgresConversationStore
    from ..agents.ports import InMemoryConversationStore
    from ..agents.runtime import AgentDeps, AgentRuntime, realtime_publish

    tools = _tool_provider(ports, connectors)
    conversations = PostgresConversationStore(connection_factory=pool.connection) if pool else InMemoryConversationStore()
    return AgentRuntime(
        AgentDeps(
            llm=llm, limiter=limiter, config=config, retriever=retrieval, principals=ports.principal_resolver,
            tools=tools or ports.tool_provider, conversations=conversations, session_context=ports.session_context,
            publish=realtime_publish(publisher) if publisher else None,
            partial_interval_s=res.settings.chat_partial_interval_s,
            # Fused search scores are rank-based (at most ~0.03); only a reranker's can be thresholded.
            # shortcut: a failing reranker falls back to fused scores and chat answers "not covered".
            **({} if res.settings.reranker_url else {"min_evidence_score": 0.0}),
        )
    )
