"""Job API process: generation jobs and source endpoints. Run with `python -m aiplane.services.job_api`.

The source routes only register, schedule, freeze and read: ingest and sync run on the ingest
worker. They and the connector authorisation route are mounted when connector manifests and a
platform config are configured.
"""
from __future__ import annotations

import contextlib
import logging
import re
import time
from collections.abc import Awaitable, Callable, Iterator
from typing import TYPE_CHECKING, Annotated, Any, TypeVar

from fastapi import APIRouter, Depends, FastAPI, Header, HTTPException, Request
from pydantic import BaseModel, ConfigDict, Field, ValidationError
from temporalio.client import Client
from temporalio.service import RPCError, RPCStatusCode

from ..connectors.contracts import (
    AuthorizationRequired,
    ConnectorDenied,
    ConnectorError,
    ConnectorHarness,
)
from ..connectors.errors import (
    AuditUnavailable,
    InvalidArguments,
    RateLimitExceeded,
    UpstreamError,
)
from ..core.access import NotSessionMember, require_member
from ..core.auth import verified_identity
from ..core.models import Identity
from ..core.ports import SessionAudience, TokenVerifier
from ..core.telemetry import audit
from ..genflow.api import create_app
from ..genflow.source_sync import ensure_schedule, remove_schedule, schedule_id
from . import compose, jobwatch
from .compose import Resources
from .correlation import add_correlation
from .health import add_health_routes
from .jobwatch_pg import PostgresJobWatch
from .serve import run_api, run_main
from .settings import Settings

if TYPE_CHECKING:
    from ..connectors.harness import DefaultConnectorHarness
    from ..core.adapters.registry import HostPorts
    from ..realtime import ChannelPolicy
    from ..retrieval.sources import RegisteredSource, SourceRef, SourceService
    from ..speech.store import SegmentStore

    OpenCheck = Callable[[SourceRef, Identity, str], Awaitable[None]]

log = logging.getLogger("aiplane.services.job_api")

REQUIRED = ("config_path", "host_ports_path", "temporal_address", "redis_url")
SYNC_INTERVAL_S = 3600
T = TypeVar("T")

# Why each of these is refused. Accepted: a mirrored link, and for a source administrator a link or
# connector item with assigned access.
_REFUSED_KINDS = {
    "upload": "uploads cannot be registered here: the host cannot check that the caller may open the document",
    "storage": "storage sources have no adapter configured",
}
_REFUSED_MODES = {
    "verify_at_query": "verify_at_query is not offered: access is not checked at query time in this deployment",
}


class LinkOptions(BaseModel):
    model_config = ConfigDict(extra="forbid")

    recursive: bool = True
    include_globs: list[Annotated[str, Field(max_length=200)]] = Field(default_factory=list, max_length=20)
    max_items: int = Field(500, ge=1, le=500)


class SourceCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    kind: str = "link"
    uri: str = Field(min_length=1, max_length=2048)
    connection_id: str | None = None
    access_mode: str = "mirror"
    assigned_principals: list[Annotated[str, Field(min_length=1, max_length=256)]] = Field(
        default_factory=list, max_length=100
    )
    options: LinkOptions = Field(default_factory=LinkOptions)


class AuthorizationComplete(BaseModel):
    model_config = ConfigDict(extra="forbid")

    state: str = Field(min_length=1, max_length=4096)
    code: str = Field(min_length=1, max_length=2048)


# Room for the largest `state` and `code` the model accepts.
_MAX_AUTHORIZATION_BODY = 8192


_CODE = re.compile(r"[a-z_]{1,64}")


def _code(value: str) -> str:
    return value if _CODE.fullmatch(value) else "invalid"  # a caller-typed value must not fail the event


@contextlib.contextmanager
def audited(
    action: str, who: Identity, target: dict[str, str], attributes: dict[str, int | str] | None = None,
    *, denials_only: bool = False,
) -> Iterator[dict[str, str]]:
    """One audit event for the request inside: success, or denied (4xx) / error (5xx) with the status or the route's own code.
    The body adds ids to `target` as it learns them. Nothing the caller typed goes into the event.
    `denials_only`: the service behind the route audits success and its own failures, so the route reports only its refusals."""
    started = time.monotonic()

    def emit(outcome: str, reason: str = "") -> None:
        audit(
            action, tenant_id=who.tenant_id, user_id=who.user_id, target=target, outcome=outcome,  # type: ignore[arg-type]
            reason=reason, attributes=attributes, duration_ms=int((time.monotonic() - started) * 1000),
        )

    try:
        yield target
    except HTTPException as exc:
        if denials_only and exc.status_code >= 500:
            raise
        code = exc.detail if isinstance(exc.detail, str) and _CODE.fullmatch(exc.detail) else f"http_{exc.status_code}"
        emit("denied" if exc.status_code < 500 else "error", code)
        raise
    except Exception as exc:
        if not denials_only:
            emit("error", type(exc).__name__)
        raise
    if not denials_only:
        emit("success")


def bearer_caller(token_verifier: TokenVerifier) -> Callable[..., Awaitable[tuple[Identity, str]]]:
    """Dependency giving the verified identity and the token it came from."""

    async def caller(authorization: str | None = Header(default=None)) -> tuple[Identity, str]:
        if not authorization or not authorization.lower().startswith("bearer "):
            raise HTTPException(401, "missing bearer token")
        token = authorization[7:].strip()
        return await verified_identity(token_verifier, token), token

    return caller


def authorization_router(harness: DefaultConnectorHarness, token_verifier: TokenVerifier) -> APIRouter:
    """The host's signed-in callback page forwards `state` and `code` here; there is no open callback."""
    router = APIRouter(prefix="/v1/connector-authorizations")
    signed_in = Depends(bearer_caller(token_verifier))

    @router.post("", status_code=204)
    async def complete(request: Request, auth: tuple[Identity, str] = signed_in) -> None:
        # Parsed here because FastAPI's own validation error echoes the input, which holds the code.
        refused = HTTPException(400, "invalid_authorization")
        unanswered = HTTPException(502, "the source system did not answer")
        raw = b""
        async for chunk in request.stream():  # counted as it arrives: content-length may be absent or wrong
            raw += chunk
            if len(raw) > _MAX_AUTHORIZATION_BODY:
                raise refused
        try:
            body = AuthorizationComplete.model_validate_json(raw)
        except ValidationError:
            raise refused from None
        try:
            await harness.complete_authorization(auth[0], body.state, body.code)
        except ConnectorDenied:
            raise refused from None
        except UpstreamError as exc:
            raise (refused if exc.status == 400 else unanswered) from None
        except ConnectorError:
            raise unanswered from None

    return router


def transcript_router(
    segments: SegmentStore, token_verifier: TokenVerifier, sessions: SessionAudience | None, policy: ChannelPolicy
) -> APIRouter:
    """The live transcript a client fetches after subscribing to the transcript channel."""
    router = APIRouter(prefix="/v1/sessions")
    signed_in = Depends(bearer_caller(token_verifier))

    @router.get("/{session_id}/transcript")
    async def transcript(session_id: str, auth: tuple[Identity, str] = signed_in) -> dict[str, Any]:
        from ..speech.store import visible_segments

        who = auth[0]
        read = {"segments": 0}
        with audited("transcript.read", who, {"session_id": session_id}, read):
            try:
                await require_member(sessions, who.tenant_id, session_id, who.user_id)
            except NotSessionMember:
                raise HTTPException(403, "not_a_session_member") from None
            except Exception as exc:  # noqa: BLE001 - the host's port; its message may hold anything
                log.warning("session membership not checked tenant=%s error=%s", who.tenant_id, type(exc).__name__)
                raise HTTPException(503, "session membership could not be checked", headers={"Retry-After": "5"}) from None
            if "transcript" not in policy.suffixes_for(who.roles):
                raise HTTPException(403, "no_transcript_channel")
            try:
                rows = await visible_segments(segments, who.tenant_id, session_id)
            except Exception as exc:  # noqa: BLE001 - the store's message may hold row data
                log.warning("transcript not read tenant=%s error=%s", who.tenant_id, type(exc).__name__)
                raise HTTPException(500, "transcript could not be read") from None
            read["segments"] = len(rows)  # the event is written when the block ends, so it sees the count
        return {"segments": [s.model_dump(by_alias=True) for s in rows]}

    return router


def _view(source: RegisteredSource) -> dict[str, Any]:
    ref = source.ref
    return {
        "source_id": source.source_id, "kind": ref.kind, "uri": ref.uri, "connection_id": ref.connection_id,
        "access_mode": ref.access_mode, "collection_id": ref.collection_id,
        "status": source.status, "frozen_at": source.frozen_at, "last_sync_at": source.last_sync_at,
    }


def opening_check(harness: ConnectorHarness) -> OpenCheck:
    """Raises unless the caller can open the source with their own token and connection role."""
    from ..retrieval.sources import ConnectorItemAdapter, ConnectorLinkAdapter

    adapters = {"link": ConnectorLinkAdapter(harness), "connector": ConnectorItemAdapter(harness)}

    async def check(ref: SourceRef, identity: Identity, user_token: str) -> None:
        await adapters[ref.kind].resolve(ref, identity, user_token)

    return check


def source_router(
    service: SourceService, check: OpenCheck, temporal: Client, token_verifier: TokenVerifier,
    admin_roles: frozenset[str],
) -> APIRouter:
    """`check` is `opening_check`. `admin_roles` may register sources with assigned access."""
    from ..retrieval.sources import SourceRef

    router = APIRouter(prefix="/v1/sources")

    # A default, not a local Annotated alias: postponed annotations cannot resolve a local name.
    signed_in = Depends(bearer_caller(token_verifier))

    async def owned(source_id: str, who: Identity) -> RegisteredSource:
        """The caller's own source, or the same 404 whether it is missing or someone else's."""
        try:
            source = await service.get(source_id, who)
        except KeyError:
            source = None
        if source is None or source.registered_by != who.user_id:
            raise HTTPException(404, "source not found")
        return source

    async def opening(call: Awaitable[T]) -> T:
        # Exception text from a connector is never echoed: it may describe the upstream response.
        try:
            return await call
        except AuthorizationRequired as exc:
            raise HTTPException(
                403, {"error": "authorization_required", "authorize_url": exc.authorize_url}
            ) from None
        except (ConnectorDenied, PermissionError):
            raise HTTPException(403, "the link cannot be opened") from None
        except UpstreamError as exc:
            if exc.status in (400, 401, 403, 404, 410):
                raise HTTPException(403, "the link cannot be opened") from None
            raise HTTPException(502, "the source system did not answer") from None
        except RateLimitExceeded:
            raise HTTPException(429, "too many requests to the source system") from None
        except AuditUnavailable:
            raise HTTPException(503, "audit unavailable, try again", headers={"Retry-After": "5"}) from None
        except InvalidArguments:
            raise HTTPException(422, "the link is not valid for this connector") from None
        except ConnectorError:
            raise HTTPException(502, "the source system did not answer") from None
        except ValidationError:
            raise  # a ValueError whose text quotes its input
        except ValueError as exc:  # the source layer's own fixed messages
            raise HTTPException(422, str(exc)) from None

    @router.post("", status_code=201)
    async def create_source(body: SourceCreate, auth: tuple[Identity, str] = signed_in) -> dict[str, Any]:
        attributes = {"kind": _code(body.kind), "access_mode": _code(body.access_mode)}
        with audited("source.registered", auth[0], {}, attributes, denials_only=True):
            return await register(body, auth)

    async def register(body: SourceCreate, auth: tuple[Identity, str]) -> dict[str, Any]:
        who, token = auth
        if reason := _REFUSED_KINDS.get(body.kind) or _REFUSED_MODES.get(body.access_mode):
            raise HTTPException(422, reason)
        assigned = body.access_mode == "assigned"
        if assigned and not admin_roles.intersection(who.roles):
            # The schedule runs as the application, which may see more than this caller.
            raise HTTPException(422, "assigned access needs a source administrator for scheduled sync")
        if body.kind == "connector" and not assigned:
            raise HTTPException(422, "connector items only support assigned access, which scheduled sync limits to source administrators")
        if body.kind not in ("link", "connector") or body.access_mode not in ("mirror", "assigned"):
            raise HTTPException(422, "only links and connector items, mirrored or assigned, are supported")
        ref = SourceRef(
            kind=body.kind, uri=body.uri, connection_id=body.connection_id, access_mode=body.access_mode,
            assigned_principals=body.assigned_principals, options=body.options.model_dump(),
        )
        # A repeat (including a retry after the schedule failed below) reuses the stored source.
        # shortcut: scans the tenant's sources and two concurrent posts can still make two;
        # a unique key in the store fixes both.
        source = next(
            (s for s in await service.list(who)
             if s.registered_by == who.user_id and s.ref == ref and s.frozen_at is None
             and s.status != "removing" and s.schedule_assigned == assigned),
            None,
        )
        if source is None:
            source = await opening(service.register(ref, who, token, schedule_assigned=assigned))
        else:  # the caller may have lost access since; do not restart the sync for them
            await opening(check(ref, who, token))
        try:
            await ensure_schedule(temporal, who.tenant_id, source.source_id, SYNC_INTERVAL_S)
        except (RPCError, RuntimeError) as exc:  # RuntimeError: the lazy client cannot connect
            log.warning("scheduling source %s failed: %s", source.source_id, type(exc).__name__)
            raise HTTPException(503, "registered but not scheduled; send the same request again") from None
        return _view(source)

    @router.get("/{source_id}")
    async def get_source(source_id: str, auth: tuple[Identity, str] = signed_in) -> dict[str, Any]:
        return _view(await owned(source_id, auth[0]))

    @router.post("/{source_id}/sync", status_code=202)
    async def sync_source(source_id: str, auth: tuple[Identity, str] = signed_in) -> dict[str, Any]:
        with audited("source.sync_requested", auth[0], {"source_id": source_id}):
            return await request_sync(source_id, auth[0])

    async def request_sync(source_id: str, who: Identity) -> dict[str, Any]:
        if (await owned(source_id, who)).frozen_at is not None:
            raise HTTPException(409, "source is frozen")
        try:
            await temporal.get_schedule_handle(schedule_id(who.tenant_id, source_id)).trigger()
        except (RPCError, RuntimeError) as exc:
            if not (isinstance(exc, RPCError) and exc.status == RPCStatusCode.NOT_FOUND):
                log.warning("triggering source %s failed: %s", source_id, type(exc).__name__)
                raise HTTPException(503, "sync not requested; send the same request again") from None
            raise HTTPException(409, "source has no sync schedule; register the link again") from None
        return {"source_id": source_id, "requested": "sync"}

    @router.post("/{source_id}/freeze")
    async def freeze_source(source_id: str, auth: tuple[Identity, str] = signed_in) -> dict[str, Any]:
        with audited("source.frozen", auth[0], {"source_id": source_id}, denials_only=True):
            return await freeze(source_id, auth[0])

    async def freeze(source_id: str, who: Identity) -> dict[str, Any]:
        await owned(source_id, who)
        source = await service.freeze(source_id, who)
        try:
            await remove_schedule(temporal, who.tenant_id, source_id)
        except (RPCError, RuntimeError) as exc:
            log.warning("unscheduling source %s failed: %s", source_id, type(exc).__name__)
            raise HTTPException(503, "frozen but still scheduled; send the same request again") from None
        return _view(source)

    return router


async def _build_sources(
    res: Resources, ports: HostPorts
) -> tuple[tuple[SourceService, OpenCheck], DefaultConnectorHarness] | None:
    if res.settings.connector_manifest_dir is None or res.settings.config_path is None:
        return None
    from ..retrieval.sources import InMemorySourceStore, NamespacedIdentityMap
    from ..retrieval.sources.pgstore import PostgresStagingStore
    from ..wiring import build_source_service

    pool = await compose.open_pg_pool(res)
    connectors = await compose.build_connectors(res, compose.build_secret_store(res), pool)
    assert connectors is not None  # the manifest dir is set
    store = PostgresStagingStore(connection_factory=pool.connection) if pool else InMemorySourceStore()
    # No retrieval service: it and the identity map are used only by ingest and sync, which run on
    # the worker, so this process needs no gateway and no access to the chunk tables.
    service = build_source_service(
        connectors.harness, store, None, ports.document_source, NamespacedIdentityMap(),  # type: ignore[arg-type]
        staging=compose.with_staged_bytes_in_s3(res, store) if pool else None,
    )
    return (service, opening_check(connectors.harness)), connectors.harness


async def build_app(
    settings: Settings, *, temporal: Client | None = None,
    sources: tuple[SourceService, OpenCheck] | None = None,
    authorizer: DefaultConnectorHarness | None = None,
) -> tuple[FastAPI, Resources]:
    """Test seams: `temporal` (Temporal has no in-memory stand-in), `sources` and `authorizer`."""
    if settings.mode == "production":
        settings.require(*REQUIRED)
    res = Resources(settings, service="job-api")
    async with compose.closes_on_error(res):
        secrets = compose.build_secret_store(res)
        config = compose.load_platform_config(res)
        compose.check_recipes(config, compose.load_packs(settings))
        ports = await compose.build_host_ports(res, secrets)
        redis = compose.open_redis(res)
        client = temporal if temporal is not None else await compose.connect_temporal(res)
        pool = (res.pg_pool or await compose.open_pg_pool(res)) if settings.pg_url is not None else None
        store = PostgresJobWatch(pool.connection) if pool is not None else None
        on_created = jobwatch.remember(redis, store) if redis is not None else None
        app = create_app(client, ports.token_verifier, config, ports.session_context, on_job_created=on_created)
        if sources is None and authorizer is None and (made := await _build_sources(res, ports)):
            sources, authorizer = made
        if sources is not None:
            admin_roles = frozenset(r.strip() for r in settings.source_admin_roles.split(",") if r.strip())
            app.include_router(source_router(*sources, client, ports.token_verifier, admin_roles))
        if authorizer is not None:
            app.include_router(authorization_router(authorizer, ports.token_verifier))
        if settings.pg_url is not None:
            from ..realtime import ChannelPolicy
            from ..speech.pgstore import PostgresSegmentStore

            pool = res.pg_pool or await compose.open_pg_pool(res)
            assert pool is not None  # pg_url is set
            policy = ChannelPolicy(role_suffixes=config.realtime.role_suffixes)
            app.include_router(transcript_router(
                PostgresSegmentStore(connection_factory=pool.connection), ports.token_verifier,
                ports.session_context, policy,
            ))
        add_health_routes(app, res)
        add_correlation(app, "job-api")
    return app, res


def main() -> None:
    run_main(run_api(build_app, "job-api"))


if __name__ == "__main__":
    main()
