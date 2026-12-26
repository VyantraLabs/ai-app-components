"""Job API: start, inspect, cancel and retry generation jobs. The caller gets a job id at once.

Why: generation never blocks a request. The workflow id is `{tenant}:{type}:{idempotency_key}`,
so a repeated key returns the same job, and tenant isolation rests on that prefix plus a
second check against the tenant recorded in the workflow's own status. The workflow memo records
who a job belongs to: its session, whose members may start, read or steer it, or else its creator.
"""
import logging
import re
from collections.abc import Awaitable, Callable
from datetime import timedelta
from typing import Annotated, Any
from uuid import uuid4

from fastapi import Depends, FastAPI, Header, HTTPException
from pydantic import BaseModel, Field, ValidationError
from temporalio.client import Client, WorkflowExecutionStatus, WorkflowHandle
from temporalio.common import WorkflowIDConflictPolicy, WorkflowIDReusePolicy
from temporalio.exceptions import WorkflowAlreadyStartedError
from temporalio.service import RPCError, RPCStatusCode

from ..core import correlation
from ..core.access import NotSessionMember, require_member
from ..core.auth import verified_identity
from ..core.config import PlatformConfig
from ..core.models import Identity, JobStatus
from ..core.ports import SessionAudience, TokenVerifier
from ..core.telemetry import audit
from .policies import event_job_id, tenant_priority
from .recipes import job_routes, recipes
from .types import (
    ExtractOrGenerateInput,
    MapReduceInput,
    PackIngestInput,
    PerItemInput,
    TranslateInput,
)

_INPUT_MODELS: dict[str, type[BaseModel]] = {
    "PackIngestWorkflow": PackIngestInput,
    "ExtractOrGenerateWorkflow": ExtractOrGenerateInput,
    "MapReduceWorkflow": MapReduceInput,
    "PerItemWorkflow": PerItemInput,
    "TranslateWorkflow": TranslateInput,
}
log = logging.getLogger(__name__)
STATUS_QUERY_TIMEOUT = timedelta(seconds=2)  # the query needs a worker; none may be up
_KEY = re.compile(r"^[A-Za-z0-9._\-]{1,128}$")


class JobCreate(BaseModel):
    type: str
    idempotency_key: str
    session_id: str | None = None
    inputs: dict[str, Any] = Field(default_factory=dict)


class RetryItem(BaseModel):
    item_id: str


def create_app(
    client: Client,
    token_verifier: TokenVerifier,
    config: PlatformConfig,
    sessions: SessionAudience | None,
    on_job_created: Callable[[Identity, str, str | None], Awaitable[None]] | None = None,
) -> FastAPI:
    """`on_job_created(identity, workflow_id, start)` runs after every accepted start, repeats
    included. `identity.session_id` is the job's session, or None for a personal job, whatever the
    token held; `start` is the same for every request for one workflow run and new for the next one
    under a reused id. It is None for a job started before runs recorded it.

    Job events carry no user, so this hook is where a host records who asked. A failure in it
    fails the request after the job exists; the client's retry with the same key runs it again.
    """
    routes, specs = job_routes(config), recipes(config)
    app = FastAPI(title="aiplane genflow jobs")

    async def identity(authorization: str | None = Header(default=None)) -> Identity:
        if not authorization or not authorization.lower().startswith("bearer "):
            raise HTTPException(401, "missing bearer token")
        return await verified_identity(token_verifier, authorization[7:].strip())

    Who = Annotated[Identity, Depends(identity)]

    async def member(who: Identity, session_id: str, refusal: HTTPException) -> None:
        try:
            await require_member(sessions, who.tenant_id, session_id, who.user_id)
        except NotSessionMember:
            raise refusal from None
        except Exception as exc:  # noqa: BLE001 - the host's port; its message may hold anything
            log.warning("session membership not checked tenant=%s error=%s", who.tenant_id, type(exc).__name__)
            raise HTTPException(503, "session membership could not be checked", headers={"Retry-After": "5"}) from None

    def record(
        action: str, who: Identity, job_id: str, session_id: str = "", reason: str = "", *, outcome: str = "success"
    ) -> None:
        """One audit event per request that changes or tries to change a job: ids and codes only."""
        job_type = job_id.removeprefix(f"{who.tenant_id}:").split(":")[0] if job_id.startswith(f"{who.tenant_id}:") else ""
        audit(
            action, tenant_id=who.tenant_id, user_id=who.user_id or None, outcome=outcome, reason=reason,  # type: ignore[arg-type]
            target={"job_id": job_id, **({"session_id": session_id} if session_id else {})},
            attributes={"artifact_type": job_type} if job_type in routes else {},
        )

    async def steered(action: str, job_id: str, who: Identity) -> tuple[WorkflowHandle, JobStatus, str]:
        """`owned_handle` for a route that changes the job; a refusal is audited before it is raised."""
        try:
            handle, status, _, session_id = await owned_handle(job_id, who)
        except HTTPException as exc:
            denied = exc.status_code == 404
            record(action, who, job_id, outcome="denied" if denied else "error", reason="job_not_visible" if denied else "membership_unchecked")
            raise
        return handle, status, session_id

    async def signal(handle: WorkflowHandle, name: str, *args: Any) -> None:
        try:
            await handle.signal(name, *args)
        except RPCError as exc:
            if exc.status == RPCStatusCode.NOT_FOUND:  # the run finished between the status read and the signal
                raise HTTPException(409, "job already finished") from None
            raise

    async def recorded_memo(handle: WorkflowHandle) -> Any:
        return await (await handle.describe()).memo()

    async def recorded_status(handle: WorkflowHandle, job_id: str, who: Identity) -> JobStatus:
        """What the server alone knows of a run (no worker needed): its state, and for a finished
        one the result's state and artifact ids. Items and progress live in the workflow only."""
        job_type = job_id.removeprefix(f"{who.tenant_id}:")
        if job_type.count(":") != 1 or job_type.split(":")[0] not in routes:
            raise HTTPException(404, "job not found")  # the id of another tenant whose id starts with ours
        execution = (await handle.describe(rpc_timeout=STATUS_QUERY_TIMEOUT)).status
        state, percent, refs = "running", 0, []
        if execution == WorkflowExecutionStatus.COMPLETED:
            result = await handle.result(rpc_timeout=STATUS_QUERY_TIMEOUT)
            state, percent = result["state"], 100
            refs = result.get("artifact_ids") or ([result["artifact_id"]] if result.get("artifact_id") else [])
        elif execution == WorkflowExecutionStatus.CANCELED:
            state = "cancelled"
        elif execution != WorkflowExecutionStatus.RUNNING:
            state = "failed"
        return JobStatus(
            job_id=job_id, type=job_type.split(":")[0], tenant_id=who.tenant_id, state=state,  # type: ignore[arg-type]
            percent=percent, result_refs=refs,
        )

    async def owned_handle(job_id: str, who: Identity) -> tuple[WorkflowHandle, JobStatus, bool, str]:
        """Handle for a job the caller may see, or 404. Never reveals that another job exists. The flag
        says the status came from the server's record because the worker's query did not answer."""
        if not job_id.startswith(f"{who.tenant_id}:"):
            raise HTTPException(404, "job not found")
        handle = client.get_workflow_handle(job_id)
        recorded = False
        try:
            status = await handle.query("status", result_type=JobStatus, rpc_timeout=STATUS_QUERY_TIMEOUT)
        except RPCError as exc:
            if exc.status == RPCStatusCode.NOT_FOUND:
                raise HTTPException(404, "job not found") from None
            log.warning("job status query failed, answering from the record tenant=%s status=%s", who.tenant_id, exc.status.name)
            status, recorded = await recorded_status(handle, job_id, who), True
        if status.tenant_id != who.tenant_id:
            raise HTTPException(404, "job not found")
        memo = await recorded_memo(handle)
        if "session_id" not in memo:  # not started here, so who it belongs to is unknown
            raise HTTPException(404, "job not found")
        if memo["session_id"]:
            await member(who, memo["session_id"], HTTPException(404, "job not found"))
        elif not who.user_id or memo.get("user_id") != who.user_id:
            raise HTTPException(404, "job not found")
        return handle, status, recorded, memo["session_id"]

    @app.post("/v1/jobs", status_code=202)
    async def create_job(body: JobCreate, who: Who) -> dict[str, Any]:
        if body.type not in routes:
            raise HTTPException(422, f"unknown job type {body.type!r}; known: {sorted(routes)}")
        if not _KEY.match(body.idempotency_key):
            raise HTTPException(422, "idempotency_key must match [A-Za-z0-9._-]{1,128}")
        fields = {
            **body.inputs,
            "tenant_id": who.tenant_id,  # always from the verified identity, never from the body
            "user_id": who.user_id,
            "session_id": body.session_id or who.session_id,
            "roles": who.roles,
            "correlation_id": correlation.current.get(),  # the header, never the body
            "artifact_type": body.type,  # and from configuration, likewise
            "spec": specs.get(body.type),
            "audience": None,  # only workflows hand one on
        }
        workflow_name, queue = routes[body.type]
        try:
            arg = _INPUT_MODELS[workflow_name].model_validate(fields)
        except ValidationError as exc:
            raise HTTPException(422, exc.errors(include_url=False, include_context=False, include_input=False)) from None
        session_id = arg.session_id or ""
        job_id = f"{who.tenant_id}:{body.type}:{body.idempotency_key}"
        if session_id:
            try:
                await member(who, session_id, HTTPException(403, "not_a_session_member"))
            except HTTPException as exc:
                denied = exc.status_code == 403
                record("job.submitted", who, job_id, session_id, "not_a_session_member" if denied else "membership_unchecked",
                       outcome="denied" if denied else "error")
                raise
        elif not who.user_id:  # a job without a session belongs to its creator alone
            record("job.submitted", who, job_id, outcome="denied", reason="no_user_identity")
            raise HTTPException(403, "no_user_identity")
        if isinstance(arg, TranslateInput) and any(a.session_id for a in arg.artifacts):
            raise HTTPException(422, "session artifacts are translated by the job that made them")
        owner = {"session_id": session_id} if session_id else {"session_id": "", "user_id": who.user_id}
        try:
            await client.start_workflow(
                workflow_name,
                arg,
                id=job_id,
                task_queue=queue,
                memo={**owner, "start": uuid4().hex},  # tells this run from an earlier one of the id
                priority=tenant_priority(who.tenant_id, queue),  # activities and child workflows inherit it
                id_reuse_policy=WorkflowIDReusePolicy.REJECT_DUPLICATE,
                id_conflict_policy=WorkflowIDConflictPolicy.USE_EXISTING,
            )
        except WorkflowAlreadyStartedError:
            pass  # same key again: same job
        recorded = await recorded_memo(client.get_workflow_handle(job_id))
        if any(recorded.get(k) != v for k, v in owner.items()):
            record("job.submitted", who, job_id, session_id, "idempotency_key_in_use", outcome="denied")
            raise HTTPException(409, "idempotency_key is in use by another job")
        if on_job_created is not None:
            await on_job_created(who.model_copy(update={"session_id": session_id or None}), job_id, recorded.get("start"))
        record("job.submitted", who, job_id, session_id)
        return {
            "job_id": job_id,
            "type": body.type,
            "events_job_id": event_job_id(job_id),
            "status_url": f"/v1/jobs/{job_id}",
        }

    @app.get("/v1/jobs/{job_id}")
    async def get_job(job_id: str, who: Who) -> dict[str, Any]:
        _, status, recorded, _ = await owned_handle(job_id, who)
        # `source` appears only on an answer from the server's record; it holds no items or progress
        return {**status.model_dump(mode="json"), "events_job_id": event_job_id(job_id), **({"source": "describe"} if recorded else {})}

    @app.post("/v1/jobs/{job_id}/cancel", status_code=202)
    async def cancel_job(job_id: str, who: Who) -> dict[str, Any]:
        handle, _, session_id = await steered("job.cancelled", job_id, who)
        await signal(handle, "cancel")
        record("job.cancelled", who, job_id, session_id)
        return {"job_id": job_id, "requested": "cancel"}

    @app.post("/v1/jobs/{job_id}/retry-item", status_code=202)
    async def retry_item(
        job_id: str, body: RetryItem, who: Who
    ) -> dict[str, Any]:
        handle, status, session_id = await steered("job.retried", job_id, who)
        if routes.get(status.type, ("",))[0] != "MapReduceWorkflow":
            raise HTTPException(409, "retry-item is supported for map_reduce jobs only")
        if not any(i.item_id == body.item_id and i.state == "failed" for i in status.items):
            raise HTTPException(409, "item is not a failed item of this job")
        await signal(handle, "retry_item", body.item_id)
        record("job.retried", who, job_id, session_id)
        return {"job_id": job_id, "requested": "retry", "item_id": body.item_id}

    return app
