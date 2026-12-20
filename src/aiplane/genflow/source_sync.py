"""Scheduled source sync: one Temporal workflow run per source, started by a Temporal Schedule.

Why: connected sources (SharePoint, Drive, storage) change without anyone calling us. A schedule
per source starts `SourceSyncWorkflow`, which calls the `SourceSyncer` port once; the retrieval
engine behind the port owns the cursor rule (a failed sync leaves the cursor where it was).

Identity: the port takes no user. The adapter behind it runs with the app-only identity an admin
configured for the source's connection, never a user's token, and fails closed (`SyncRefused`)
when that access is refused. A schedule payload therefore cannot choose whose access a sync uses.

Overlap: `SchedulePolicy.overlap = SKIP` stops a tick from starting while the previous run of the
same source is still going. The server appends the scheduled time to the action's workflow id, so
ids alone do not give that guarantee; the schedule does. Start manual syncs with
`ScheduleHandle.trigger()` (it honours the same policy), not with a bare `start_workflow`.
"""
from __future__ import annotations

import asyncio
import hashlib
import json
from datetime import timedelta
from typing import Any, Protocol, runtime_checkable

from pydantic import BaseModel, Field, computed_field
from temporalio import activity, workflow
from temporalio.client import (
    Client,
    Schedule,
    ScheduleActionStartWorkflow,
    ScheduleAlreadyRunningError,
    ScheduleIntervalSpec,
    ScheduleOverlapPolicy,
    SchedulePolicy,
    ScheduleSpec,
    ScheduleUpdate,
)
from temporalio.exceptions import ActivityError, ApplicationError
from temporalio.service import RPCError, RPCStatusCode

with workflow.unsafe.imports_passed_through():
    from ..core.models import JobEvent, JobStatus
    from .activities import GenflowActivities
    from .orchestration import StatusTracker, describe_error
    from .policies import (
        HEARTBEAT_INTERVAL_S,
        INGEST_QUEUE,
        notify_opts,
        source_sync_opts,
        tenant_priority,
    )
    from .types import FinalState
    from .workflows import _with_slot


class SyncOutcome(BaseModel):
    counts: dict[str, int] = Field(default_factory=dict)  # item status -> number of items
    cursor_stored: bool = False
    frozen: bool = False
    warnings: list[str] = Field(default_factory=list)

    @computed_field  # type: ignore[prop-decorator]
    @property
    def failed(self) -> int:
        return self.counts.get("failed", 0)


class SyncRefused(Exception):
    """The sync must not run: access refused, or the source is gone."""


@runtime_checkable
class SourceSyncer(Protocol):
    async def sync(self, tenant_id: str, source_id: str) -> SyncOutcome: ...


class SourceSyncInput(BaseModel):
    tenant_id: str
    source_id: str


class SourceSyncResult(BaseModel):
    state: FinalState
    outcome: SyncOutcome | None = None
    error: str | None = None  # why the sync did not run or did not finish


def schedule_id(tenant_id: str, source_id: str) -> str:
    """Also the workflow id the schedule starts (the server adds the tick time to it).

    Ids are opaque and may contain any separator, so the pair is hashed rather than joined: two
    different pairs can never share a schedule."""
    pair = json.dumps([tenant_id, source_id], separators=(",", ":"))
    return f"source-sync:{hashlib.sha256(pair.encode()).hexdigest()}"


# ====================================================================== activity

class SourceSyncActivities:
    def __init__(self, syncer: SourceSyncer):
        self._syncer = syncer

    @activity.defn
    async def sync_source(self, tenant_id: str, source_id: str) -> SyncOutcome:
        task = asyncio.ensure_future(self._syncer.sync(tenant_id, source_id))
        try:
            while not task.done():
                activity.heartbeat(source_id)
                await asyncio.wait({task}, timeout=HEARTBEAT_INTERVAL_S)
            return task.result()
        except SyncRefused as exc:
            # `from None`: only the reason crosses to the workflow, never the upstream error chain.
            raise ApplicationError(f"sync refused: {exc}", type="SyncRefused", non_retryable=True) from None
        except BaseException:
            task.cancel()
            raise


def source_sync_activities(syncer: SourceSyncer) -> list[Any]:
    """Activities a worker on the ingest queue registers next to `GenflowActivities(...).all()`."""
    return [SourceSyncActivities(syncer).sync_source]


# ====================================================================== workflow

@workflow.defn
class SourceSyncWorkflow:
    def __init__(self) -> None:
        self._t = StatusTracker()

    @workflow.query
    def status(self) -> JobStatus:
        return self._t.status()

    @workflow.run
    async def run(self, inp: SourceSyncInput) -> SourceSyncResult:
        self._t.start("source_sync", inp.tenant_id, workflow.info().workflow_id)
        return await _with_slot(self._t, lambda _: self._run(inp), SourceSyncResult)

    async def _run(self, inp: SourceSyncInput) -> SourceSyncResult:
        t = self._t
        outcome: SyncOutcome | None = None
        error: str | None = None
        try:
            outcome = await workflow.execute_activity_method(
                SourceSyncActivities.sync_source, args=[inp.tenant_id, inp.source_id],
                **source_sync_opts(),
            )
        except ActivityError as exc:
            error = describe_error(exc)
            t.item(inp.source_id, "failed", error)
        else:
            if outcome.failed:
                t.item(inp.source_id, "failed", f"{outcome.failed} item(s) failed")
            else:
                t.item(inp.source_id, "done")
        produced_any = outcome is not None and sum(outcome.counts.values()) > outcome.failed
        state = t.finish(produced_any=produced_any)
        await self._emit(state, outcome, error)
        return SourceSyncResult(state=state, outcome=outcome, error=error)

    async def _emit(self, state: str, outcome: SyncOutcome | None, error: str | None) -> None:
        """Best-effort: a lost progress event must not turn a finished sync into a failure."""
        t = self._t
        event = JobEvent(
            tenant_id=t.tenant_id, job_id=t.job_id, kind="failed" if state == "failed" else "completed",
            percent=t.percent,
            detail={"state": state, "error": error, "outcome": outcome.model_dump() if outcome else None},
        )
        try:
            await workflow.execute_activity_method(
                GenflowActivities.publish_progress, args=[event], **notify_opts()
            )
        except ActivityError as exc:
            workflow.logger.warning("progress event not published: %s", describe_error(exc))


# ====================================================================== schedules

async def ensure_schedule(client: Client, tenant_id: str, source_id: str, interval_s: int) -> None:
    """Create the source's schedule, or change its interval if it exists (and unpause it)."""
    if interval_s <= 0:
        raise ValueError("interval_s must be positive")
    sid = schedule_id(tenant_id, source_id)
    schedule = Schedule(
        action=ScheduleActionStartWorkflow(
            SourceSyncWorkflow.run, SourceSyncInput(tenant_id=tenant_id, source_id=source_id),
            id=sid, task_queue=INGEST_QUEUE, priority=tenant_priority(tenant_id, INGEST_QUEUE),
        ),
        spec=ScheduleSpec(intervals=[ScheduleIntervalSpec(every=timedelta(seconds=interval_s))]),
        policy=SchedulePolicy(overlap=ScheduleOverlapPolicy.SKIP),
    )
    try:
        await client.create_schedule(sid, schedule)
    except ScheduleAlreadyRunningError:
        await client.get_schedule_handle(sid).update(lambda _: ScheduleUpdate(schedule=schedule))


async def remove_schedule(client: Client, tenant_id: str, source_id: str) -> None:
    """Delete the schedule. Call it when a source is frozen: freezing is permanent, so a paused
    schedule would only linger. Removing a schedule that is already gone is the wanted end state."""
    try:
        await client.get_schedule_handle(schedule_id(tenant_id, source_id)).delete()
    except RPCError as exc:
        if exc.status != RPCStatusCode.NOT_FOUND:
            raise
