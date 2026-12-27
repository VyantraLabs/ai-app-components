"""Scheduled source sync: one Temporal workflow run per source, started by a Temporal Schedule.

Why: connected sources (SharePoint, Drive, storage) change without anyone calling us. A schedule
per source starts `SourceSyncWorkflow`, which calls the `SourceSyncer` port once; the retrieval
engine behind the port owns the cursor rule (a failed sync leaves the cursor where it was).

Identity: the port takes no user. The adapter behind it runs with the app-only identity an admin
configured for the source's connection, never a user's token, and fails closed (`SyncRefused`)
when that access is refused. A schedule payload therefore cannot choose whose access a sync uses.

Steps: the workflow plans the run, then per item stages (fetch), parses (on the parse queue) and
commits, then finishes. Items move through rows the retrieval engine keeps; the workflow carries only
ids, item keys and counters, and continues as new every `SYNC_PAGE` items so its history stays small.
Runs started before this existed replay through the single `sync_source` activity.

Overlap: `SchedulePolicy.overlap = SKIP` stops a tick from starting while the previous run of the
same source is still going. The server appends the scheduled time to the action's workflow id, so
ids alone do not give that guarantee; the schedule does. Start manual syncs with
`ScheduleHandle.trigger()` (it honours the same policy), not with a bare `start_workflow`.
"""
from __future__ import annotations

import asyncio
import hashlib
import importlib.util
import json
from collections.abc import Awaitable
from datetime import timedelta
from typing import Any, Literal, Protocol, TypeVar, runtime_checkable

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
    from .activities import GenflowActivities, _heartbeating
    from .orchestration import Outcome, StatusTracker, describe_error, run_bounded
    from .policies import (
        HEARTBEAT_INTERVAL_S,
        INGEST_QUEUE,
        index_opts,
        io_opts,
        notify_opts,
        parse_opts,
        plan_sync_opts,
        source_sync_opts,
        stage_sync_opts,
        tenant_priority,
    )
    from .types import FinalState
    from .workflows import _act, _with_slot

STOPPED = ("frozen", "removed", "superseded")  # an item's detail when the source no longer takes this run's work
SYNC_PAGE = 200  # items listed per page, and handled per workflow run before it continues as new
T = TypeVar("T")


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


class SyncPlanned(BaseModel):
    """What the plan step found: how many items need work, and how many to run at once."""
    status: Literal["planned", "frozen"]
    count: int = 0
    concurrency: int = 1
    warnings: list[str] = Field(default_factory=list)


class PlannedKey(BaseModel):
    item_key: str
    action: Literal["index", "access", "delete"]


class SyncStep(BaseModel):
    """"staged": parse and commit come next. Anything else is the item's final status; "unchanged"
    with a detail in STOPPED means the source stopped the run."""
    status: str
    detail: str = ""


@runtime_checkable
class SourceSyncer(Protocol):
    """`owner` is the run's workflow id. After another run took the source over, the steps change nothing."""

    async def sync(self, tenant_id: str, source_id: str) -> SyncOutcome: ...
    async def plan(self, tenant_id: str, source_id: str, owner: str) -> SyncPlanned: ...
    async def next_items(
        self, tenant_id: str, source_id: str, owner: str, after: str | None, limit: int
    ) -> list[PlannedKey]: ...
    async def stage(self, tenant_id: str, source_id: str, owner: str, item_key: str) -> SyncStep: ...
    async def commit(self, tenant_id: str, source_id: str, owner: str, item_key: str) -> SyncStep: ...
    async def finish(self, tenant_id: str, source_id: str, owner: str) -> SyncOutcome: ...


class SourceSyncInput(BaseModel):
    tenant_id: str
    source_id: str
    # carried by continue-as-new; `planned` is None until the plan step ran
    planned: int | None = None
    after: str | None = None
    done: int = 0
    concurrency: int = 1
    warnings: list[str] = Field(default_factory=list)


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
    def __init__(self, syncer: SourceSyncer, concurrency: int = 4):
        self._syncer = syncer
        self._concurrency = concurrency

    @activity.defn
    async def sync_source(self, tenant_id: str, source_id: str) -> SyncOutcome:
        if importlib.util.find_spec("docling") is None:  # a run from before T51 on a pod that cannot parse
            raise ApplicationError(
                "sync refused: this run predates per-item sync and this pod cannot parse; restart the sync",
                type="SyncRefused", non_retryable=True,
            )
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

    @staticmethod
    async def _step(work: Awaitable[T], source_id: str) -> T:
        """Heartbeat while `work` runs. Errors leave as their class name: upstream messages can carry
        URLs, tokens or file content, and everything an activity raises is stored in Temporal."""
        try:
            return await _heartbeating(work, source_id)
        except SyncRefused as exc:
            raise ApplicationError(f"sync refused: {exc}", type="SyncRefused", non_retryable=True) from None
        except Exception as exc:  # noqa: BLE001 - re-raised below, class name only
            raise ApplicationError(type(exc).__name__, type=type(exc).__name__) from None

    @activity.defn
    async def plan_sync(self, tenant_id: str, source_id: str) -> SyncPlanned:
        owner = activity.info().workflow_id
        plan = await self._step(self._syncer.plan(tenant_id, source_id, owner), source_id)
        return plan.model_copy(update={"concurrency": self._concurrency})

    @activity.defn
    async def next_sync_items(self, tenant_id: str, source_id: str, after: str | None) -> list[PlannedKey]:
        owner = activity.info().workflow_id
        return await self._step(self._syncer.next_items(tenant_id, source_id, owner, after, SYNC_PAGE), source_id)

    @activity.defn
    async def stage_sync_item(self, tenant_id: str, source_id: str, item_key: str) -> SyncStep:
        owner = activity.info().workflow_id
        return await self._step(self._syncer.stage(tenant_id, source_id, owner, item_key), source_id)

    @activity.defn
    async def commit_sync_item(self, tenant_id: str, source_id: str, item_key: str) -> SyncStep:
        owner = activity.info().workflow_id
        return await self._step(self._syncer.commit(tenant_id, source_id, owner, item_key), source_id)

    @activity.defn
    async def finish_sync(self, tenant_id: str, source_id: str) -> SyncOutcome:
        owner = activity.info().workflow_id
        return await self._step(self._syncer.finish(tenant_id, source_id, owner), source_id)


def source_sync_activities(syncer: SourceSyncer, concurrency: int = 4) -> list[Any]:
    """Activities a worker on the ingest queue registers next to `GenflowActivities(...).all()`.
    The parse step, `GenflowActivities.parse_sync_item`, is part of `all()` and runs on the parse queue."""
    a = SourceSyncActivities(syncer, concurrency)
    return [a.sync_source, a.plan_sync, a.next_sync_items, a.stage_sync_item, a.commit_sync_item, a.finish_sync]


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
        # patched: a history recorded before per-item steps replays through the single activity
        if workflow.patched("t51-source-sync-items"):
            return await self._run_items(inp)
        return await self._run_single(inp)

    async def _run_items(self, inp: SourceSyncInput) -> SourceSyncResult:
        t, tenant, source = self._t, inp.tenant_id, inp.source_id
        planned, k, warnings, after, done = inp.planned, inp.concurrency, list(inp.warnings), inp.after, inp.done
        stopped = False

        def settled(planned_key: PlannedKey, out: Outcome[SyncStep]) -> None:
            nonlocal stopped, done
            if out.skipped:  # never started: not progress
                return
            done += 1
            if out.ok and out.value is not None and out.value.status == "unchanged" and out.value.detail in STOPPED:
                stopped = True
            elif not out.ok and not out.skipped:
                t.item(planned_key.item_key, "failed", out.error)
            t.progress(0, 95, done, planned or 1)

        async def one_item(planned_key: PlannedKey) -> SyncStep:
            key = planned_key.item_key
            if planned_key.action != "delete":
                step = await _act(SourceSyncActivities.stage_sync_item, [tenant, source, key], stage_sync_opts())
                if step.status != "staged":
                    return step
                await _act(GenflowActivities.parse_sync_item, [tenant, source, key], parse_opts())
            return await _act(SourceSyncActivities.commit_sync_item, [tenant, source, key], index_opts())

        try:
            if planned is None:
                plan = await _act(SourceSyncActivities.plan_sync, [tenant, source], plan_sync_opts())
                if plan.status == "frozen":
                    return await self._end(source, SyncOutcome(frozen=True), None)
                planned, k, warnings = plan.count, plan.concurrency, plan.warnings
            handled = 0
            while page := await _act(SourceSyncActivities.next_sync_items, [tenant, source, after], io_opts()):
                await run_bounded(page, one_item, limit=k, should_stop=lambda: stopped, on_done=settled)
                after, handled = page[-1].item_key, handled + len(page)
                if stopped or len(page) < SYNC_PAGE:
                    break
                if handled >= SYNC_PAGE or workflow.info().is_continue_as_new_suggested():
                    # the job slot stays held: continue-as-new is not an error, so _with_slot releases nothing
                    workflow.continue_as_new(SourceSyncInput(
                        tenant_id=tenant, source_id=source, planned=planned, after=after, done=done,
                        concurrency=k, warnings=warnings,
                    ))
            outcome = await _act(SourceSyncActivities.finish_sync, [tenant, source], io_opts())
        except ActivityError as exc:
            error = describe_error(exc)
            t.item(source, "failed", error)
            return await self._end(source, None, error)
        outcome.warnings = [*warnings, *outcome.warnings]
        return await self._end(source, outcome, None)

    async def _end(self, source_id: str, outcome: SyncOutcome | None, error: str | None) -> SourceSyncResult:
        t = self._t
        # a frozen run leaves its unstarted items unfinished: they are not failures
        if outcome and outcome.failed and not outcome.frozen and not t.failed_items():
            t.item(source_id, "failed", f"{outcome.failed} item(s) failed")
        produced_any = outcome is not None and sum(outcome.counts.values()) > outcome.failed
        state = t.finish(produced_any=produced_any)
        await self._emit(state, outcome, error)
        return SourceSyncResult(state=state, outcome=outcome, error=error)

    async def _run_single(self, inp: SourceSyncInput) -> SourceSyncResult:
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
            percent=t.percent, seq=t.next_seq(),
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
    await upsert_schedule(client, sid, schedule)


async def upsert_schedule(client: Client, sid: str, schedule: Schedule) -> None:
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
