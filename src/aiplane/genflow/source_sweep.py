"""Hourly orphan sweep: a Temporal Schedule starts `SourceSweepWorkflow` on the ingest queue, and its
one activity calls the sweep of every tenant that has sources.

Why: a crash between indexing and recording an item, or a failed clean-up delete, leaves a hidden
document that nothing names. `SourceService.sweep` removes it, but nothing called it.

Identity: the schedule and the workflow carry no input at all. The activity reads the tenant ids from
the source store and the port runs each sweep as the app-only sync identity, so a payload can neither
name credentials nor choose a tenant. A failing tenant does not stop the others; the run then fails so
the failure shows in Temporal, and the next hourly run (or the retry) sweeps again: sweeping is idempotent.

Overlap: `SKIP`, as for source sync, so a slow sweep is never run twice at once.
"""
from __future__ import annotations

from datetime import timedelta
from typing import Any, Protocol, runtime_checkable

from temporalio import activity, workflow
from temporalio.client import (
    Client,
    Schedule,
    ScheduleActionStartWorkflow,
    ScheduleIntervalSpec,
    ScheduleOverlapPolicy,
    SchedulePolicy,
    ScheduleSpec,
)
from temporalio.common import Priority, RetryPolicy
from temporalio.exceptions import ApplicationError

with workflow.unsafe.imports_passed_through():
    from .activities import _heartbeating
    from .policies import HEARTBEAT_INTERVAL_S, INGEST_QUEUE
    from .source_sync import upsert_schedule

SWEEP_SCHEDULE_ID = "source-sweep"  # one per deployment (Temporal namespace)
SWEEP_INTERVAL = timedelta(hours=1)
CATCHUP_WINDOW = timedelta(minutes=5)  # after downtime run once if the missed tick is recent, else wait


@runtime_checkable
class SourceSweeper(Protocol):
    async def tenants(self) -> list[str]: ...
    async def sweep(self, tenant_id: str) -> None: ...


class SourceSweepActivities:
    def __init__(self, sweeper: SourceSweeper):
        self._sweeper = sweeper

    @activity.defn
    async def sweep_sources(self) -> int:
        """Sweep every tenant; returns how many. Failures leave as class names: upstream messages can
        carry URLs or content, and everything an activity raises is stored in Temporal."""
        return await _heartbeating(self._sweep_all(), "sweep")

    async def _sweep_all(self) -> int:
        tenants = await self._sweeper.tenants()
        failed = 0
        for tenant_id in tenants:
            try:
                await self._sweeper.sweep(tenant_id)
            except Exception as exc:  # noqa: BLE001 - counted, logged by class, raised below
                failed += 1
                activity.logger.warning("source sweep failed for tenant %s: %s", tenant_id, type(exc).__name__)
        if failed:
            raise ApplicationError(f"source sweep failed for {failed} of {len(tenants)} tenants", type="SweepFailed")
        return len(tenants)


def source_sweep_activities(sweeper: SourceSweeper) -> list[Any]:
    """Activities a worker on the ingest queue registers next to `SourceSweepWorkflow`."""
    return [SourceSweepActivities(sweeper).sweep_sources]


@workflow.defn
class SourceSweepWorkflow:
    @workflow.run
    async def run(self) -> int:
        return await workflow.execute_activity_method(
            SourceSweepActivities.sweep_sources,
            start_to_close_timeout=timedelta(minutes=45),
            heartbeat_timeout=timedelta(seconds=max(60, 4 * HEARTBEAT_INTERVAL_S)),
            retry_policy=RetryPolicy(maximum_attempts=3, initial_interval=timedelta(seconds=30)),
        )


async def ensure_sweep_schedule(client: Client, interval: timedelta = SWEEP_INTERVAL) -> None:
    """Create the deployment's sweep schedule, or reset it to this definition (and unpause it) if it exists."""
    schedule = Schedule(
        action=ScheduleActionStartWorkflow(
            SourceSweepWorkflow.run, id=SWEEP_SCHEDULE_ID, task_queue=INGEST_QUEUE,
            priority=Priority(priority_key=3, fairness_key=SWEEP_SCHEDULE_ID),  # no tenant: its own flow
        ),
        spec=ScheduleSpec(intervals=[ScheduleIntervalSpec(every=interval)]),
        policy=SchedulePolicy(overlap=ScheduleOverlapPolicy.SKIP, catchup_window=CATCHUP_WINDOW),
    )
    await upsert_schedule(client, SWEEP_SCHEDULE_ID, schedule)
