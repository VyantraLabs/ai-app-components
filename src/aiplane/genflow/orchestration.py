"""Deterministic helpers shared by the workflows: bounded fan-out with per-item outcomes, job status.

Why: "one failed item never fails the job" and "bounded parallelism" are the same few lines
in every workflow. Keeping them here (pure Python, no Temporal calls) makes them testable
without a Temporal server.
"""
from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from typing import Generic, TypeVar

from ..core.models import ItemStatus, JobState, JobStatus

T = TypeVar("T")
K = TypeVar("K")


@dataclass
class Outcome(Generic[T]):
    ok: bool = False
    value: T | None = None
    error: str | None = None
    skipped: bool = False  # not started because the job was cancelled


def describe_error(exc: BaseException) -> str:
    """Innermost message of a Temporal ActivityError / ChildWorkflowError chain."""
    seen = 0
    while exc.__cause__ is not None and seen < 8:
        exc = exc.__cause__
        seen += 1
    return (str(exc) or exc.__class__.__name__)[:300]


async def run_bounded(
    items: Sequence[K],
    fn: Callable[[K], Awaitable[T]],
    *,
    limit: int,
    should_stop: Callable[[], bool] = lambda: False,
    on_start: Callable[[K], None] | None = None,
    on_done: Callable[[K, Outcome[T]], None] | None = None,
) -> list[Outcome[T]]:
    """Run fn over items with at most `limit` in flight. Failures become Outcomes, never raise.

    CancelledError is not caught: cancelling the workflow still cancels the fan-out.
    """
    sem = asyncio.Semaphore(max(1, limit))

    async def one(item: K) -> Outcome[T]:
        async with sem:
            if should_stop():
                out: Outcome[T] = Outcome(skipped=True)
            else:
                if on_start:
                    on_start(item)
                try:
                    out = Outcome(ok=True, value=await fn(item))
                except Exception as exc:  # noqa: BLE001 - per-item isolation is the point
                    out = Outcome(error=describe_error(exc))
        if on_done:
            on_done(item, out)
        return out

    return list(await asyncio.gather(*(one(i) for i in items)))


class StatusTracker:
    """Builds the JobStatus served by the workflow `status` query."""

    def __init__(self, job_type: str = "", tenant_id: str = "", job_id: str = ""):
        self.job_type = job_type
        self.tenant_id = tenant_id
        self.job_id = job_id
        self.correlation_id: str | None = None
        self.state: JobState = "queued"
        self.percent = 0
        self.result_refs: list[str] = []
        self._items: dict[str, ItemStatus] = {}
        self.cancelled = False
        self._seq = 0  # workflow state, so it is durable and replay-safe; no cache involved

    def next_seq(self) -> int:
        self._seq += 1
        return self._seq

    def start(self, job_type: str, tenant_id: str, job_id: str, correlation_id: str | None = None) -> None:
        self.job_type, self.tenant_id, self.job_id = job_type, tenant_id, job_id
        self.correlation_id = correlation_id
        self.state = "running"

    def item(self, item_id: str, state: str, error: str | None = None) -> None:
        self._items[item_id] = ItemStatus(item_id=item_id, state=state, error=error)  # type: ignore[arg-type]

    def failed_items(self) -> list[str]:
        return [i.item_id for i in self._items.values() if i.state == "failed"]

    def has_item(self, item_id: str) -> bool:
        return item_id in self._items

    def progress(self, lo: int, hi: int, done: int, total: int) -> int:
        self.percent = max(self.percent, lo + (hi - lo) * done // max(total, 1))
        return self.percent

    def finish(self, produced_any: bool) -> JobState:
        if self.cancelled:
            self.state = "cancelled"
        elif self.failed_items():
            self.state = "completed_with_gaps" if produced_any else "failed"
        else:
            self.state = "completed"
        if self.state != "failed" and not self.cancelled:
            self.percent = 100
        return self.state

    def status(self) -> JobStatus:
        return JobStatus(
            job_id=self.job_id,
            type=self.job_type,
            tenant_id=self.tenant_id,
            state=self.state,
            percent=self.percent,
            items=list(self._items.values()),
            result_refs=list(self.result_refs),
        )

