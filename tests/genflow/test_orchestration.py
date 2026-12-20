"""Bounded fan-out, per-item failure capture and status tracking, with plain asyncio."""
from __future__ import annotations

import asyncio
from datetime import timedelta

from temporalio.exceptions import ActivityError, ApplicationError, RetryState

from aiplane.genflow.orchestration import StatusTracker, describe_error, run_bounded
from aiplane.genflow.policies import parse_opts
from aiplane.retrieval import ParseLimitExceeded


async def test_run_bounded_never_exceeds_limit_and_isolates_failures():
    active = peak = 0

    async def fn(n: int) -> int:
        nonlocal active, peak
        active += 1
        peak = max(peak, active)
        await asyncio.sleep(0.01)
        active -= 1
        if n == 3:
            raise RuntimeError("boom 3")
        return n * 2

    out = await run_bounded(list(range(10)), fn, limit=3)
    assert peak == 3
    assert [o.value for o in out if o.ok] == [n * 2 for n in range(10) if n != 3]
    assert out[3].error == "boom 3" and not out[3].ok


async def test_run_bounded_skips_after_stop_and_reports_callbacks():
    stop = False
    started, done = [], []

    async def fn(n: int) -> int:
        nonlocal stop
        if n == 1:
            stop = True
        return n

    out = await run_bounded(
        [0, 1, 2, 3], fn, limit=1, should_stop=lambda: stop,
        on_start=started.append, on_done=lambda i, o: done.append((i, o.skipped)),
    )
    assert [o.skipped for o in out] == [False, False, True, True]
    assert started == [0, 1] and done == [(0, False), (1, False), (2, True), (3, True)]


async def test_cancellation_propagates():
    async def fn(_):
        await asyncio.sleep(10)

    task = asyncio.ensure_future(run_bounded([1, 2], fn, limit=2))
    await asyncio.sleep(0.01)
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        return
    raise AssertionError("CancelledError was swallowed")


def test_describe_error_unwraps_activity_error():
    inner = ApplicationError("schema broke", type="SchemaValidationFailed", non_retryable=True)
    outer = ActivityError(
        "Activity task failed", scheduled_event_id=1, started_event_id=2, identity="w",
        activity_type="x", activity_id="1", retry_state=RetryState.NON_RETRYABLE_FAILURE,
    )
    outer.__cause__ = inner
    assert describe_error(outer) == "SchemaValidationFailed: schema broke"


def test_status_tracker_final_states():
    t = StatusTracker()
    t.start("insights", "t1", "t1:insights:k")
    t.item("a", "done")
    assert t.finish(True) == "completed" and t.percent == 100
    t.item("b", "failed", "x")
    assert t.finish(True) == "completed_with_gaps"
    assert t.finish(False) == "failed" and t.status().state == "failed"
    t.cancelled = True
    assert t.finish(True) == "cancelled"
    s = t.status()
    assert s.tenant_id == "t1" and s.job_id == "t1:insights:k" and len(s.items) == 2


def test_progress_is_monotonic():
    t = StatusTracker()
    assert t.progress(10, 40, 1, 2) == 25
    assert t.progress(10, 40, 0, 2) == 25


def test_a_file_over_the_parse_limits_is_not_parsed_again():
    # Temporal names an activity's failure after the exception class
    assert ParseLimitExceeded.__name__ in parse_opts()["retry_policy"].non_retryable_error_types


def test_parsing_may_queue_behind_a_full_worker_for_a_parse_slot():
    # 100 activities by default, 2 parse slots, 60 s each
    assert parse_opts()["start_to_close_timeout"] > timedelta(seconds=100 / 2 * 60)
    assert parse_opts()["heartbeat_timeout"] <= timedelta(seconds=60)


def test_a_backlog_never_fails_a_queued_parse():
    # one tenant's backlog must not permanently fail another tenant's documents
    assert not {"schedule_to_start_timeout", "schedule_to_close_timeout"} & set(parse_opts())
