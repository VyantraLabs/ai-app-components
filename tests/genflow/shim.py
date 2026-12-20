"""Runs workflow code in-process by replacing the `workflow` module the workflows use.

Why: no Temporal test server can be downloaded in this environment, yet the orchestration
(fan-out, per-item failure, retry_item, cancel) must still be exercised. The shim executes
activities for real through ActivityEnvironment, honours the retry policy's attempt limit and
non-retryable types, and runs child workflows in-process. It does NOT check determinism or
sandbox restrictions; only a real Temporal worker does.
"""
from __future__ import annotations

import asyncio
import contextvars
import dataclasses
import logging
from datetime import UTC, datetime
from types import SimpleNamespace

from temporalio.exceptions import ActivityError, ApplicationError, RetryState
from temporalio.testing import ActivityEnvironment

import aiplane.genflow.workflows as wf_module
from aiplane.genflow.activities import GenflowActivities
from aiplane.genflow.policies import INTERACTIVE_QUEUE

_NO = object()


class ContinuedAsNew(BaseException):  # like temporalio's ContinueAsNewError, it is not an Exception
    def __init__(self, arg):
        self.arg = arg
_parent: contextvars.ContextVar[object] = contextvars.ContextVar("parent", default=None)


class WorkflowShim:
    def __init__(self, acts: GenflowActivities, workflow_id: str = "t1:test:key", unlimited_cap: int = 3):
        self.acts = acts
        self.workflow_id = workflow_id
        self.unlimited_cap = unlimited_cap
        self.logger = logging.getLogger("shim")
        self.attempts: dict[str, int] = {}
        self.on_attempt = None  # callable(method_name, attempt) for tests
        self.task_queue = INTERACTIVE_QUEUE
        self.client = None  # what activity.client() returns
        self.unpatched: set[str] = set()  # patch ids a history recorded before the patch replays without
        self.suggest_continue_as_new = False
        self.calls: list[tuple[str, list, str]] = []  # (activity name, arguments, task queue)
        self.results: list[tuple[str, object]] = []

    def info(self):
        return SimpleNamespace(
            workflow_id=self.workflow_id, task_queue=self.task_queue, parent=_parent.get(),
            is_continue_as_new_suggested=lambda: self.suggest_continue_as_new,
        )

    def patched(self, patch_id):
        return patch_id not in self.unpatched  # new executions have every patch

    def continue_as_new(self, arg=_NO, **_):
        raise ContinuedAsNew(arg)

    def now(self):
        return datetime.now(UTC)

    async def wait_condition(self, fn, *, timeout=None, **_):
        end = None if timeout is None else asyncio.get_running_loop().time() + timeout.total_seconds()
        while not fn():
            if end is not None and asyncio.get_running_loop().time() >= end:
                raise TimeoutError
            await asyncio.sleep(0.005)

    async def execute_activity_method(self, method, arg=_NO, *, args=(), retry_policy=None, task_queue=None, **_):
        name = method.__name__
        call_args = [arg] if arg is not _NO else list(args)
        limit = (retry_policy.maximum_attempts if retry_policy else 1) or self.unlimited_cap
        non_retry_types = set(retry_policy.non_retryable_error_types or []) if retry_policy else set()
        attempt = 0
        while True:
            attempt += 1
            self.attempts[name] = self.attempts.get(name, 0) + 1
            self.calls.append((name, call_args, task_queue or self.task_queue))
            if self.on_attempt:
                self.on_attempt(name, attempt)
            env = ActivityEnvironment(client=self.client)
            env.info = dataclasses.replace(env.info, workflow_id=self.workflow_id)
            try:
                result = await env.run(getattr(self.acts, name), *call_args)
                self.results.append((name, result))
                return result
            except Exception as exc:
                if isinstance(exc, ApplicationError) and exc.next_retry_delay is not None:
                    await asyncio.sleep(0.005)  # the server would wait; such retries are unlimited
                    attempt -= 1
                    continue
                final = (
                    isinstance(exc, ApplicationError)
                    and (exc.non_retryable or exc.type in non_retry_types)
                ) or attempt >= limit
                if final:
                    raise ActivityError(
                        f"Activity task failed: {exc}", scheduled_event_id=1, started_event_id=2,
                        identity="shim", activity_type=name, activity_id="1",
                        retry_state=RetryState.MAXIMUM_ATTEMPTS_REACHED,
                    ) from exc

    async def execute_child_workflow(self, run_method, arg, *, id=None, task_queue=None, **_):
        cls = getattr(wf_module, run_method.__qualname__.split(".")[0])
        token = _parent.set(self.workflow_id)
        try:
            return await cls().run(arg)  # shares this shim, so info() reports the parent id
        finally:
            _parent.reset(token)


async def run_continuing(shim: WorkflowShim, make, inp):
    """Run a workflow to its end, starting a new run (new instance, same shim) at each continue-as-new.
    Returns (result, number of runs)."""
    runs = 0
    while True:
        runs += 1
        try:
            return await make().run(inp), runs
        except ContinuedAsNew as nxt:
            inp = nxt.arg


def install(monkeypatch, acts: GenflowActivities, workflow_id: str = "t1:test:key") -> WorkflowShim:
    shim = WorkflowShim(acts, workflow_id)
    monkeypatch.setattr(wf_module, "workflow", shim)
    return shim
