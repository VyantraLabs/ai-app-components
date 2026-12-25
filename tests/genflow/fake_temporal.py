"""A fake Temporal client with just the methods the job API uses."""
from __future__ import annotations

from types import SimpleNamespace
from typing import Any

from temporalio.client import WorkflowExecutionStatus
from temporalio.exceptions import WorkflowAlreadyStartedError
from temporalio.service import RPCError, RPCStatusCode

from aiplane.core.models import ItemStatus, JobStatus


class FakeHandle:
    def __init__(self, client: FakeTemporalClient, workflow_id: str):
        self.client, self.id = client, workflow_id

    async def query(self, name: str, *, result_type: Any = None, **_: Any) -> Any:
        rec = self.client.workflows.get(self.id)
        if rec is None:
            raise RPCError("workflow not found", RPCStatusCode.NOT_FOUND, b"")
        assert name == "status"
        if self.client.query_down:  # no worker up: the query waits until the caller gives up
            raise RPCError("deadline exceeded", RPCStatusCode.DEADLINE_EXCEEDED, b"")
        return rec["status"]

    async def describe(self, **_: Any) -> Any:
        rec = self.client.workflows[self.id]
        memo = rec["memo"]

        async def read() -> dict[str, Any]:  # as WorkflowExecutionDescription.memo()
            return dict(memo)

        return SimpleNamespace(memo=read, status=rec.get("execution_status", WorkflowExecutionStatus.RUNNING))

    async def result(self, **_: Any) -> Any:
        return self.client.workflows[self.id]["result"]

    async def signal(self, name: str, arg: Any = None, **_: Any) -> None:
        if self.client.workflows[self.id].get("closed"):  # as the server answers a signal to a finished run
            raise RPCError("workflow execution already completed", RPCStatusCode.NOT_FOUND, b"")
        self.client.workflows[self.id]["signals"].append((name, arg))


class FakeTemporalClient:
    def __init__(self) -> None:
        self.workflows: dict[str, dict[str, Any]] = {}
        self.schedules: dict[str, Any] = {}
        self.start_calls: list[dict[str, Any]] = []
        self.query_down = False

    async def start_workflow(self, workflow: str, arg: Any, *, id: str, task_queue: str, **kw: Any):
        self.start_calls.append({"workflow": workflow, "arg": arg, "id": id,
                                 "task_queue": task_queue, **kw})
        if id in self.workflows:
            raise WorkflowAlreadyStartedError(id, workflow)
        job_type = id.split(":")[1] if id.count(":") >= 2 else "x"
        self.workflows[id] = {
            "arg": arg, "signals": [], "memo": dict(kw.get("memo") or {}),
            "status": JobStatus(job_id=id, type=job_type, tenant_id=arg.tenant_id, state="running"),
        }
        return FakeHandle(self, id)

    async def create_schedule(self, schedule_id: str, schedule: Any, **_: Any) -> None:
        self.schedules[schedule_id] = schedule

    def get_workflow_handle(self, workflow_id: str, **_: Any) -> FakeHandle:
        return FakeHandle(self, workflow_id)

    def set_failed_item(self, workflow_id: str, item_id: str) -> None:
        self.workflows[workflow_id]["status"].items.append(
            ItemStatus(item_id=item_id, state="failed", error="x"))
