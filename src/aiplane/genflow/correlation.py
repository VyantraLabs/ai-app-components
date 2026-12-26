"""Temporal interceptor: the correlation id in a workflow's input reaches its activities (and so
their logs and audit records) in a header. Child workflows carry it in their own input.
"""
from __future__ import annotations

import asyncio
import time
from typing import Any

from temporalio import activity, workflow
from temporalio.worker import (
    ActivityInboundInterceptor,
    ExecuteActivityInput,
    ExecuteWorkflowInput,
    Interceptor,
    StartActivityInput,
    WorkflowInboundInterceptor,
    WorkflowInterceptorClassInput,
    WorkflowOutboundInterceptor,
)

from ..core import correlation, telemetry

_HEADER = "aiplane-correlation-id"


class _Outbound(WorkflowOutboundInterceptor):
    def start_activity(self, input: StartActivityInput) -> Any:
        if value := correlation.current.get():
            payload = workflow.payload_converter().to_payloads([value])[0]
            input.headers = {**input.headers, _HEADER: payload}
        return super().start_activity(input)


class _Inbound(WorkflowInboundInterceptor):
    def init(self, outbound: WorkflowOutboundInterceptor) -> None:
        super().init(_Outbound(outbound))

    async def execute_workflow(self, input: ExecuteWorkflowInput) -> Any:
        correlation.current.set(getattr(input.args[0], "correlation_id", None) if input.args else None)
        return await super().execute_workflow(input)


def _tenant_of(args: list[Any]) -> str | None:
    """The tenant is the first argument, or a field of it (an artifact, an event); Temporal may hand over a dict."""
    first = args[0] if args else None
    found = first.get("tenant_id") if isinstance(first, dict) else first if isinstance(first, str) else getattr(first, "tenant_id", None)
    return found if isinstance(found, str) and found else None


class _Activity(ActivityInboundInterceptor):
    async def execute_activity(self, input: ExecuteActivityInput) -> Any:
        payload = input.headers.get(_HEADER)
        value = activity.payload_converter().from_payloads([payload])[0] if payload else None
        if value is not None and not correlation.valid(value):  # workflows can be started directly
            value = None
        token = correlation.current.set(value)
        tenant_token = correlation.tenant.set(_tenant_of(list(input.args)))
        started, outcome = time.monotonic(), "success"
        try:
            return await super().execute_activity(input)
        except asyncio.CancelledError:
            outcome = "cancelled"
            raise
        except BaseException:
            outcome = "error"
            raise
        finally:
            info = activity.info()  # the names come from the worker's registrations, never from an input
            telemetry.histogram("aiplane.activity.duration", "s").record(
                time.monotonic() - started, {"activity": info.activity_type, "queue": info.task_queue, "outcome": outcome}
            )
            correlation.tenant.reset(tenant_token)
            correlation.current.reset(token)


class CorrelationInterceptor(Interceptor):
    def intercept_activity(self, next: ActivityInboundInterceptor) -> ActivityInboundInterceptor:
        return _Activity(next)

    def workflow_interceptor_class(
        self, input: WorkflowInterceptorClassInput
    ) -> type[WorkflowInboundInterceptor]:
        return _Inbound
