"""Temporal interceptor: the correlation id in a workflow's input reaches its activities (and so
their logs and audit records) in a header. Child workflows carry it in their own input.
"""
from __future__ import annotations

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

from ..core import correlation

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


class _Activity(ActivityInboundInterceptor):
    async def execute_activity(self, input: ExecuteActivityInput) -> Any:
        payload = input.headers.get(_HEADER)
        value = activity.payload_converter().from_payloads([payload])[0] if payload else None
        if value is not None and not correlation.valid(value):  # workflows can be started directly
            value = None
        token = correlation.current.set(value)
        try:
            return await super().execute_activity(input)
        finally:
            correlation.current.reset(token)


class CorrelationInterceptor(Interceptor):
    def intercept_activity(self, next: ActivityInboundInterceptor) -> ActivityInboundInterceptor:
        return _Activity(next)

    def workflow_interceptor_class(
        self, input: WorkflowInterceptorClassInput
    ) -> type[WorkflowInboundInterceptor]:
        return _Inbound
