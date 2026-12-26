"""Audit from inside an activity, with an event id that is the same on every retry.

Why: an activity runs at least once, so its audit event must carry a deterministic id
(sha256(workflow_id|activity_id|action)) that a bus or a sink can use to drop a repeat.
Workflow code never calls this: a replay would emit again.
"""
from __future__ import annotations

import hashlib
from collections.abc import Mapping
from typing import Literal

from temporalio import activity

from ..core import correlation, telemetry


def audit(
    action: str,
    *,
    tenant_id: str,
    user_id: str | None = None,
    target: Mapping[str, str] | None = None,
    outcome: Literal["success", "denied", "error"] = "success",
    reason: str = "",
    attributes: Mapping[str, int | float | bool | str] | None = None,
    key: str = "",
) -> None:
    """`key` tells apart several events of one action in one activity attempt (a model call)."""
    emitter = telemetry._emitter  # shortcut: telemetry.audit() takes no event_id; ask the core lane for one
    if emitter is None:
        return
    try:
        extra: dict[str, str] = {}
        if activity.in_activity():
            info = activity.info()
            parts = [info.workflow_id, info.activity_id, action, *([key] if key else [])]
            extra["event_id"] = hashlib.sha256("|".join(parts).encode()).hexdigest()
        trace_id, span_id = correlation.trace_ids()
        emitter.emit(telemetry.AuditEvent(
            tenant_id=tenant_id, user_id=user_id, service=telemetry._service, action=action,
            target={k: v[:256] for k, v in (target or {}).items()}, outcome=outcome, reason=reason,
            attributes=dict(attributes or {}), correlation_id=correlation.current.get(),
            trace_id=trace_id, span_id=span_id, **extra,
        ))
    except Exception as exc:  # noqa: BLE001 - auditing never fails the activity; the class name only
        telemetry.counter("aiplane.audit.invalid").add(1)
        telemetry.log.warning("audit event not emitted action=%s error=%s", action, type(exc).__name__)
