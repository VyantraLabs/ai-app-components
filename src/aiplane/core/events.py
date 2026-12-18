"""Subject and channel naming. One place, so every component agrees.

Bus subjects (NATS or any EventBus):   ai.{tenant}.job.{job_id}.{kind}
                                       ai.{tenant}.session.{session_id}.{stream}
Client channels (Centrifugo):          {namespace}:{tenant}.{session_id}[.{suffix}]

Namespaces and their delivery class:
    durable   - history and recovery on (transcript, chat, slides, insights, jobs)
    ephemeral - no history (interim captions, presence, chat tokens)
"""
from __future__ import annotations

DURABLE_NS = "durable"
EPHEMERAL_NS = "ephemeral"


def _safe(part: str) -> str:
    if not part or any(c in part for c in " .:*>#"):
        raise ValueError(f"id not usable in a subject or channel: {part!r}")
    return part


def job_subject(tenant_id: str, job_id: str, kind: str) -> str:
    return f"ai.{_safe(tenant_id)}.job.{_safe(job_id)}.{_safe(kind)}"


def session_subject(tenant_id: str, session_id: str, stream: str) -> str:
    return f"ai.{_safe(tenant_id)}.session.{_safe(session_id)}.{_safe(stream)}"


def channel(namespace: str, tenant_id: str, session_id: str, suffix: str | None = None) -> str:
    base = f"{namespace}:{_safe(tenant_id)}.{_safe(session_id)}"
    return f"{base}.{_safe(suffix)}" if suffix else base


def user_channel(tenant_id: str, user_id: str) -> str:
    """Per-user durable channel for job notifications."""
    return f"{DURABLE_NS}:{_safe(tenant_id)}.user.{_safe(user_id)}"
