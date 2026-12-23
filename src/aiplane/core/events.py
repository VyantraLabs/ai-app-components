"""Subject and channel naming. One place, so every component agrees.

Every name has a FIXED TYPE SEGMENT right after the tenant, so a user name and a session name
never collide whatever the ids are (ids cannot contain the separator or fake the segment).

Bus subjects (NATS or any EventBus):   ai.{tenant}.job.{job_id}.{kind}
                                       ai.{tenant}.session.{session_id}.{stream}
                                       ai.{tenant}.audit.{kind}
Client channels (Centrifugo):          {namespace}:{tenant}.session.{session_id}[.{suffix}]
                                       durable:{tenant}.user.{user_id}

Namespaces and their delivery class:
    durable   - history and recovery on (transcript, chat, insights, jobs)
    ephemeral - no history (interim captions, presence, chat tokens)
"""
from __future__ import annotations

import base64
import hashlib

DURABLE_NS = "durable"
EPHEMERAL_NS = "ephemeral"


def _safe(part: str) -> str:
    """Make one id fit a subject or channel segment. Names are one-way: there is no decoder.

    A part of 1..78 printable ASCII characters with none of `. : * > #` that does not start
    with `~` is kept. Any other part becomes `~` plus the first 32 characters of the lowercase,
    unpadded base32 of the SHA-256 of its UTF-8 bytes. An empty part raises ValueError.
    Hosts and clients never build names by hand; they ask this module.
    Centrifugo also reserves `$` (as a channel prefix), `/` (channel patterns in PRO), `*` and `&`, and requires ASCII; the kept set is safe because names always start with `durable:` or `ephemeral:` and the compose pins OSS v6.10.6.
    """
    if not part:
        raise ValueError("an empty id cannot name a subject or channel")
    if (
        len(part) <= 78
        and all("!" <= c <= "~" and c not in ".:*>#" for c in part)
        and part[0] != "~"
    ):
        return part
    digest = hashlib.sha256(part.encode("utf-8", "surrogatepass")).digest()
    return "~" + base64.b32encode(digest).decode().lower()[:32]


encode_id = _safe  # public name for callers that compare against an encoded segment


def subject_parts(subject: str) -> tuple[str, str] | None:
    """(encoded tenant segment, type segment) of a bus subject, or None when it is not `ai.{t}.{type}...`."""
    parts = subject.split(".")
    return (parts[1], parts[2]) if len(parts) >= 4 and parts[0] == "ai" else None


def job_subject(tenant_id: str, job_id: str, kind: str) -> str:
    return f"ai.{_safe(tenant_id)}.job.{_safe(job_id)}.{_safe(kind)}"


def session_subject(tenant_id: str, session_id: str, stream: str) -> str:
    return f"ai.{_safe(tenant_id)}.session.{_safe(session_id)}.{_safe(stream)}"


def audit_subject(tenant_id: str, kind: str) -> str:
    return f"ai.{_safe(tenant_id)}.audit.{_safe(kind)}"


def channel(namespace: str, tenant_id: str, session_id: str, suffix: str | None = None) -> str:
    if namespace not in (DURABLE_NS, EPHEMERAL_NS):
        raise ValueError("unknown channel namespace")
    base = f"{namespace}:{_safe(tenant_id)}.session.{_safe(session_id)}"
    return f"{base}.{_safe(suffix)}" if suffix is not None else base


def user_channel(tenant_id: str, user_id: str) -> str:
    """Per-user durable channel for job notifications."""
    return f"{DURABLE_NS}:{_safe(tenant_id)}.user.{_safe(user_id)}"
