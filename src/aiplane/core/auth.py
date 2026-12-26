"""One answer to "who is this token?" for every HTTP API.

A rejected token is 401. A host that cannot say (down, slow, wrong path, junk or empty answer, or a
verifier that fails any other way) is 503 with Retry-After: the caller is not at fault, so it must
not be told to sign in again. Only the exception class name is logged; the host's message may hold
the token or its URL.
"""
from __future__ import annotations

import logging

from fastapi import HTTPException

from . import correlation, telemetry
from .models import Identity
from .ports import TokenVerifier

log = logging.getLogger(__name__)


async def verified_identity(verifier: TokenVerifier, token: str) -> Identity:
    try:
        identity = await verifier.verify(token)
    except PermissionError:  # an OSError subclass: a verifier must raise it only for a rejected token, never for an unreadable key file
        # a rejected token has no trusted tenant: a metric with no attributes, never an audit event
        telemetry.counter("aiplane.auth.rejected").add(1)
        raise HTTPException(401, "invalid token") from None
    except Exception as exc:  # noqa: BLE001 - the host's port; CancelledError is not an Exception
        log.warning("token not checked error=%s", type(exc).__name__)
        identity = None
    # a verifier that answers nothing, or a blank id, must not reach a handler: tenants sharing " " would see each other's data
    if not isinstance(identity, Identity) or not identity.tenant_id.strip() or not identity.user_id.strip():
        raise HTTPException(503, "token could not be checked", headers={"Retry-After": "5"})
    correlation.tenant.set(identity.tenant_id)
    return identity
