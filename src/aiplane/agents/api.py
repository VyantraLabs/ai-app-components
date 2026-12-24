"""HTTP surface for the agent runtime.

Production note: this returns the answer in the response body. In production the host should
return 202 immediately and let the answer stream to the client over the real-time channel
(see AgentDeps.publish and docs/AGENTS.md).
"""
from __future__ import annotations

import logging

import httpx
from fastapi import FastAPI, Header, HTTPException

from ..core.access import NotSessionMember
from ..core.ports import TokenVerifier
from .models import ChatAnswer, ChatTurn
from .runtime import AgentRuntime, MembershipUnavailable

log = logging.getLogger(__name__)
RETRY = {"Retry-After": "5"}  # every 503 here is the host being unreachable: transient


def create_app(runtime: AgentRuntime, token_verifier: TokenVerifier) -> FastAPI:
    app = FastAPI(title="aiplane agents")

    @app.post("/v1/chat/turns", response_model=ChatAnswer)
    async def chat_turn(turn: ChatTurn, authorization: str | None = Header(default=None)) -> ChatAnswer:
        scheme, _, token = (authorization or "").partition(" ")
        if scheme.lower() != "bearer" or not token:
            raise HTTPException(status_code=401, detail="bearer token required")
        try:
            identity = await token_verifier.verify(token)
        except PermissionError as exc:
            raise HTTPException(status_code=401, detail="invalid token") from exc
        except (httpx.HTTPError, ValueError) as exc:  # the host is down or sent junk: not the caller's fault, so not a 401
            log.warning("token not checked error=%s", type(exc).__name__)
            raise HTTPException(status_code=503, detail="token could not be checked", headers=RETRY) from None
        try:
            return await runtime.handle_turn(turn, identity)
        except NotSessionMember:
            raise HTTPException(status_code=403, detail="not_a_session_member") from None
        except MembershipUnavailable as exc:
            log.warning(
                "session membership not checked tenant=%s error=%s",
                identity.tenant_id, type(exc.__cause__).__name__,
            )
            raise HTTPException(status_code=503, detail=str(exc), headers=RETRY) from None
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    return app
