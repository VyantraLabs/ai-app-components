"""HTTP surface for the agent runtime.

Production note: this returns the answer in the response body. In production the host should
return 202 immediately and let the answer stream to the client over the real-time channel
(see AgentDeps.publish and docs/AGENTS.md).
"""
from __future__ import annotations

from fastapi import FastAPI, Header, HTTPException

from ..core.ports import TokenVerifier
from .models import ChatAnswer, ChatTurn
from .runtime import AgentRuntime


def create_app(runtime: AgentRuntime, token_verifier: TokenVerifier) -> FastAPI:
    app = FastAPI(title="aiplane agents")

    @app.post("/v1/chat/turns", response_model=ChatAnswer)
    async def chat_turn(turn: ChatTurn, authorization: str | None = Header(default=None)) -> ChatAnswer:
        scheme, _, token = (authorization or "").partition(" ")
        if scheme.lower() != "bearer" or not token:
            raise HTTPException(status_code=401, detail="bearer token required")
        try:
            identity = await token_verifier.verify(token)
        except Exception as exc:
            raise HTTPException(status_code=401, detail="invalid token") from exc
        try:
            return await runtime.handle_turn(turn, identity)
        except KeyError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    return app
