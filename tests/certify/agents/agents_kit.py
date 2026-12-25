"""Chat suite helpers (a uniquely named module: suite directories have no __init__.py). HTTP and WebSocket only."""
import base64
import hashlib
import hmac
import json
import time
import uuid
from dataclasses import dataclass

import httpx
from websockets.exceptions import WebSocketException
from websockets.sync.client import connect

from aiplane.certify import ensure


@dataclass
class Chat:
    base: str
    timeout: float = 30

    def call(self, method: str, path: str, token: str | None = None, headers: dict | None = None, **kw) -> httpx.Response:
        h = dict(headers or {})
        if token is not None:
            h["authorization"] = f"Bearer {token}"
        return httpx.request(method, self.base + path, headers=h, timeout=self.timeout, **kw)

    def turn(self, token: str | None, message: str, session: str | None = None, conversation: str | None = None,
             headers: dict | None = None, **extra) -> httpx.Response:
        body = {"conversation_id": conversation or f"c-{uuid.uuid4().hex[:12]}", "message": message, **extra}
        if session is not None:
            body["session_id"] = session
        return self.call("POST", "/v1/chat/turns", token, headers, json=body)

    def answer(self, token: str, message: str, session: str | None = None, **kw) -> dict:
        r = self.turn(token, message, session, **kw)
        ensure(r.status_code == 200, f"a turn answered {r.status_code}, expected 200")
        return r.json()


def marker() -> str:
    """One word no document contains: it makes a turn's gateway requests findable in the observer."""
    return "zq" + uuid.uuid4().hex[:14]


@dataclass
class Seen:
    """The gateway observer: GET <url> answers {"chat_requests": [{"model": ..., "text": ...}]} (the stub host's /seen)."""
    url: str

    def requests(self) -> list[dict]:
        r = httpx.get(self.url, timeout=10)
        ensure(r.status_code == 200, f"the gateway observer answered {r.status_code}")
        return r.json()["chat_requests"]

    def with_marker(self, mk: str) -> list[str]:
        return [c["text"] for c in self.requests() if mk in c["text"]]


def _b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def jwt(secret: str, claims: dict, ttl_s: int = 300) -> str:
    now = int(time.time())
    head, body = (_b64(json.dumps(x, separators=(",", ":")).encode()) for x in ({"alg": "HS256", "typ": "JWT"}, {**claims, "iat": now, "exp": now + ttl_s}))
    return f"{head}.{body}.{_b64(hmac.new(secret.encode(), f'{head}.{body}'.encode(), hashlib.sha256).digest())}"


def user_channel(tenant: str, user: str) -> str:
    return f"durable:{tenant}.user.{user}"   # docs/REALTIME.md: the asker's own channel


class Listener:
    """A Centrifugo client subscribed to one user's channel with signed connection and subscription tokens."""

    def __init__(self, ws_url: str, secret: str, tenant: str, user: str):
        self.channel = user_channel(tenant, user)
        self.ws = self._connect(ws_url)
        self.ws.send(json.dumps({"id": 1, "connect": {"token": jwt(secret, {"sub": user}), "name": "certify"}}))
        self.ws.send(json.dumps({"id": 2, "subscribe": {"channel": self.channel, "token": jwt(secret, {"sub": user, "channel": self.channel})}}))
        self.pushes: list[dict] = []
        self._until(lambda m: m.get("id") == 2, 10, "the subscription was not confirmed")

    @staticmethod
    def _connect(ws_url: str):
        """Up to 3 attempts at the handshake only: a `kubectl port-forward` tunnel sometimes drops the first upgrade. Everything after it is not retried."""
        for attempt in range(3):
            try:
                return connect(ws_url, open_timeout=10)
            except (OSError, WebSocketException):
                if attempt == 2:
                    raise
                time.sleep(1)

    def _until(self, done, timeout_s: float, why: str) -> None:
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            try:
                raw = self.ws.recv(timeout=max(0.1, deadline - time.monotonic()))
            except TimeoutError:
                break
            for line in str(raw).splitlines():
                msg = json.loads(line)
                if msg == {}:
                    self.ws.send("{}")   # answer the server's ping
                elif "push" in msg and "pub" in msg["push"]:
                    self.pushes.append(msg["push"]["pub"]["data"])
                if done(msg):
                    return
        raise AssertionError(why)

    def wait_push(self, timeout_s: float = 20) -> dict:
        n = len(self.pushes)
        if n:
            return self.pushes[-1]
        self._until(lambda m: "push" in m, timeout_s, f"no push on the user channel within {timeout_s:.0f}s")
        return self.pushes[-1]

    def silent_for(self, seconds: float) -> bool:
        try:
            self._until(lambda m: "push" in m, seconds, "")
        except AssertionError:
            return not self.pushes
        return False

    def close(self) -> None:
        self.ws.close()


def wait_ready(chat: Chat, timeout_s: float) -> None:
    """Poll /readyz until 200; a deployment that never gets ready is a failure."""
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            if chat.call("GET", "/readyz").status_code == 200:
                return
        except httpx.TransportError:
            pass
        time.sleep(1)
    raise AssertionError(f"/readyz not 200 within {timeout_s:.0f}s")
