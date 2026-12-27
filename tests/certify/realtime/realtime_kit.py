"""Real-time suite helpers (a uniquely named module: suite directories have no __init__.py).

Black box: plain websockets (Centrifugo's JSON protocol), nats-py, redis and PyJWT; nothing from aiplane except the certify helpers.
The wire contract is written out here from docs/REALTIME.md: channel and subject names, the token claims, the bridge's input
(a job event on NATS plus the job API's "who asked" record in the cache). tests/certify_framework/test_certify_realtime_kit.py
checks these copies against the package, so a drift is caught offline.
"""
from __future__ import annotations

import asyncio
import base64
import contextlib
import hashlib
import json
import random
import time
import uuid
from dataclasses import dataclass, field

import jwt
import nats
import redis.asyncio as aioredis
import websockets

WATCH_TTL_S = 3600


def safe(part: str) -> str:
    """docs/REALTIME.md: 1..78 printable ASCII characters without `. : * > #`, not starting with `~`, are kept; anything else
    becomes `~` plus 32 base32 characters of its SHA-256."""
    if not part:
        raise ValueError("empty id")
    if len(part) <= 78 and all("!" <= c <= "~" and c not in ".:*>#" for c in part) and part[0] != "~":
        return part
    return "~" + base64.b32encode(hashlib.sha256(part.encode("utf-8", "surrogatepass")).digest()).decode().lower()[:32]


def user_channel(tenant: str, user: str) -> str:
    return f"durable:{safe(tenant)}.user.{safe(user)}"


def session_channel(tenant: str, session: str, suffix: str, namespace: str = "durable") -> str:
    return f"{namespace}:{safe(tenant)}.session.{safe(session)}.{safe(suffix)}"


def job_subject(tenant: str, job: str, kind: str) -> str:
    return f"ai.{safe(tenant)}.job.{safe(job)}.{safe(kind)}"


def watch_key(tenant: str, job: str) -> str:
    digest = hashlib.sha256(json.dumps([tenant, job], sort_keys=True, default=str, ensure_ascii=False).encode("utf-8")).hexdigest()
    return f"aiplane:jobwatch:{{{digest[:32]}}}:{tenant}:{job}"


class Ids:
    """Run-unique ids, so a repeated run on a long-lived deployment never meets the last run's history."""

    def __init__(self) -> None:
        self.run, self._n = uuid.uuid4().hex[:8], 0

    def new(self, kind: str) -> str:
        self._n += 1
        return f"cert-{self.run}-{kind}{self._n}"

    def odd(self, template: str) -> str:
        """`{r}` becomes the run id; a template `"@78"` is an id of that many characters ending in the run id."""
        if template.startswith("@"):
            return self.run.rjust(int(template[1:]), "x")
        return template.replace("{r}", self.run)


@dataclass
class Wire:
    ws: str
    nats: str
    cache: str
    secret: str
    pg: str = ""   # options.pg_url: the job API's durable "who asked" table (a deployment with components.bridge.database); empty = cache only

    def token(self, secret: str | None = None, **claims) -> str:
        now = int(time.time())
        return jwt.encode({"iat": now, "exp": now + 600, **claims}, secret or self.secret, "HS256")

    def connection_token(self, user: str, **kw) -> str:
        return self.token(sub=user, **kw)

    def subscription_token(self, user: str, channel: str, **kw) -> str:
        return self.token(sub=user, channel=channel, **kw)


class Client:
    """One Centrifugo WebSocket connection. Replies and pushes are read by a task, so pings are answered while a test waits."""

    def __init__(self, wire: Wire, user: str):
        self.wire, self.user, self._n = wire, user, 0
        self.pending: dict[int, asyncio.Future] = {}
        self.pubs: asyncio.Queue = asyncio.Queue()
        self.pushes: list[dict] = []
        self.closed = asyncio.Event()
        self.close_code: int | None = None

    async def open(self, token: str | None = "", **connect) -> dict:
        """Connect; `token=""` uses a valid connection token, None sends none. Returns the reply (`connect` or `error`)."""
        self.ws = await websockets.connect(self.wire.ws, open_timeout=15)
        self._reader = asyncio.create_task(self._read())
        body = dict(connect)
        if token is not None:
            body["token"] = token or self.wire.connection_token(self.user)
        return await self.rpc(connect=body)

    async def _read(self) -> None:
        try:
            async for raw in self.ws:
                for line in raw.splitlines():
                    msg = json.loads(line)
                    if msg == {}:
                        await self.ws.send("{}")
                    elif "id" in msg and msg["id"] in self.pending:
                        self.pending.pop(msg["id"]).set_result(msg)
                    elif "pub" in msg.get("push", {}):
                        self.pubs.put_nowait({"channel": msg["push"]["channel"], **msg["push"]["pub"]})
                    elif "push" in msg:
                        self.pushes.append(msg["push"])
        except websockets.ConnectionClosed:
            pass
        finally:
            self.close_code = self.ws.close_code
            self.closed.set()
            for fut in self.pending.values():
                if not fut.done():
                    fut.set_result({"error": {"code": self.close_code or -1, "message": "closed"}})

    async def rpc(self, timeout: float = 15, **cmd) -> dict:
        self._n += 1
        fut = asyncio.get_running_loop().create_future()
        self.pending[self._n] = fut
        try:
            await self.ws.send(json.dumps({"id": self._n, **cmd}))
        except websockets.ConnectionClosed:
            return {"error": {"code": -1, "message": "closed"}}
        return await asyncio.wait_for(fut, timeout)

    async def subscribe(self, channel: str, token: str | None = "", **recover) -> dict:
        """`token=""` mints this user's token for the channel, None sends none. Returns the reply."""
        body: dict = {"channel": channel, **recover}
        if token is not None:
            body["token"] = token or self.wire.subscription_token(self.user, channel)
        return await self.rpc(subscribe=body)

    async def listen(self, tenant: str, user: str | None = None, **recover) -> dict:
        """Connect and subscribe to the user's own durable channel. Returns the subscribe result; fails the check on a refusal."""
        opened = await self.open()
        _need("connect" in opened, "connect was refused with a valid connection token")
        reply = await self.subscribe(user_channel(tenant, user or self.user), **recover)
        _need("subscribe" in reply, f"subscribe was refused with a valid token (code {reply.get('error', {}).get('code')})")
        return reply["subscribe"]

    async def take(self, n: int, timeout: float = 15) -> list[dict]:
        out = []
        deadline = time.monotonic() + timeout
        while len(out) < n:
            out.append(await asyncio.wait_for(self.pubs.get(), max(0.01, deadline - time.monotonic())))
        return out

    def waiting(self) -> list[dict]:
        out = []
        while not self.pubs.empty():
            out.append(self.pubs.get_nowait())
        return out

    async def close(self) -> None:
        with contextlib.suppress(Exception):
            await self.ws.close()
        with contextlib.suppress(Exception):
            await asyncio.wait_for(self._reader, 5)


def _need(cond: object, message: str) -> None:
    if not cond:
        raise AssertionError(message)


def refused(reply: dict) -> bool:
    return "error" in reply


class Producer:
    """The job API's side of the bridge contract: record who asked for a job in the cache, publish its events on NATS."""

    def __init__(self, wire: Wire):
        self.wire = wire

    async def __aenter__(self) -> Producer:  # noqa: PYI034
        self.nc = await nats.connect(self.wire.nats, connect_timeout=10, max_reconnect_attempts=-1)
        self.redis = aioredis.from_url(self.wire.cache)
        return self

    async def __aexit__(self, *_) -> None:
        with contextlib.suppress(Exception):
            await self.nc.drain()
        with contextlib.suppress(Exception):
            await self.redis.aclose()

    async def _watch_durably(self, tenant: str, job: str, users: tuple[str, ...], session: str) -> None:
        """The job API's write to ai_job_watch (services/jobwatch_pg.py), as the role the job API uses; the suite does not import aiplane."""
        import psycopg

        async with await psycopg.AsyncConnection.connect(self.wire.pg) as conn, conn.transaction():
            await conn.execute("SELECT set_config('aiplane.tenant_id', %s, true)", (tenant,))
            for user in users:
                await conn.execute(
                    "INSERT INTO ai_job_watch (tenant_id, job_id, user_id, session_id) VALUES (%s, %s, %s, %s)"
                    " ON CONFLICT (tenant_id, job_id, user_id) DO UPDATE SET session_id = EXCLUDED.session_id, updated_at = now()",
                    (tenant, job, user, session))

    async def watch(self, tenant: str, job: str, *users: str, session: str = "") -> None:
        if self.wire.pg:
            await self._watch_durably(tenant, job, users, session)
        key = watch_key(tenant, job)
        for attempt in range(30):   # right after a cache restart the first connections may be refused: the job API would retry too
            try:
                pipe = self.redis.pipeline()
                pipe.sadd(key, *users)
                pipe.set(f"{key}:session", session)
                for k in (key, f"{key}:session"):
                    pipe.expire(k, WATCH_TTL_S)
                await pipe.execute()
                return
            except (aioredis.ConnectionError, aioredis.TimeoutError, OSError):
                if attempt == 29:
                    raise
                await asyncio.sleep(1)

    async def emit(self, tenant: str, job: str, kind: str = "progress", percent: int = 0, seq: int | None = None, *,
                   detail: dict | None = None, subject_tenant: str | None = None, subject_kind: str | None = None,
                   event_id: str | None = None) -> None:
        """`event_id` is what the worker's publish_progress adds: it rides in the body and as the Nats-Msg-Id header."""
        body = {"tenant_id": tenant, "job_id": job, "kind": kind, "percent": percent, "detail": detail or ({"seq": seq} if seq is not None else {})}
        if event_id:
            body["event_id"] = event_id
        if seq:  # the producer plays the workflow, whose per-job seq starts at 1 (docs/REALTIME.md); 0 means "no seq"
            body["seq"] = seq
        await self.raw(job_subject(subject_tenant or tenant, job, subject_kind or kind), json.dumps(body).encode(),
                       {"Nats-Msg-Id": event_id} if event_id else None)

    async def raw(self, subject: str, data: bytes, headers: dict | None = None) -> None:
        await self.nc.publish(subject, data, headers=headers)
        await self.nc.flush(10)


def seq_of(pub: dict) -> int:
    return pub["data"]["payload"]["detail"]["seq"]


@dataclass
class Listener:
    """A reconnecting subscriber, as the Centrifugo SDKs behave: backoff with jitter, recovery by epoch and offset.
    `got` records EVERY delivery as (offset, seq), duplicates included, so a count proves exactly-once."""

    wire: Wire
    tenant: str
    user: str
    got: list[tuple[int, int]] = field(default_factory=list)
    wire_seqs: list[int | None] = field(default_factory=list)   # the payload's `seq` of every delivery, in step with `got`
    event_ids: list[str | None] = field(default_factory=list)   # the event_id of every delivery, in step with `got`
    recovered: list[bool] = field(default_factory=list)
    connects: int = 0
    _epoch: str | None = None
    _offset: int = 0
    _task: asyncio.Task | None = None

    def start(self) -> Listener:
        self._task = asyncio.create_task(self._run())
        return self

    def _take(self, pub: dict) -> None:
        self.got.append((pub["offset"], seq_of(pub)))
        self.wire_seqs.append(pub["data"]["payload"].get("seq"))
        self.event_ids.append(pub["data"]["payload"].get("event_id"))
        self._offset = max(self._offset, pub["offset"])

    async def _run(self) -> None:
        while True:
            client = Client(self.wire, self.user)
            try:
                recover = {"recover": True, "epoch": self._epoch, "offset": self._offset} if self._epoch is not None else {}
                if "connect" in await client.open():
                    reply = (await client.subscribe(user_channel(self.tenant, self.user), **recover)).get("subscribe")
                    if reply:
                        self.connects += 1
                        self.recovered.append(bool(reply.get("recovered")))
                        self._epoch = reply["epoch"]
                        for pub in reply.get("publications", []):
                            self._take(pub)
                        self._offset = reply.get("offset", self._offset)   # the stream's top at subscribe time, new stream included
                        while not client.closed.is_set():
                            with contextlib.suppress(asyncio.TimeoutError):
                                self._take(await asyncio.wait_for(client.pubs.get(), 0.5))
            except (TimeoutError, OSError, websockets.WebSocketException):
                pass
            finally:
                await client.close()
            await asyncio.sleep(random.uniform(0.1, 1.0))

    async def stop(self) -> None:
        if self._task:
            self._task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._task

    def applied(self) -> int | None:
        """The state a client holds after latest-wins: the highest `seq` seen; a delivery with a lower one is dropped."""
        applied = None
        for s in self.wire_seqs:
            if s is not None and (applied is None or s > applied):
                applied = s
        return applied

    def seqs(self) -> list[int]:
        return [s for _, s in self.got]


async def until(predicate, timeout_s: float, step: float = 0.2) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if predicate():
            return True
        await asyncio.sleep(step)
    return predicate()


async def wait_delivering(prod: Producer, tenant: str, job: str, listener: Listener, first_seq: int, timeout_s: float) -> float:
    """Probe with new sequence numbers (from `first_seq`, never reused) until one arrives; returns the seconds it took."""
    started, seq = time.monotonic(), first_seq
    while not any(s >= first_seq for s in listener.seqs()):
        if time.monotonic() - started > timeout_s:
            raise AssertionError(f"nothing was delivered within {timeout_s:.0f}s")
        with contextlib.suppress(Exception):   # the producer's own NATS client may be reconnecting
            await prod.emit(tenant, job, seq=seq)
        seq += 1
        await asyncio.sleep(1)
    return time.monotonic() - started


def run(coro):
    return asyncio.run(coro)
