"""Shape C smoke (realtime only): mint tokens with the repo's RealtimeTokenIssuer, subscribe to the user's channel over WebSocket,
push a job event through NATS -> the deployed bridge -> Centrifugo, receive it, drop the connection, publish while disconnected,
reconnect with recovery and receive the missed message. Usage: smoke_c.py <namespace>. Dev secrets are the public ones of deploy/local/deps/centrifugo.yaml."""
import asyncio
import json
import os
import sys
import time

import redis.asyncio as aioredis
import websockets

from aiplane.core.bus import NatsBus
from aiplane.core.events import job_subject, user_channel
from aiplane.core.models import Identity, JobEvent
from aiplane.realtime import RealtimeTokenIssuer
from aiplane.services import jobwatch

from _k8s import check, port_forward

NS = sys.argv[1]
CACHE = os.environ.get("SMOKE_CACHE", "valkey")   # the cache service the job API side of the contract writes to (G swaps it for redis)
ALICE = Identity(tenant_id="acme", user_id="alice", roles=["member"])
CHANNEL = user_channel("acme", "alice")
JOB = f"smoke-{int(time.time())}"
issuer = RealtimeTokenIssuer("dev-token-secret-change-me-0123456789", sessions=None)


class Client:
    def __init__(self, port: int):
        self.url, self.n = f"ws://127.0.0.1:{port}/connection/websocket", 0

    async def rpc(self, **cmd) -> dict:
        self.n += 1
        await self.ws.send(json.dumps({"id": self.n, **cmd}))
        while True:
            msg = await self.recv()
            if msg.get("id") == self.n:
                return msg

    async def recv(self, timeout: float = 15) -> dict:
        while True:
            raw = await asyncio.wait_for(self.ws.recv(), timeout)
            for line in raw.splitlines():
                msg = json.loads(line)
                if msg == {}:  # server ping: answer with an empty command
                    await self.ws.send("{}")
                    continue
                return msg

    async def open(self) -> None:
        self.ws = await websockets.connect(self.url)
        reply = await self.rpc(connect={"token": issuer.connection_token(ALICE), "name": "smoke"})
        check("connect" in reply, "connected with the connection token minted by RealtimeTokenIssuer")

    async def subscribe(self, **extra) -> dict:
        token = await issuer.subscription_token(ALICE, CHANNEL)
        return (await self.rpc(subscribe={"channel": CHANNEL, "token": token, **extra})).get("subscribe", {})


async def main() -> None:
    event = lambda pct: JobEvent(tenant_id="acme", job_id=JOB, kind="progress", percent=pct).model_dump(mode="json")  # noqa: E731
    try:
        await issuer.subscription_token(ALICE, user_channel("globex", "carol"))
        check(False, "a token for another tenant's channel is refused")
    except PermissionError:
        check(True, "issuer refuses a subscription token for another tenant's channel")
    with port_forward("aiplane-deps", "svc/centrifugo", 8000) as cport, port_forward("aiplane-deps", "svc/nats", 4222) as nport, \
            port_forward("aiplane-deps", f"svc/{CACHE}", 6379) as rport:
        r = aioredis.from_url(f"redis://127.0.0.1:{rport}")
        await jobwatch.remember(r)(ALICE, JOB, "run-1")  # the job API's side of the contract: who asked for this job
        bus = await NatsBus.connect(f"nats://127.0.0.1:{nport}")
        c = Client(cport)
        await c.open()
        refused = await c.rpc(subscribe={"channel": CHANNEL})
        check(refused.get("error", {}).get("code") == 103, "subscribe without a token is refused by Centrifugo (code 103)")
        sub = await c.subscribe()
        check(sub.get("recoverable") is True, f"subscribed with the issuer's token; durable channel is recoverable (epoch {sub['epoch']}, offset {sub.get('offset', 0)})")
        await bus.publish(job_subject("acme", JOB, "progress"), event(10))
        push = await c.recv()
        pub = push["push"]["pub"]
        print("received while connected:", json.dumps(pub["data"]["payload"]), "offset", pub["offset"])
        check(pub["data"]["type"] == "job.progress" and pub["data"]["payload"]["percent"] == 10, "event published to NATS reached the client through the bridge")
        offset = pub["offset"]
        await c.ws.close()
        print("-- connection dropped")
        await bus.publish(job_subject("acme", JOB, "progress"), event(60))
        await bus.publish(job_subject("acme", JOB, "completed"), JobEvent(tenant_id="acme", job_id=JOB, kind="completed", percent=100).model_dump(mode="json"))
        await asyncio.sleep(2)  # the bridge must have republished both before we come back
        c = Client(cport)
        await c.open()
        sub = await c.subscribe(recover=True, epoch=sub["epoch"], offset=offset)
        missed = [(p["data"]["type"], p["data"]["payload"]["percent"]) for p in sub.get("publications", [])]
        print("recovered:", sub.get("recovered"), "missed publications:", missed)
        check(sub.get("recovered") is True and missed == [("job.progress", 60), ("job.completed", 100)], "reconnect with recovery delivered both messages published while disconnected, in order")
        await c.ws.close()
        await bus.close()
        await r.aclose()
    print("SMOKE C PASS")


asyncio.run(main())
