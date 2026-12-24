"""Shape E smoke (chat): ask through the chat API as dev-alice and dev-bob. The answer comes back over HTTP and, for the same turn,
over Centrifugo (WebSocket on the asker's user channel, subscription token from RealtimeTokenIssuer). The fake gateway's /seen shows the
prompt ContextBuilder built: alice's holds the `salaries` text, bob's does not. Usage: smoke_e.py <namespace>. Needs the ingest Job to have run."""
import asyncio
import json
import sys
import urllib.error
import urllib.request

import websockets

from aiplane.core.events import user_channel
from aiplane.core.models import Identity
from aiplane.realtime import RealtimeTokenIssuer

from _k8s import check, kubectl, port_forward

NS = sys.argv[1]
QUESTION = "salary bands confidential team lunch Friday"
SECRET_TEXT = "salary bands are confidential"   # the body of acme/salaries (group:finance)
issuer = RealtimeTokenIssuer("dev-token-secret-change-me", sessions=None)


def post_turn(port: int, token: str, conv: str, session: str = "s-acme") -> dict:
    body = {"conversation_id": conv, "session_id": session, "message": QUESTION}
    req = urllib.request.Request(f"http://127.0.0.1:{port}/v1/chat/turns", data=json.dumps(body).encode(), method="POST",
                                 headers={"authorization": f"Bearer {token}", "content-type": "application/json"})
    return json.load(urllib.request.urlopen(req, timeout=60))


def seen(port: int) -> list[dict]:
    return json.load(urllib.request.urlopen(f"http://127.0.0.1:{port}/seen", timeout=10))["chat_requests"]


async def ws_listen(port: int, user: str, ready: asyncio.Event, out: list) -> None:
    ident = Identity(tenant_id="acme", user_id=user, roles=["member"])
    channel = user_channel("acme", user)
    async with websockets.connect(f"ws://127.0.0.1:{port}/connection/websocket") as ws:
        await ws.send(json.dumps({"id": 1, "connect": {"token": issuer.connection_token(ident), "name": "smoke-e"}}))
        await ws.send(json.dumps({"id": 2, "subscribe": {"channel": channel, "token": await issuer.subscription_token(ident, channel)}}))
        subscribed = False
        while True:
            for line in (await ws.recv()).splitlines():
                msg = json.loads(line)
                if msg == {}:
                    await ws.send("{}")
                elif msg.get("id") == 2:
                    check("subscribe" in msg, f"{user} subscribed to {channel} over WebSocket with a token")
                    ready.set()
                    subscribed = True
                elif subscribed and "push" in msg and "pub" in msg["push"]:
                    out.append(msg["push"]["pub"]["data"])
                    return


async def main() -> None:
    with port_forward(NS, "svc/aiplane-chat-api", 8080) as chat, port_forward("aiplane-deps", "svc/centrifugo", 8000) as cport, \
            port_forward(NS, "svc/stubhost", 8080) as stub:
        # --- alice: HTTP answer + the same answer over Centrifugo
        ready, pushed = asyncio.Event(), []
        listener = asyncio.create_task(ws_listen(cport, "alice", ready, pushed))
        await asyncio.wait_for(ready.wait(), 20)
        before = len(seen(stub))
        answer = await asyncio.to_thread(post_turn, chat, "dev-alice", "conv-alice")
        print("HTTP answer (alice):", json.dumps({k: answer[k] for k in ("text", "route", "grounded", "model_calls")}))
        await asyncio.wait_for(listener, 20)
        data = pushed[0]
        print("Centrifugo push (alice): type", data["type"], "answer.text", json.dumps(data["payload"]["answer"]["text"]))
        check(data["type"] == "chat.message" and data["payload"]["answer"]["text"] == answer["text"] and answer["route"] == "documents",
              "the reply arrived over HTTP and over Centrifugo on alice's user channel, same text, route=documents")
        calls = seen(stub)[before:]
        built = [c for c in calls if SECRET_TEXT in c["text"]]
        print(f"gateway saw {len(calls)} chat request(s) for alice's turn; models: {[c['model'] for c in calls]}")
        check(len(built) == 1, "alice: exactly one gateway chat request carries the `salaries` passage (retrieved evidence inside the built context)")
        print("--- prompt the gateway received (first 700 chars):\n" + built[0]["text"][:700].replace("\n\n", "\n") + "\n---")
        # --- bob: same question, no salaries in what the model is shown
        before = len(seen(stub))
        answer_b = await asyncio.to_thread(post_turn, chat, "dev-bob", "conv-bob")
        calls_b = seen(stub)[before:]
        print("HTTP answer (bob):", json.dumps({k: answer_b[k] for k in ("text", "route", "grounded", "model_calls")}))
        evidence_b = [c for c in calls_b if "Evidence:" in c["text"] and "team lunch is on Friday" in c["text"]]   # the router call has the question only
        check(len(evidence_b) == 1 and not any(SECRET_TEXT in c["text"] for c in calls_b),
              f"bob: his prompt holds the evidence from the acme notes and none of the {len(calls_b)} gateway requests holds the salaries text")
        # --- the audience check of the session
        try:
            await asyncio.to_thread(post_turn, chat, "dev-carol", "conv-carol")
            check(False, "carol (globex) is refused in session s-acme")
        except urllib.error.HTTPError as e:
            check(e.code == 403, "carol is refused in session s-acme with 403 not_a_session_member")
        try:
            await asyncio.to_thread(post_turn, chat, "nope", "conv-x")
            check(False, "bad token refused")
        except urllib.error.HTTPError as e:
            check(e.code == 401, "unknown token is refused with 401")
        # --- fail closed (HttpSessionContext): no audience, unknown session, host error. Never an answer, never a model call.
        for session, code, why in [("s-empty", 403, "a session with an empty audience"), ("s-unknown", 403, "a session the host does not know"),
                                   ("s-broken", 503, "a session whose lookup answers 500")]:
            before = len(seen(stub))
            try:
                await asyncio.to_thread(post_turn, chat, "dev-alice", f"conv-{session}", session)
                check(False, f"{why} must be refused")
            except urllib.error.HTTPError as e:
                check(e.code == code, f"alice in {session} ({why}): HTTP {e.code}, expected {code}")
            check(len(seen(stub)) == before, f"{session}: the stub's /seen shows NO gateway chat request for it")
    # --- the whole host unavailable: scale the stub to 0. Token check and gateway die with it, so what is asserted is the status.
    with port_forward(NS, "svc/aiplane-chat-api", 8080) as chat:
        kubectl("-n", NS, "scale", "deploy/stubhost", "--replicas=0")
        kubectl("-n", NS, "wait", "--for=delete", "pod", "-l", "app=stubhost", "--timeout=60s")
        try:
            await asyncio.to_thread(post_turn, chat, "dev-alice", "conv-down")
            check(False, "chat must not answer while the host is down")
        except urllib.error.HTTPError as e:
            print(f"chat while the stub host is scaled to 0: HTTP {e.code}")
            check(e.code == 503, "chat answers 503 while the host is unavailable")
        finally:
            kubectl("-n", NS, "scale", "deploy/stubhost", "--replicas=1")
            kubectl("-n", NS, "rollout", "status", "deploy/stubhost", "--timeout=90s")
    with port_forward(NS, "svc/stubhost", 8080) as stub:
        check(seen(stub) == [], "the restarted stub has seen no gateway chat request, so none was made while it was down")
    print("SMOKE E PASS")


asyncio.run(main())
