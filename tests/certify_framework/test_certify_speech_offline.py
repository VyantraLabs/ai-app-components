"""The speech suite's deployed-mode checks against an in-process job API (real transcript_router, in-memory store, stub-like identities).

Proves the checks pass on a correct transcript route and FAIL on one that leaks across tenants, without a cluster.
Resilience and upgrade are 'not certified' here (no hooks): that is the expected report.
"""
import asyncio
import json
import socket
import threading
import time

import pytest
import uvicorn
from fastapi import FastAPI

from aiplane.certify.__main__ import main
from aiplane.core.bus import InMemoryBus
from aiplane.core.models import Identity, Segment
from aiplane.realtime import ChannelPolicy, InMemoryPublisher
from aiplane.services.job_api import transcript_router
from aiplane.speech import (
    EngineResult,
    ExcludedSpans,
    FakeSpeechEngine,
    InMemorySegmentStore,
    InMemoryVoiceStore,
    LiveTranscriber,
    VoiceRegistry,
)

USERS = {"dev-alice": ("acme", "alice"), "dev-bob": ("acme", "bob"), "dev-carol": ("globex", "carol")}
SESSIONS = {("acme", "s-acme"): ["alice", "bob"], ("globex", "s-globex"): ["carol"], ("acme", "s-empty"): []}


class Verifier:
    async def verify(self, token):
        if token not in USERS:
            raise PermissionError("no")
        return Identity(tenant_id=USERS[token][0], user_id=USERS[token][1], roles=["member"])


class Sessions:
    async def audience(self, tenant_id, session_id):
        return SESSIONS.get((tenant_id, session_id), [])


def fin(text, a, b):
    return EngineResult(text=text, start_ms=a, end_ms=b, is_final=True)


async def seed(store):
    async def live(tenant, session, results):
        tr = LiveTranscriber(FakeSpeechEngine(results), ExcludedSpans(), VoiceRegistry(InMemoryVoiceStore()), store, InMemoryPublisher(), InMemoryBus(), hold_s=0)
        await tr.run(tenant, session, await tr.start(session))
        return tr
    tr = await live("acme", "s-acme", [fin("Welcome everyone to the opening session", 0, 1000), fin("The budget was approved by the committee", 1000, 2000),
                                       fin("Off the record the merger talks are secret", 3000, 4000)])
    await tr.exclude("acme", "s-acme", 3000, 4000, "off_record")
    await store.upsert(Segment(segment_id="seg_" + "a" * 24, tenant_id="acme", session_id="s-acme", start_ms=5000, end_ms=6000,
                               text="A corrected pass line that is not live", pass_="corrected"))
    await live("globex", "s-acme", [fin("Globex decoy text under the same session id", 0, 1000)])
    await live("globex", "s-globex", [fin("Globex quarterly numbers are strong", 0, 1000)])


class LeakyStore(InMemorySegmentStore):
    async def list(self, tenant_id, session_id, pass_=None):   # forgets the tenant
        rows = [s for (t, sess, _), s in self._rows.items() if sess == session_id and (pass_ is None or s.pass_ == pass_)]
        return sorted(rows, key=lambda s: (s.start_ms, s.segment_id))


@pytest.fixture(params=["correct", "leaky"])
def server(request):
    store = LeakyStore() if request.param == "leaky" else InMemorySegmentStore()
    asyncio.run(seed(store))
    app = FastAPI()
    app.include_router(transcript_router(store, Verifier(), Sessions(), ChannelPolicy(role_suffixes={"member": ["transcript"]})))
    app.get("/healthz")(lambda: "ok")
    app.get("/readyz")(lambda: {"status": "ready", "checks": {"postgres": "ok"}})
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    srv = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error"))
    t = threading.Thread(target=srv.run, daemon=True)
    t.start()
    while not srv.started:
        time.sleep(0.05)
    yield request.param, f"http://127.0.0.1:{port}"
    srv.should_exit = True
    t.join(5)


def test_a_correct_route_passes_and_a_tenant_leak_fails(server, tmp_path):
    kind, url = server
    code = main(["--component", "speech", "--url", url, "--token", "dev-alice", "--unauthorised-token", "dev-bob",
                 "--other-tenant-token", "dev-carol", "--out", str(tmp_path)])
    checks = json.loads(next(tmp_path.glob("speech-*.json")).read_text())["checks"]
    by = {c["id"].split("::")[1] + "::" + c["id"].split("::")[-1]: c for c in checks}
    failed = [k for k, c in by.items() if c["outcome"] == "failed"]
    if kind == "correct":
        assert not failed, failed
        assert code == 3   # resilience, upgrade and the optional checks are not certified without hooks
        assert all(c["outcome"] == "not_certified" for c in checks if c["category"] in ("upgrade",))
    else:
        assert code == 1
        assert any("isolation" in k or "same_session_id" in k for k in failed), failed
