"""Speech suite helpers (a uniquely named module: suite directories have no __init__.py).

Two modes. LIBRARY mode (files test_certify_speech_library_*): drives aiplane.speech with FAKE engines, an in-memory store and
a recording publisher, or with your engine (`--speech-engine-module`). DEPLOYED mode (test_certify_speech_deployed_*): HTTP only,
against the job API's transcript route.
"""
import asyncio
import importlib
import time
from dataclasses import dataclass

import httpx

from aiplane.certify import NotCertifiable, ensure
from aiplane.core.bus import InMemoryBus
from aiplane.core.events import DURABLE_NS, EPHEMERAL_NS, channel
from aiplane.realtime import InMemoryPublisher
from aiplane.speech import (
    EngineResult,
    ExcludedSpans,
    FakeSpeechEngine,
    InMemorySegmentStore,
    InMemoryVoiceStore,
    LiveTranscriber,
    VoiceRegistry,
)

TRANSCRIPT_KEYS = {"segment_id", "tenant_id", "session_id", "start_ms", "end_ms", "text", "language", "voice_group_id",
                   "speaker_id", "confidence", "is_final", "pass", "source"}
LEAKS = ("traceback", "postgres", "password", "psycopg", "://")


# ------------------------------------------------------------------ deployed mode
@dataclass
class Api:
    base: str
    timeout: float = 15

    def transcript(self, session: str, token: str | None, **kw) -> httpx.Response:
        h = {"authorization": f"Bearer {token}"} if token is not None else {}
        return httpx.get(f"{self.base}/v1/sessions/{session}/transcript", headers={**h, **kw.pop("headers", {})},
                         timeout=self.timeout, **kw)

    def rows(self, session: str, token: str) -> list[dict]:
        r = self.transcript(session, token)
        ensure(r.status_code == 200, f"transcript answered {r.status_code}, expected 200")
        return r.json()["segments"]


def texts(rows: list[dict]) -> list[str]:
    return [r["text"] for r in rows]


def wait_ready(api: Api, timeout_s: float) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            if httpx.get(api.base + "/readyz", timeout=5).status_code == 200:
                return
        except httpx.TransportError:
            pass
        time.sleep(1)
    raise AssertionError(f"/readyz not 200 within {timeout_s:.0f}s")


# ------------------------------------------------------------------ library mode
T, S = "tenant-a", "session-1"


def final(text, start, end, speaker=None, emb=None):
    return EngineResult(text=text, start_ms=start, end_ms=end, is_final=True, engine_speaker=speaker, speaker_embedding=emb, confidence=0.9)


def interim(text, start, end):
    return EngineResult(text=text, start_ms=start, end_ms=end, is_final=False)


class Rig:
    """A transcriber over FAKE engine, in-memory bus and recording publisher. `store` may be shared to model a restart."""

    def __init__(self, script, *, store=None, hold_s=0.0, engine=None, publisher=None):
        self.engine = engine or FakeSpeechEngine(script)
        self.store = store or InMemorySegmentStore()
        self.publisher = publisher or InMemoryPublisher()
        self.bus = InMemoryBus()
        self.bus_events: list[tuple[str, dict]] = []
        self.tr = LiveTranscriber(self.engine, ExcludedSpans(), VoiceRegistry(InMemoryVoiceStore()), self.store,
                                  self.publisher, self.bus, hold_s=hold_s)

    async def run(self, tenant=T, session=S, track=None):
        handle = await self.tr.start(session)
        await self.tr.run(tenant, session, handle, track=track)

    def of_type(self, type_):
        return [m for m in self.publisher.messages if m.type == type_]


def durable(tenant=T, session=S):
    return channel(DURABLE_NS, tenant, session, "transcript")


def ephemeral(tenant=T, session=S):
    return channel(EPHEMERAL_NS, tenant, session, "captions")


def run(coro):
    return asyncio.run(coro)


def adopter_engine(cfg):
    """The adopter's engine from `--speech-engine-module`: the module's make_engine() returns a SpeechEngine that, once started,
    yields results for a short audio sample it brings itself. Not certified when no module is given."""
    if not cfg.speech.engine_module:
        raise NotCertifiable("no engine module given (--speech-engine-module): the adopter's engine is not exercised")
    return importlib.import_module(cfg.speech.engine_module).make_engine()
