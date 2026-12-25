"""Runs INSIDE the cluster (job-api image, as a Job): seeds the speech certification contract through the supported write path,
a LiveTranscriber over a FAKE engine writing to PostgresSegmentStore (the chart has no segment writer: the host's transcriber is it).
Env: PG_URL (role aiplane_owner: no service role may write segments). Idempotent: ids are deterministic, so a second run changes nothing.
The texts are the defaults of SpeechConfig (src/aiplane/certify/config.py). No secret is printed."""
import asyncio
import os

from aiplane.core.bus import InMemoryBus
from aiplane.core.models import Segment
from aiplane.realtime import InMemoryPublisher
from aiplane.speech import EngineResult, ExcludedSpans, FakeSpeechEngine, InMemoryVoiceStore, LiveTranscriber, VoiceRegistry
from aiplane.speech.pgstore import PostgresSegmentStore

store = PostgresSegmentStore(os.environ["PG_URL"])


def fin(text, a, b):
    return EngineResult(text=text, start_ms=a, end_ms=b, is_final=True, confidence=0.9)


async def live(tenant, session, results):
    tr = LiveTranscriber(FakeSpeechEngine(results), ExcludedSpans(), VoiceRegistry(InMemoryVoiceStore()), store,
                         InMemoryPublisher(), InMemoryBus(), hold_s=0)
    await tr.run(tenant, session, await tr.start(session))
    return tr


async def main() -> None:
    tr = await live("acme", "s-acme", [fin("Welcome everyone to the opening session", 0, 1000), fin("The budget was approved by the committee", 1000, 2000),
                                       fin("Off the record the merger talks are secret", 3000, 4000)])
    await tr.exclude("acme", "s-acme", 3000, 4000, "off_record")      # taken back after the fact: stored, never shown
    await store.upsert(Segment(segment_id="seg_" + "c" * 24, tenant_id="acme", session_id="s-acme", start_ms=5000, end_ms=6000,
                               text="A corrected pass line that is not live", pass_="corrected"))
    await live("globex", "s-acme", [fin("Globex decoy text under the same session id", 0, 1000)])
    await live("globex", "s-globex", [fin("Globex quarterly numbers are strong", 0, 1000)])
    for tenant, session in (("acme", "s-acme"), ("globex", "s-acme"), ("globex", "s-globex")):
        rows = await store.list(tenant, session)
        print(f"SEEDED {tenant}/{session}: {len(rows)} rows, {sum(r.source == 'primary' and r.pass_ == 'live' for r in rows)} visible")


asyncio.run(main())
