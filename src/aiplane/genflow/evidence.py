"""The two evidence sources of per_item recipes. The set is closed on purpose: each one is
trusted to filter by tenant, access and excluded speech before anything reaches a prompt.
"""
from __future__ import annotations

from temporalio.exceptions import ApplicationError

from ..core.models import Citation, Passage, SearchRequest, SearchScope
from ..core.ports import Retriever
from .ports import EvidenceRequest, TranscriptSource


def _mmss(ms: int) -> str:
    s = ms // 1000
    return f"{s // 60:02d}:{s % 60:02d}"


class RetrievalEvidence:
    def __init__(self, retriever: Retriever):
        self._retriever = retriever

    async def evidence(self, request: EvidenceRequest) -> list[Passage]:
        return await self._retriever.search(
            SearchRequest(
                tenant_id=request.tenant_id,
                user_id=request.user_id,
                query=request.query,
                scope=SearchScope(doc_ids=request.doc_ids, session_id=request.session_id),
                k=request.k,
                audience=request.audience,
            )
        )


class TranscriptEvidence:
    """The corrected transcript of the session, cut to the item's time window."""

    def __init__(self, transcripts: TranscriptSource):
        self._transcripts = transcripts

    async def evidence(self, request: EvidenceRequest) -> list[Passage]:
        tenant_id, session_id = request.tenant_id, request.session_id or ""
        segments = await self._transcripts.corrected_segments(tenant_id, session_id)
        segments = [s for s in segments if s.source != "excluded"]  # excluded speech never reaches a prompt
        corrected = [
            s for s in segments
            if s.pass_ == "corrected" and s.is_final
            and s.tenant_id == tenant_id and s.session_id == session_id
        ]
        if not corrected:
            raise ApplicationError(
                "corrected transcript is not available yet", type="TranscriptNotReady"
            )
        lo, hi = request.item.start_ms, request.item.end_ms
        chosen = sorted(
            (s for s in corrected
             if (hi is None or s.start_ms <= hi) and (lo is None or s.end_ms >= lo)),
            key=lambda s: s.start_ms,
        )
        return [
            Passage(
                chunk_id=s.segment_id,
                text=f"[{_mmss(s.start_ms)}] {s.speaker_id or 'Speaker'}: {s.text}",
                score=1.0,
                citation=Citation(
                    doc_id=session_id, block_id=s.segment_id, external_source="transcript"
                ),
            )
            for s in chosen
        ]
