"""Speech: transcript logic around adopted speech engines (engines bind through adapters)."""
from .captions import CaptionTranslator
from .corrected import CorrectedPass, CorrectedResult
from .engine import (
    BatchSpeechEngine,
    EngineResult,
    FakeBatchEngine,
    FakeSpeechEngine,
    SpeechEngine,
    StreamHandle,
)
from .pipeline import LiveTranscriber
from .spans import AssistantSpans
from .store import InMemorySegmentStore, SegmentStore, segment_id
from .voices import ConsentRequired, InMemoryVoiceStore, VoiceRegistry, VoiceStore

__all__ = [
    "AssistantSpans",
    "BatchSpeechEngine",
    "CaptionTranslator",
    "ConsentRequired",
    "CorrectedPass",
    "CorrectedResult",
    "EngineResult",
    "FakeBatchEngine",
    "FakeSpeechEngine",
    "InMemorySegmentStore",
    "InMemoryVoiceStore",
    "LiveTranscriber",
    "SegmentStore",
    "SpeechEngine",
    "StreamHandle",
    "VoiceRegistry",
    "VoiceStore",
    "segment_id",
]
