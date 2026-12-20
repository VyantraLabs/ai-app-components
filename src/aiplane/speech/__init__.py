"""Speech: transcript logic around adopted speech engines (engines bind through adapters)."""
from .captions import CaptionTranslator
from .corrected import CorrectedPass, CorrectedResult, TrackRecording
from .engine import (
    BatchSpeechEngine,
    EngineResult,
    FakeBatchEngine,
    FakeSpeechEngine,
    SpeechEngine,
    SpeechEngineError,
    StreamHandle,
)
from .livekit_ingest import LiveKitIngest
from .livekit_stt import LiveKitSttEngine
from .pipeline import LiveTranscriber
from .spans import ExcludedSpans
from .store import InMemorySegmentStore, SegmentStore, segment_id
from .voices import ConsentRequired, InMemoryVoiceStore, VoiceRegistry, VoiceStore
from .whisperx_engine import WhisperXEngine

__all__ = [
    "BatchSpeechEngine",
    "CaptionTranslator",
    "ConsentRequired",
    "CorrectedPass",
    "CorrectedResult",
    "EngineResult",
    "ExcludedSpans",
    "FakeBatchEngine",
    "FakeSpeechEngine",
    "InMemorySegmentStore",
    "InMemoryVoiceStore",
    "LiveKitIngest",
    "LiveKitSttEngine",
    "LiveTranscriber",
    "SegmentStore",
    "SpeechEngine",
    "SpeechEngineError",
    "StreamHandle",
    "TrackRecording",
    "VoiceRegistry",
    "VoiceStore",
    "WhisperXEngine",
    "segment_id",
]
