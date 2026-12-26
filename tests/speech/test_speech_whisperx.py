"""The batch adapter against a fake `whisperx` module shaped like 3.8.6."""
import logging
import os
import sys
import threading
import traceback
from types import ModuleType

import pytest

from aiplane.speech import SpeechEngineError, WhisperXEngine

TOKEN = "hf_supersecret"
URI = "https://store.example/a.wav?sig=topsecret"


class Fake:
    def __init__(self, embeddings=None, fail=None):
        self.embeddings = embeddings if embeddings is not None else {"SPEAKER_00": [1.0, 0.0]}
        self.fail = fail
        self.loaded: list[str] = []
        self.threads: set[int] = set()
        self.paths: list[str] = []
        fake = self

        class Asr:
            def transcribe(self, audio, batch_size=None, language=None):
                fake.threads.add(threading.get_ident())
                return {"segments": [{"text": "raw", "start": 0, "end": 3}], "language": language or "de"}

        class DiarizationPipeline:
            def __init__(self, token=None, device="cpu"):
                if fake.fail:
                    raise RuntimeError(f"gated repo, token={token}")
                fake.loaded.append("diarize")
                assert token == TOKEN

            def __call__(self, audio, return_embeddings=False):
                assert return_embeddings
                return "turns", fake.embeddings

        self.module = ModuleType("whisperx")
        self.diarize = ModuleType("whisperx.diarize")
        self.diarize.DiarizationPipeline = DiarizationPipeline
        self.module.diarize = self.diarize
        self.module.load_audio = lambda path: self.paths.append(path) or "audio"
        self.module.load_model = lambda arch, device, compute_type: fake.loaded.append("asr") or Asr()
        self.module.load_align_model = (
            lambda language_code, device: fake.loaded.append(f"align:{language_code}") or ("m", {})
        )
        def align(segments, model, meta, audio, device):
            # as alignment.py does for what it cannot align: log the text, keep the whole chunk
            logging.getLogger("whisperx.alignment").warning('Failed to align segment ("secret words")')
            return {"segments": [
                {"text": " Guten Tag", "start": 0.5, "end": 1.5,
                 "words": [{"start": 0.5, "score": 0.5}, {"start": 1.0, "score": 1.0}, {}]},
                {"text": "Ja", "start": 2.0, "end": 2.5, "words": [{"start": 2.0}]},
                {"text": "secret words", "start": 0, "end": 30, "words": []},
                {"text": "secret words", "start": 0, "end": 30, "words": [{"word": "secret"}]},
            ]}

        self.module.align = align

        def assign(turns, result):
            result["segments"][0]["speaker"] = "SPEAKER_00"
            return result

        self.module.assign_word_speakers = assign


@pytest.fixture
def audio(tmp_path):
    path = tmp_path / "a.wav"
    path.write_bytes(b"x")
    return path


def make(monkeypatch, fake, path):
    monkeypatch.setitem(sys.modules, "whisperx", fake.module)
    monkeypatch.setitem(sys.modules, "whisperx.diarize", fake.diarize)
    monkeypatch.delenv("PYANNOTE_METRICS_ENABLED", raising=False)

    async def resolve(uri):
        assert uri == URI
        return str(path)

    return WhisperXEngine(resolve, hf_token=TOKEN)


async def test_transcribe_maps_segments_off_the_loop_and_reuses_models(monkeypatch, audio):
    fake = Fake()
    engine = make(monkeypatch, fake, audio)
    got = await engine.transcribe(URI, None)
    await engine.transcribe(URI, None)
    assert [(r.text, r.start_ms, r.end_ms, r.engine_speaker, r.confidence) for r in got] == [
        ("Guten Tag", 500, 1500, "SPEAKER_00", 0.75), ("Ja", 2000, 2500, None, 0.0),
    ]
    assert got[0].speaker_embedding == [1.0, 0.0] and got[1].speaker_embedding is None
    assert fake.paths == [str(audio)] * 2  # the resolved file, never the URI
    assert fake.loaded == ["asr", "align:de", "diarize"]
    assert threading.get_ident() not in fake.threads
    assert os.environ["PYANNOTE_METRICS_ENABLED"] == "false"


async def test_without_diarization_no_voice_data_is_computed(monkeypatch, audio):
    fake = Fake()
    got = await make(monkeypatch, fake, audio).transcribe(URI, "de", diarize=False)
    assert "diarize" not in fake.loaded
    assert {(r.engine_speaker, r.speaker_embedding) for r in got} == {(None, None)}


@pytest.mark.parametrize("embeddings", [{"SPEAKER_00": [float("nan"), 0.0]}, {}])
async def test_unusable_embeddings_are_dropped_so_nobody_is_misnamed(monkeypatch, audio, embeddings):
    got = await make(monkeypatch, Fake(embeddings), audio).transcribe(URI, None)
    assert got[0].speaker_embedding is None


@pytest.mark.parametrize("path", ["https://store.example/a.wav", "concat:a|b", "/no/such/file"])
async def test_only_a_local_file_reaches_the_decoder(monkeypatch, path):
    fake = Fake()
    with pytest.raises(SpeechEngineError) as info:
        await make(monkeypatch, fake, path).transcribe(URI, None)
    assert fake.paths == [] and "topsecret" not in str(info.value) and path not in str(info.value)


async def test_failures_never_carry_the_token(monkeypatch, audio, caplog):
    engine = make(monkeypatch, Fake(fail=True), audio)
    with caplog.at_level(logging.DEBUG), pytest.raises(SpeechEngineError, match="RuntimeError") as info:
        await engine.transcribe(URI, None)
    shown = "".join(traceback.format_exception(info.value)) + caplog.text + repr(engine)
    assert TOKEN not in shown


async def test_unaligned_chunks_are_dropped_and_their_text_is_not_logged(monkeypatch, audio, caplog):
    logger = logging.getLogger("whisperx.alignment")
    before = logger.level
    with caplog.at_level(logging.DEBUG):
        got = await make(monkeypatch, Fake(), audio).transcribe(URI, None)
    assert [r.text for r in got] == ["Guten Tag", "Ja"]
    assert "secret words" not in caplog.text and "2 unaligned" in caplog.text
    assert logger.level == before


@pytest.mark.integration
async def test_real_whisperx():
    pytest.importorskip("whisperx")
    token, path = os.environ.get("AIPLANE_TEST_HF_TOKEN"), os.environ.get("AIPLANE_TEST_AUDIO")
    if not token or not path:
        pytest.skip("AIPLANE_TEST_HF_TOKEN / AIPLANE_TEST_AUDIO not set")

    async def resolve(uri):
        return uri

    assert await WhisperXEngine(resolve, hf_token=token, model="tiny").transcribe(path, None)


async def test_a_batch_failure_is_counted_by_error_class_only(telem):
    async def resolve(uri):
        raise KeyError("signed-url-secret")

    with pytest.raises(SpeechEngineError):
        await WhisperXEngine(resolve, hf_token=TOKEN).transcribe(URI, None)
    (p,) = telem.points("aiplane.speech.engine_failures")
    assert p.value == 1 and dict(p.attributes) == {"engine": "whisperx", "error": "KeyError"}


def test_a_livekit_failure_is_counted_by_error_class_only(telem):
    from aiplane.speech.livekit_stt import _failed

    _failed(ConnectionError("key=abc"))
    (p,) = telem.points("aiplane.speech.engine_failures")
    assert dict(p.attributes) == {"engine": "livekit", "error": "ConnectionError"}
