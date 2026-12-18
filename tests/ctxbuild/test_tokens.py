import math

from aiplane.core.models import ModelSpec
from aiplane.ctxbuild import tokens as T


def test_estimate_when_no_tokenizer():
    c = T.TokenCounter(ModelSpec(name="m", context_window=1000))
    assert not c.exact
    assert c.count("") == 0
    assert c.count("abcdefg") == math.ceil(7 / 3.0)


def test_falls_back_when_encoding_unavailable(monkeypatch):
    T._encoding.cache_clear()
    monkeypatch.setattr(T, "_encoding", lambda name: None)
    c = T.TokenCounter(ModelSpec(name="m", context_window=1000, tokenizer="o200k_base"))
    assert not c.exact and c.count("abcdef") == 2


def test_uses_encoding_when_available(monkeypatch):
    class Enc:
        def encode(self, text, disallowed_special=()):
            return text.split()

    monkeypatch.setattr(T, "_encoding", lambda name: Enc())
    c = T.TokenCounter(ModelSpec(name="m", context_window=1000, tokenizer="x"))
    assert c.exact and c.count("a b c") == 3
