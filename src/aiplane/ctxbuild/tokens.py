"""Token counting: exact via tiktoken when available, otherwise a conservative estimate."""
from __future__ import annotations

import math
from functools import lru_cache
from typing import Any

from ..core.models import ModelSpec

_CHARS_PER_TOKEN = 3.0


@lru_cache(maxsize=16)
def _encoding(name: str) -> Any | None:
    try:
        import tiktoken

        return tiktoken.get_encoding(name)
    except Exception:  # noqa: BLE001  missing package or offline download failure
        return None


class TokenCounter:
    """Counts tokens for one model. `exact` is False when the estimate is in use."""

    def __init__(self, model: ModelSpec):
        self.model = model
        self._enc = _encoding(model.tokenizer) if model.tokenizer else None
        self.exact: bool = self._enc is not None

    def count(self, text: str) -> int:
        if not text:
            return 0
        if self._enc is not None:
            return len(self._enc.encode(text, disallowed_special=()))
        return math.ceil(len(text) / _CHARS_PER_TOKEN)
