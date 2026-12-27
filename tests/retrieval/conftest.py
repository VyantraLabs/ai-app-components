from __future__ import annotations

import pytest

from aiplane.core.llm import FakeLLM


@pytest.fixture
def llm() -> FakeLLM:
    return FakeLLM()
