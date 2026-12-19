from pathlib import Path

import pytest

from aiplane.core.config import load_config
from aiplane.core.models import Citation, Passage, SearchRequest
from aiplane_packs.meetings import CONFIG_PATH


@pytest.fixture(scope="session")
def cfg():
    return load_config(Path(__file__).parents[2] / "config/default.yaml", CONFIG_PATH)


def passage(n=1, score=0.9, doc="d1"):
    return Passage(
        chunk_id=f"c{n}", text=f"fact number {n} about capital", score=score,
        citation=Citation(doc_id=doc, page=n, block_id=f"b{n}"),
    )


class FakeRetriever:
    def __init__(self, passages=None):
        self.passages = passages if passages is not None else [passage(1), passage(2)]
        self.requests: list[SearchRequest] = []

    async def search(self, request):
        self.requests.append(request)
        return list(self.passages)
