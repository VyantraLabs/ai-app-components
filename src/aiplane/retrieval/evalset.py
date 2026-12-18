"""Retrieval evaluation harness for CI gates on chunking, embedding or ranking changes.

A case names the chunk ids and/or (doc_id, page) pairs that count as correct answers.
recall@k per case = expected items found in the top k / expected items; the reported
`recall_at_k` is the mean. `hit_rate` is the share of cases with at least one correct passage in
the top k. MRR is the mean of 1 / rank of the first correct passage (0 when none).
"""
from __future__ import annotations

from typing import Any

from pydantic import BaseModel, Field

from aiplane.core.models import Passage, SearchRequest, SearchScope
from aiplane.core.ports import Retriever


class EvalCase(BaseModel):
    query: str
    user_id: str
    expected_chunk_ids: list[str] = Field(default_factory=list)
    expected_doc_pages: list[tuple[str, int]] = Field(default_factory=list)
    scope: SearchScope = Field(default_factory=SearchScope)


def _is_relevant(p: Passage, case: EvalCase) -> bool:
    page = (p.citation.doc_id, p.citation.page)
    return p.chunk_id in case.expected_chunk_ids or page in {tuple(x) for x in case.expected_doc_pages}


def score_case(case: EvalCase, passages: list[Passage]) -> dict[str, Any]:
    expected = [("chunk", c) for c in case.expected_chunk_ids] + [("page", tuple(x)) for x in case.expected_doc_pages]
    if not expected:
        raise ValueError(f"case has no expected results: {case.query!r}")
    found = {c for c in case.expected_chunk_ids if any(p.chunk_id == c for p in passages)}
    pages = {tuple(x) for x in case.expected_doc_pages if any((p.citation.doc_id, p.citation.page) == tuple(x) for p in passages)}
    rank = next((i for i, p in enumerate(passages, 1) if _is_relevant(p, case)), None)
    return {
        "query": case.query,
        "recall": (len(found) + len(pages)) / len(expected),
        "reciprocal_rank": 1.0 / rank if rank else 0.0,
        "hit": rank is not None,
    }


async def run_eval(service: Retriever, tenant_id: str, cases: list[EvalCase], k: int = 8) -> dict[str, Any]:
    results = []
    for case in cases:
        passages = await service.search(
            SearchRequest(tenant_id=tenant_id, user_id=case.user_id, query=case.query, scope=case.scope, k=k)
        )
        results.append(score_case(case, passages[:k]))
    n = len(results)
    return {
        "k": k,
        "n": n,
        "recall_at_k": sum(r["recall"] for r in results) / n if n else 0.0,
        "hit_rate": sum(1 for r in results if r["hit"]) / n if n else 0.0,
        "mrr": sum(r["reciprocal_rank"] for r in results) / n if n else 0.0,
        "cases": results,
    }
