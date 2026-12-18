"""Context builder: budgeted, deterministic prompt assembly with citation support."""
from .builder import BuiltPrompt, ContextBuilder, ContextOverflow, Slot, Trim
from .evidence import evidence_slot, extract_citation_ids, verify_citations
from .tokens import TokenCounter

__all__ = [
    "BuiltPrompt",
    "ContextBuilder",
    "ContextOverflow",
    "Slot",
    "TokenCounter",
    "Trim",
    "evidence_slot",
    "extract_citation_ids",
    "verify_citations",
]
