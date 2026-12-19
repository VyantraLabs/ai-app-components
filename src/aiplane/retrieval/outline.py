"""The outline of a `DocumentTree`."""
from __future__ import annotations

from aiplane.core.models import DocumentTree


def outline(tree: DocumentTree) -> list[dict]:
    return [
        {
            "section_id": s.section_id,
            "title": s.title,
            "level": s.level,
            "page_start": s.page_start,
            "heading_path": list(s.heading_path),
        }
        for s in tree.sections
    ]
