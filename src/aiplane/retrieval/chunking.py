"""Structure-aware chunking.

Why: chunks that cross sections or cut tables in half retrieve badly and cite wrongly.
Rules: never cross a section boundary; a table is never split (an oversize table is its own
chunk); consecutive small blocks are grouped up to `max_chars`; every chunk text starts with
its heading path line ("A > B > C\\n") so the embedding and keyword index see the context.
"""
from __future__ import annotations

import re

from aiplane.core.models import Block, Chunk, DocumentTree, Section, content_hash

_SENTENCE = re.compile(r"(?<=[.!?])\s+|\n+")


def _split_text(text: str, limit: int) -> list[str]:
    """Split oversize prose on sentence or line boundaries, hard-cutting only as a last resort."""
    pieces: list[str] = []
    current = ""
    for part in _SENTENCE.split(text):
        while len(part) > limit:
            if current:
                pieces.append(current)
                current = ""
            pieces.append(part[:limit])
            part = part[limit:]
        if current and len(current) + 1 + len(part) > limit:
            pieces.append(current)
            current = part
        else:
            current = f"{current} {part}".strip()
    if current:
        pieces.append(current)
    return pieces


def _prefix(section: Section) -> str:
    path = section.heading_path or ([section.title] if section.title else [])
    return " > ".join(path) + "\n" if path else ""


def _make_chunk(
    tree: DocumentTree, section: Section, prefix: str, n: int, parts: list[tuple[Block, str]],
    collection_id: str | None, acl: list[str],
) -> Chunk:
    text = prefix + "\n\n".join(t for _, t in parts)
    block_ids: list[str] = []
    for block, _ in parts:
        if block.block_id not in block_ids:
            block_ids.append(block.block_id)
    return Chunk(
        chunk_id=f"{tree.doc_id}:{section.section_id}:{n}",
        tenant_id=tree.tenant_id,
        doc_id=tree.doc_id,
        section_id=section.section_id,
        text=text,
        page=parts[0][0].page,
        heading_path=list(section.heading_path),
        block_ids=block_ids,
        collection_id=collection_id,
        acl_principals=acl,
        content_hash=content_hash(tree.tenant_id, tree.doc_id, text),
    )


def chunk_tree(
    tree: DocumentTree,
    *,
    collection_id: str | None = None,
    acl_principals: list[str] | None = None,
    max_chars: int = 1200,
    overlap_blocks: int = 0,
) -> list[Chunk]:
    acl = sorted(set(acl_principals or []))
    chunks: list[Chunk] = []
    for section in tree.sections:
        chunks += _chunk_section(tree, section, acl, collection_id, max_chars, overlap_blocks)
    return chunks


def _chunk_section(
    tree: DocumentTree, section: Section, acl: list[str], collection_id: str | None,
    max_chars: int, overlap_blocks: int,
) -> list[Chunk]:
    prefix = _prefix(section)
    out: list[Chunk] = []
    buffer: list[tuple[Block, str]] = []
    fresh = 0  # entries in `buffer` that are new, not carried over as overlap
    size = len(prefix)

    def emit(parts: list[tuple[Block, str]]) -> None:
        out.append(_make_chunk(tree, section, prefix, len(out), parts, collection_id, acl))

    def flush(keep_overlap: bool = True) -> None:
        nonlocal buffer, size, fresh
        if fresh:
            emit(buffer)
        tail = buffer[-overlap_blocks:] if (overlap_blocks and keep_overlap and fresh) else []
        buffer = list(tail)
        fresh = 0
        size = len(prefix) + sum(len(t) + 2 for _, t in buffer)

    for block in section.blocks:
        if block.kind == "table":
            flush(keep_overlap=False)
            buffer, size = [], len(prefix)
            emit([(block, block.text)])
            continue
        for piece in _split_text(block.text, max(1, max_chars - len(prefix))):
            if fresh and size + len(piece) + 2 > max_chars:
                flush()
                if buffer and size + len(piece) + 2 > max_chars:
                    buffer, size = [], len(prefix)  # overlap does not fit, drop it
            buffer.append((block, piece))
            fresh += 1
            size += len(piece) + 2
    flush(keep_overlap=False)
    return out
