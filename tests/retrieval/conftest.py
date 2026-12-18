from __future__ import annotations

import io

import pytest

from aiplane.core.llm import FakeLLM
from aiplane.core.models import DocumentBlob


def blob(text: str, doc_id: str = "d1", tenant: str = "t1", **kw) -> DocumentBlob:
    return DocumentBlob(
        tenant_id=tenant, doc_id=doc_id, filename=kw.pop("filename", "x.md"),
        media_type=kw.pop("media_type", "text/markdown"), data=text.encode(), **kw,
    )


@pytest.fixture
def llm() -> FakeLLM:
    return FakeLLM()


def make_pptx(slides: list[dict]) -> bytes:
    from pptx import Presentation
    from pptx.util import Inches

    prs = Presentation()
    for spec in slides:
        slide = prs.slides.add_slide(prs.slide_layouts[1])
        slide.shapes.title.text = spec["title"]
        slide.placeholders[1].text_frame.text = "\n".join(spec.get("body", [""]))
        if spec.get("table"):
            rows = spec["table"]
            shape = slide.shapes.add_table(len(rows), len(rows[0]), Inches(1), Inches(4), Inches(6), Inches(2))
            for r, row in enumerate(rows):
                for c, val in enumerate(row):
                    shape.table.cell(r, c).text = val
        if spec.get("notes"):
            slide.notes_slide.notes_text_frame.text = spec["notes"]
    out = io.BytesIO()
    prs.save(out)
    return out.getvalue()


def make_docx() -> bytes:
    import docx

    d = docx.Document()
    d.add_heading("Board Pack", level=1)
    d.add_paragraph("Intro paragraph.")
    d.add_heading("Finance", level=2)
    d.add_paragraph("Revenue grew.")
    d.add_paragraph("first point", style="List Bullet")
    d.add_paragraph("second point", style="List Bullet")
    t = d.add_table(rows=2, cols=2)
    t.cell(0, 0).text, t.cell(0, 1).text = "Item", "Amount"
    t.cell(1, 0).text, t.cell(1, 1).text = "Cash", "10"
    d.add_heading("Risk", level=2)
    d.add_paragraph("Risk text.")
    out = io.BytesIO()
    d.save(out)
    return out.getvalue()
