"""Helpers shared by the retrieval tests (not conftest: another top-level `conftest` module would shadow it in a whole-suite run)."""
from __future__ import annotations

import io

from aiplane.core.models import DocumentBlob


def blob(text: str, doc_id: str = "d1", tenant: str = "t1", **kw) -> DocumentBlob:
    return DocumentBlob(
        tenant_id=tenant, doc_id=doc_id, filename=kw.pop("filename", "x.md"),
        media_type=kw.pop("media_type", "text/markdown"), data=text.encode(), **kw,
    )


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


def make_xlsx() -> bytes:
    import openpyxl

    book = openpyxl.Workbook()
    revenue = book.active
    revenue.title = "Revenue"
    for row in [["Code", "Amount"], ["007", "1.50"], ["a|b", 5]]:
        revenue.append(row)
    revenue["A8"], revenue["B8"], revenue["A9"], revenue["B9"] = "Region", "Total", "EU", 7
    book.create_sheet("Notes")["A1"] = "Just a note"
    hidden = book.create_sheet("Hidden")
    hidden.append(["secret", "value"])
    hidden.sheet_state = "hidden"
    out = io.BytesIO()
    book.save(out)
    return out.getvalue()


def make_pdf() -> bytes:
    """Two pages with a running header and footer, headings, paragraphs, bullets and a ruled
    table with a caption. Written by hand so the tests need no PDF library."""

    def text(x, y, value, size=11, font=1):
        return f"BT /F{font} {size} Tf {x} {y} Td ({value}) Tj ET"

    def running(number):
        return [text(72, 765, "ACME Confidential", 8), text(290, 30, f"Page {number} of 2", 8)]

    table = [f"72 {y} m 522 {y} l S" for y in (550, 528, 506, 484)]
    table += [f"{x} 550 m {x} 484 l S" for x in (72, 222, 372, 522)]
    rows = [["Item", "Amount", "Change"], ["Cash", "1.50", "007"], ["Debt", "200", "-3"]]
    for i, row in enumerate(rows):
        table += [text(78 + j * 150, 535 - i * 22, v, font=2 if i == 0 else 1) for j, v in enumerate(row)]
    pages = [
        running(1) + [
            text(72, 710, "Quarterly Board Report", 22, 2),
            text(72, 665, "1. Finance", 15, 2),
            text(72, 640, "Revenue grew strongly during the quarter because new customers signed"),
            text(72, 626, "multi year contracts and churn stayed low across every region we serve."),
            text(90, 600, "- first bullet point about revenue"),
            text(90, 584, "- second bullet point about costs"),
            *table,
            text(72, 470, "Table 1: Balance summary for the quarter", 9),
        ],
        running(2) + [
            text(72, 710, "2. Risk", 15, 2),
            text(72, 685, "The main risk is supplier concentration which the board reviews monthly."),
            text(72, 671, "Mitigation plans are in place and are tracked by the operations team."),
        ],
    ]
    font = b"<< /Type /Font /Subtype /Type1 /BaseFont /%s >>"
    objects = [b"<< /Type /Catalog /Pages 2 0 R >>", b"", font % b"Helvetica", font % b"Helvetica-Bold"]
    kids = []
    for ops in pages:
        stream = "\n".join(ops).encode("latin-1")
        objects.append(b"<< /Length %d >>\nstream\n%s\nendstream" % (len(stream), stream))
        objects.append(
            b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents %d 0 R "
            b"/Resources << /Font << /F1 3 0 R /F2 4 0 R >> >> >>" % len(objects)
        )
        kids.append(b"%d 0 R" % len(objects))
    objects[1] = b"<< /Type /Pages /Count %d /Kids [%s] >>" % (len(kids), b" ".join(kids))
    out = bytearray(b"%PDF-1.4\n")
    offsets = []
    for number, body in enumerate(objects, start=1):
        offsets.append(len(out))
        out += b"%d 0 obj\n%s\nendobj\n" % (number, body)
    start = len(out)
    out += b"xref\n0 %d\n0000000000 65535 f \n" % (len(objects) + 1)
    out += b"".join(b"%010d 00000 n \n" % offset for offset in offsets)
    out += b"trailer\n<< /Size %d /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF" % (len(objects) + 1, start)
    return bytes(out)
