import pytest
from src_fakes import OLE_MAGIC, ooxml

from aiplane.core.models import DocumentBlob
from aiplane.retrieval.sources import IntakePolicy, sniff_media_type
from aiplane.retrieval.sources.intake import DOCX, PDF, PLAIN, PPTX, XLSX


def blob(data: bytes, name: str = "x.md") -> DocumentBlob:
    return DocumentBlob(tenant_id="t", doc_id="d", filename=name, media_type="text/markdown", data=data)


def test_sniff_beats_filename():
    assert sniff_media_type(b"%PDF-1.7\n...", "notes.md") == PDF
    assert sniff_media_type(ooxml("pptx"), "report.docx") == PPTX
    assert sniff_media_type(ooxml("docx"), "x.pptx") == DOCX
    assert sniff_media_type(ooxml("xlsx"), "x.docx") == XLSX
    assert sniff_media_type(b"hello world", "deck.pptx") == PLAIN
    assert sniff_media_type(b"# T\n", "a.md") == "text/markdown"
    assert sniff_media_type(b"\x00\x01\x02\xff", "a.md") == "application/octet-stream"
    assert sniff_media_type(OLE_MAGIC + b"x", "old.doc") == "application/msword"
    assert sniff_media_type(b"PK\x03\x04garbage", "a.docx") == "application/octet-stream"


async def test_check_accepts_supported_and_rejects_unsupported():
    p = IntakePolicy()
    assert (await p.check(blob(b"# hi\n"))).ok
    assert (await p.check(blob(ooxml("docx"), "a.bin"))).ok
    assert (await p.check(blob(ooxml("xlsx"), "a.xlsx"))).ok
    assert (await p.check(blob(b"PK\x03\x04junk", "a.xlsx"))).reason == "unsupported_type"
    assert (await p.check(blob(b"\x00\x01\xff\xfe", "a.md"))).reason == "unsupported_type"
    assert (await p.check(blob(b""))).reason == "empty"


async def test_oversize():
    assert (await IntakePolicy(max_bytes=10).check(blob(b"x" * 11))).reason == "too_large"


async def test_password_protected():
    p = IntakePolicy()
    enc_pdf = b"%PDF-1.6\n1 0 obj<<>>endobj\ntrailer<</Encrypt 5 0 R/Root 1 0 R>>\n%%EOF"
    assert (await p.check(blob(enc_pdf, "a.pdf"))).reason == "password_protected"
    plain_pdf = b"%PDF-1.6\ntrailer<</Root 1 0 R>>\n%%EOF"
    assert (await p.check(blob(plain_pdf, "a.pdf"))).ok
    ole = OLE_MAGIC + b"\x00" * 64 + "EncryptedPackage".encode("utf-16-le") + b"\x00" * 64
    assert (await p.check(blob(ole, "a.docx"))).reason == "password_protected"
    # a legacy OLE file that is not encrypted is simply not supported
    assert (await p.check(blob(OLE_MAGIC + b"\x00" * 64, "a.doc"))).reason == "unsupported_type"


async def test_zip_bomb_by_size_ratio_and_entries():
    bomb = ooxml("docx", {"word/big.xml": b"0" * 5_000_000})
    assert (await IntakePolicy(max_compression_ratio=100).check(blob(bomb, "a.docx"))).reason == "zip_bomb"
    assert (await IntakePolicy(max_uncompressed_bytes=1_000_000, max_compression_ratio=1e9).check(
        blob(bomb, "a.docx"))).reason == "zip_bomb"
    many = ooxml("docx", {f"word/{i}.xml": b"x" for i in range(30)})
    assert (await IntakePolicy(max_zip_entries=10).check(blob(many, "a.docx"))).reason == "zip_bomb"
    assert (await IntakePolicy().check(blob(ooxml("docx"), "a.docx"))).ok


@pytest.mark.parametrize("hook,reason", [
    (lambda d, n: False, "malware_scan_failed"),
    (lambda d, n: True, ""),
])
async def test_scan_hook_sync(hook, reason):
    d = await IntakePolicy(scan=hook).check(blob(b"# a\n"))
    assert d.reason == reason and d.ok == (reason == "")


async def test_scan_hook_async_and_error_fail_closed():
    async def dirty(data, name):
        return False

    def boom(data, name):
        raise RuntimeError("scanner down")

    assert (await IntakePolicy(scan=dirty).check(blob(b"# a\n"))).reason == "malware_scan_failed"
    assert (await IntakePolicy(scan=boom).check(blob(b"# a\n"))).reason == "malware_scan_failed"
