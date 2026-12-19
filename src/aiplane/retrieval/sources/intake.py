"""Intake checks run on every sourced file before it is parsed.

The file name and the source's declared media type are hints only: the type is decided from the
bytes. Files that cannot be indexed safely or usefully are rejected with a short reason code
(`empty`, `too_large`, `password_protected`, `zip_bomb`, `unsupported_type`,
`malware_scan_failed`) so a source report can say why. A file that passes here but breaks a
parsing limit (time, memory, pages, cells, XML elements) is rejected the same way, with
`parse_limit_exceeded`.
"""
from __future__ import annotations

import codecs
import inspect
import io
import re
import zipfile
from collections.abc import Awaitable, Callable
from dataclasses import dataclass

from aiplane.core.models import DocumentBlob

PDF = "application/pdf"
PPTX = "application/vnd.openxmlformats-officedocument.presentationml.presentation"
DOCX = "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
XLSX = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
OLE = "application/x-ole-storage"
ZIP = "application/zip"
MARKDOWN = "text/markdown"
PLAIN = "text/plain"
OCTET = "application/octet-stream"

_OLE_MAGIC = b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1"
_OLE_BY_EXT = {
    "doc": "application/msword",
    "ppt": "application/vnd.ms-powerpoint",
    "xls": "application/vnd.ms-excel",
}
_OOXML_DIRS = (("ppt/", PPTX), ("word/", DOCX), ("xl/", XLSX))
_ENCRYPTED_PACKAGE = "EncryptedPackage".encode("utf-16-le")
_PDF_ENCRYPT = re.compile(rb"/Encrypt\b")

# What the retrieval parsers can read today.
DEFAULT_ALLOWED = frozenset({PDF, PPTX, DOCX, XLSX, MARKDOWN, PLAIN})


def _ext(filename: str) -> str:
    return filename.rsplit(".", 1)[-1].lower() if "." in filename else ""


def _looks_like_text(data: bytes) -> bool:
    head = data[:8192]
    if b"\x00" in head:
        return False
    try:
        codecs.getincrementaldecoder("utf-8")().decode(head, final=False)
    except UnicodeDecodeError:
        return False
    return True


def sniff_media_type(data: bytes, filename: str = "") -> str:
    """Media type from magic bytes. `filename` only breaks ties inside a family
    (legacy Office formats share one container; markdown and plain text are both text)."""
    if b"%PDF-" in data[:1024]:
        return PDF
    if data.startswith(b"PK\x03\x04"):
        try:
            with zipfile.ZipFile(io.BytesIO(data)) as z:
                names = z.namelist()
        except zipfile.BadZipFile:
            return OCTET
        if "[Content_Types].xml" in names:
            for prefix, media in _OOXML_DIRS:
                if any(n.startswith(prefix) for n in names):
                    return media
        return ZIP
    if data.startswith(_OLE_MAGIC):
        return _OLE_BY_EXT.get(_ext(filename), OLE)
    if _looks_like_text(data):
        return MARKDOWN if _ext(filename) in ("md", "markdown") else PLAIN
    return OCTET


@dataclass(frozen=True)
class IntakeDecision:
    ok: bool
    reason: str = ""


# A scan hook gets the bytes and file name and returns True when the file is clean. It may be
# sync or async. An exception counts as not clean.
ScanHook = Callable[[bytes, str], "bool | Awaitable[bool]"]


@dataclass
class IntakePolicy:
    max_bytes: int = 50 * 1024 * 1024
    allowed_types: frozenset[str] = DEFAULT_ALLOWED
    scan: ScanHook | None = None
    max_uncompressed_bytes: int = 500 * 1024 * 1024
    max_compression_ratio: float = 200.0
    max_zip_entries: int = 20_000

    def _is_encrypted(self, data: bytes, media: str) -> bool:
        if media == PDF:
            return bool(_PDF_ENCRYPT.search(data))
        if media in (OLE, *_OLE_BY_EXT.values()):
            # Encrypted OOXML is wrapped in an OLE container holding an EncryptedPackage stream.
            return _ENCRYPTED_PACKAGE in data
        return False

    def _is_zip_bomb(self, data: bytes) -> bool:
        try:
            with zipfile.ZipFile(io.BytesIO(data)) as z:
                infos = z.infolist()
        except zipfile.BadZipFile:
            return False
        if len(infos) > self.max_zip_entries:
            return True
        total = sum(i.file_size for i in infos)
        if total > self.max_uncompressed_bytes:
            return True
        return total / max(len(data), 1) > self.max_compression_ratio

    async def check(self, blob: DocumentBlob) -> IntakeDecision:
        data = blob.data
        if not data:
            return IntakeDecision(False, "empty")
        if len(data) > self.max_bytes:
            return IntakeDecision(False, "too_large")
        media = sniff_media_type(data, blob.filename)
        if self._is_encrypted(data, media):
            return IntakeDecision(False, "password_protected")
        if data.startswith(b"PK\x03\x04") and self._is_zip_bomb(data):
            return IntakeDecision(False, "zip_bomb")
        if media not in self.allowed_types:
            return IntakeDecision(False, "unsupported_type")
        if self.scan is not None:
            try:
                clean = self.scan(data, blob.filename)
                if inspect.isawaitable(clean):
                    clean = await clean
            except Exception:  # noqa: BLE001 - per-item isolation, reported not raised
                return IntakeDecision(False, "malware_scan_failed")
            if not clean:
                return IntakeDecision(False, "malware_scan_failed")
        return IntakeDecision(True)
