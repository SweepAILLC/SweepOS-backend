"""Intelligence documents: validate an upload, extract its text, chunk it, store it.

Limits (see the Intelligence overhaul PRD, "Documents and the context budget"):
10 MB a file, 5 files a section, PDF / DOCX / TXT / MD only, checked by file signature,
DOCX uncompressed size capped at 50 MB, extraction capped at 30 s and 200,000 characters.
Prompts never see extracted_text whole: they get the per-document brief or a few chunks.
"""
from __future__ import annotations

import hashlib
import io
import logging
import re
import threading
import uuid
import zipfile
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutureTimeout
from typing import Any, Dict, List, Optional

from sqlalchemy import text as sql_text
from sqlalchemy.orm import Session

from app.models.intelligence_document import (
    INTELLIGENCE_DOC_SECTIONS,
    IntelligenceDocument,
    IntelligenceDocumentChunk,
)

logger = logging.getLogger(__name__)

MAX_FILE_BYTES = 10 * 1024 * 1024
MAX_DOCS_PER_SECTION = 5
MAX_TEXT_CHARS = 200_000
MAX_PDF_PAGES = 300
DOCX_MAX_UNCOMPRESSED = 50 * 1024 * 1024
EXTRACT_TIMEOUT_SEC = 30
CHUNK_CHARS = 800

_TEXT_EXTS = {".txt", ".md", ".markdown"}
_EXTRACT_WORKERS = 2
_extract_pool = ThreadPoolExecutor(max_workers=_EXTRACT_WORKERS, thread_name_prefix="intel-doc-extract")
# A slot is held until the extraction thread really ends (a timed-out thread cannot be killed), so
# stuck extractions make new uploads fail fast with 503 instead of queueing into their own timeout.
_extract_slots = threading.BoundedSemaphore(_EXTRACT_WORKERS)
SLOT_WAIT_SEC = 5
_CONTROL = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f]")


class DocumentRejected(ValueError):
    """Upload refused; the message is safe to show the user."""

    def __init__(self, message: str, status_code: int = 400):
        super().__init__(message)
        self.status_code = status_code


def _ext(filename: str) -> str:
    m = re.search(r"(\.[A-Za-z0-9]{1,10})$", filename or "")
    return m.group(1).lower() if m else ""


def detect_kind(filename: str, data: bytes) -> str:
    """'pdf' | 'docx' | 'text', from the file's own bytes, not its claimed type."""
    ext = _ext(filename)
    if data.startswith(b"%PDF-"):
        return "pdf"
    if data.startswith(b"PK\x03\x04"):
        if ext != ".docx":
            raise DocumentRejected("Only PDF, Word (.docx), .txt and .md files are supported.")
        try:
            with zipfile.ZipFile(io.BytesIO(data)) as zf:
                names = set(zf.namelist())
                total = sum(i.file_size for i in zf.infolist())
        except zipfile.BadZipFile:
            raise DocumentRejected("That Word file looks damaged.")
        if "word/document.xml" not in names:
            raise DocumentRejected("That file is not a Word document.")
        if total > DOCX_MAX_UNCOMPRESSED:
            raise DocumentRejected("That Word file is too large once opened.")
        return "docx"
    if ext in _TEXT_EXTS:
        if b"\x00" in data[:8192]:
            raise DocumentRejected("That text file has binary content.")
        return "text"
    raise DocumentRejected("Only PDF, Word (.docx), .txt and .md files are supported.")


def _extract_pdf(data: bytes) -> str:
    from pypdf import PdfReader

    reader = PdfReader(io.BytesIO(data))
    if reader.is_encrypted:
        raise DocumentRejected("That PDF is password-protected.")
    parts: List[str] = []
    size = 0
    for i, page in enumerate(reader.pages):
        if i >= MAX_PDF_PAGES or size >= MAX_TEXT_CHARS:
            break
        t = page.extract_text() or ""
        parts.append(t)
        size += len(t)
    return "\n\n".join(parts)


def _extract_docx(data: bytes) -> str:
    import docx

    d = docx.Document(io.BytesIO(data))
    parts = [p.text for p in d.paragraphs]
    for table in d.tables:
        for row in table.rows:
            parts.append(" | ".join(c.text for c in row.cells))
    return "\n".join(parts)


def _extract(kind: str, data: bytes) -> str:
    if kind == "pdf":
        return _extract_pdf(data)
    if kind == "docx":
        return _extract_docx(data)
    return data.decode("utf-8", errors="replace")


def clean_text(text: str) -> str:
    text = _CONTROL.sub("", text.replace("\r\n", "\n").replace("\r", "\n"))
    text = re.sub(r"[ \t]+\n", "\n", text)
    text = re.sub(r"\n{3,}", "\n\n", text)
    return text.strip()[:MAX_TEXT_CHARS]


def section_lock(db: Session, org_id: uuid.UUID, user_id: uuid.UUID, section: str) -> None:
    """Serialize writes to one user's section until the transaction ends (Postgres advisory lock)."""
    if db.get_bind().dialect.name != "postgresql":
        return
    db.execute(
        sql_text("select pg_advisory_xact_lock(hashtext(:k))"),
        {"k": f"intel-doc:{org_id}:{user_id}:{section}"},
    )


def extract_text(kind: str, data: bytes) -> str:
    """Extract with a hard time limit so a hostile PDF cannot hold a request open."""
    if not _extract_slots.acquire(timeout=SLOT_WAIT_SEC):
        raise DocumentRejected("Busy reading other files. Try again in a minute.", 503)
    try:
        future = _extract_pool.submit(_extract, kind, data)
    except Exception:
        _extract_slots.release()
        raise
    future.add_done_callback(lambda _f: _extract_slots.release())
    try:
        raw = future.result(timeout=EXTRACT_TIMEOUT_SEC)
    except FutureTimeout:
        future.cancel()
        raise DocumentRejected("That file took too long to read.")
    except DocumentRejected:
        raise
    except Exception as exc:  # parser errors on malformed files
        logger.info("intelligence doc extract failed kind=%s err=%s", kind, type(exc).__name__)
        raise DocumentRejected("Could not read text from that file.")
    text = clean_text(raw)
    if not text:
        raise DocumentRejected("No readable text in that file. Scanned PDFs are not supported yet.")
    return text


def chunk_text(text: str, size: int = CHUNK_CHARS) -> List[str]:
    """Split on paragraph breaks into pieces of at most `size` characters."""
    chunks: List[str] = []
    buf = ""
    for para in re.split(r"\n\s*\n", text):
        para = para.strip()
        if not para:
            continue
        while len(para) > size:
            if buf:
                chunks.append(buf)
                buf = ""
            cut = para.rfind(" ", 0, size)
            cut = cut if cut > size // 2 else size
            chunks.append(para[:cut].strip())
            para = para[cut:].strip()
        if buf and len(buf) + 2 + len(para) > size:
            chunks.append(buf)
            buf = para
        else:
            buf = f"{buf}\n\n{para}" if buf else para
    if buf:
        chunks.append(buf)
    return chunks


def validate_section(section: str) -> str:
    s = (section or "").strip().lower()
    if s not in INTELLIGENCE_DOC_SECTIONS:
        raise DocumentRejected("Unknown section.", status_code=422)
    return s


def _owned(db: Session, org_id: uuid.UUID, user_id: uuid.UUID):
    return db.query(IntelligenceDocument).filter(
        IntelligenceDocument.org_id == org_id, IntelligenceDocument.user_id == user_id
    )


def create_document(
    db: Session,
    *,
    org_id: uuid.UUID,
    user_id: uuid.UUID,
    section: str,
    filename: str,
    mime_type: Optional[str],
    data: bytes,
) -> IntelligenceDocument:
    section = validate_section(section)
    if not data:
        raise DocumentRejected("That file is empty.")
    if len(data) > MAX_FILE_BYTES:
        raise DocumentRejected("Files can be up to 10 MB.", status_code=413)
    sha = hashlib.sha256(data).hexdigest()

    def check_room() -> None:
        owned = _owned(db, org_id, user_id).filter(IntelligenceDocument.section == section)
        if owned.count() >= MAX_DOCS_PER_SECTION:
            raise DocumentRejected(f"A section holds up to {MAX_DOCS_PER_SECTION} documents. Remove one first.", 409)
        if owned.filter(IntelligenceDocument.content_sha256 == sha).first() is not None:
            raise DocumentRejected("That file is already in this section.", 409)

    check_room()  # cheap early answer before reading the file
    kind = detect_kind(filename, data)
    text = extract_text(kind, data)
    # Check again under a per-section lock held until commit, so parallel uploads cannot pass
    # the limit or store the same file twice.
    section_lock(db, org_id, user_id, section)
    check_room()
    doc = IntelligenceDocument(
        id=uuid.uuid4(),
        org_id=org_id,
        user_id=user_id,
        section=section,
        filename=(filename or "document")[:255],
        mime_type=(mime_type or "")[:100] or None,
        size_bytes=len(data),
        content_sha256=sha,
        extracted_text=text,
        status="processing",
    )
    db.add(doc)
    db.flush()
    for i, piece in enumerate(chunk_text(text)):
        db.add(IntelligenceDocumentChunk(id=uuid.uuid4(), document_id=doc.id, org_id=org_id, ordinal=i, content=piece))
    db.commit()
    db.refresh(doc)
    return doc


def list_documents(
    db: Session, *, org_id: uuid.UUID, user_id: uuid.UUID, section: Optional[str] = None
) -> List[IntelligenceDocument]:
    q = _owned(db, org_id, user_id)
    if section:
        q = q.filter(IntelligenceDocument.section == validate_section(section))
    return q.order_by(IntelligenceDocument.created_at.asc(), IntelligenceDocument.id.asc()).all()


def delete_document(
    db: Session, *, org_id: uuid.UUID, user_id: uuid.UUID, document_id: uuid.UUID
) -> Optional[str]:
    """Delete one of the user's documents; returns its section, or None if not theirs."""
    doc = _owned(db, org_id, user_id).filter(IntelligenceDocument.id == document_id).first()
    if doc is None:
        return None
    section = doc.section
    db.delete(doc)
    db.commit()
    return section


def serialize_document(doc: IntelligenceDocument) -> Dict[str, Any]:
    return {
        "id": str(doc.id),
        "section": doc.section,
        "filename": doc.filename,
        "size_bytes": doc.size_bytes,
        "char_count": len(doc.extracted_text or ""),
        "status": doc.status,
        "brief": doc.brief,
        "error": doc.error,
        "created_at": doc.created_at.isoformat() if doc.created_at else None,
    }
