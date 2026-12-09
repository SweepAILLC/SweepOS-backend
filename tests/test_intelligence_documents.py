"""Intelligence documents: file checks, text extraction, chunking (pure), and the upload API
end to end on real Postgres when TEST_POSTGRES_URL is set (one rolled-back transaction)."""
import io
import os
import uuid
import zipfile

import pytest

from app.services import intelligence_documents as svc

PG_URL = os.environ.get("TEST_POSTGRES_URL")


def make_pdf(text: str) -> bytes:
    """Smallest valid one-page PDF with `text` in Helvetica, xref offsets computed."""
    stream = f"BT /F1 12 Tf 72 720 Td ({text}) Tj ET".encode()
    objs = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
        b"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Contents 4 0 R "
        b"/Resources << /Font << /F1 5 0 R >> >> >>",
        b"<< /Length " + str(len(stream)).encode() + b" >>\nstream\n" + stream + b"\nendstream",
        b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
    ]
    out = io.BytesIO()
    out.write(b"%PDF-1.4\n")
    offsets = []
    for i, body in enumerate(objs, start=1):
        offsets.append(out.tell())
        out.write(f"{i} 0 obj\n".encode() + body + b"\nendobj\n")
    xref = out.tell()
    out.write(f"xref\n0 {len(objs) + 1}\n0000000000 65535 f \n".encode())
    for off in offsets:
        out.write(f"{off:010d} 00000 n \n".encode())
    out.write(f"trailer\n<< /Size {len(objs) + 1} /Root 1 0 R >>\nstartxref\n{xref}\n%%EOF\n".encode())
    return out.getvalue()


def make_docx(paragraphs) -> bytes:
    import docx

    d = docx.Document()
    for p in paragraphs:
        d.add_paragraph(p)
    buf = io.BytesIO()
    d.save(buf)
    return buf.getvalue()


# ---- pure ----

def test_detects_by_signature_not_extension():
    assert svc.detect_kind("offer.pdf", make_pdf("hi")) == "pdf"
    assert svc.detect_kind("renamed.txt", make_pdf("hi")) == "pdf"
    assert svc.detect_kind("deck.docx", make_docx(["hi"])) == "docx"
    assert svc.detect_kind("notes.md", b"# Notes\nhello") == "text"


def test_rejects_unsupported_and_disguised_files():
    with pytest.raises(svc.DocumentRejected):
        svc.detect_kind("image.png", b"\x89PNG\r\n\x1a\n....")
    with pytest.raises(svc.DocumentRejected):
        svc.detect_kind("notes.txt", b"abc\x00\x01binary")
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("payload.bin", "x")
    with pytest.raises(svc.DocumentRejected):
        svc.detect_kind("fake.docx", buf.getvalue())  # zip without word/document.xml
    with pytest.raises(svc.DocumentRejected):
        svc.detect_kind("archive.zip", buf.getvalue())


def test_rejects_docx_that_inflates_past_cap():
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("word/document.xml", "<w/>")
        zf.writestr("word/bomb.xml", b"0" * (svc.DOCX_MAX_UNCOMPRESSED + 1))
    with pytest.raises(svc.DocumentRejected, match="too large"):
        svc.detect_kind("bomb.docx", buf.getvalue())


def test_extracts_pdf_and_docx_text():
    assert "Inner Circle coaching" in svc.extract_text("pdf", make_pdf("Inner Circle coaching"))
    assert svc.extract_text("docx", make_docx(["Line one", "Line two"])) == "Line one\nLine two"


def test_empty_text_is_rejected():
    with pytest.raises(svc.DocumentRejected, match="No readable text"):
        svc.extract_text("text", b"   \n\n ")


def test_clean_text_strips_control_chars_and_caps():
    assert svc.clean_text("a\x07b\r\n\n\n\nc") == "ab\n\nc"
    assert len(svc.clean_text("x" * (svc.MAX_TEXT_CHARS + 50))) == svc.MAX_TEXT_CHARS


def test_chunks_respect_size_and_keep_all_text():
    text = "\n\n".join(["word " * 60, "short para", "x" * 2000])
    chunks = svc.chunk_text(text, size=800)
    assert all(len(c) <= 800 for c in chunks)
    assert "".join(chunks).replace("\n", "").replace(" ", "") == text.replace("\n", "").replace(" ", "")


def test_unknown_section_rejected():
    with pytest.raises(svc.DocumentRejected):
        svc.validate_section("samples")
    assert svc.validate_section("Templates") == "templates"


# ---- API on Postgres ----

@pytest.fixture()
def db():
    if not PG_URL:
        pytest.skip("TEST_POSTGRES_URL not set")
    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session

    engine = create_engine(PG_URL)
    conn = engine.connect()
    outer = conn.begin()
    session = Session(bind=conn, join_transaction_mode="create_savepoint", autoflush=False)
    try:
        yield session
    finally:
        session.close()
        outer.rollback()
        conn.close()
        engine.dispose()


def _user(db, org=None):
    from app.models.organization import Organization
    from app.models.user import User

    if org is None:
        org = Organization(id=uuid.uuid4(), name=f"intel-doc-{uuid.uuid4().hex[:6]}")
        db.add(org)
        db.flush()
    u = User(id=uuid.uuid4(), org_id=org.id, email=f"{uuid.uuid4().hex[:8]}@example.test")
    db.add(u)
    db.flush()
    return org, u


def _api(db, user):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from app.api import intelligence_documents as api
    from app.api.deps import get_current_user
    from app.db.session import get_db

    app = FastAPI()
    app.include_router(api.router, prefix="/intelligence/documents")
    app.dependency_overrides[get_db] = lambda: db
    app.dependency_overrides[get_current_user] = lambda: user
    return TestClient(app)


def _upload(client, section, name, data):
    return client.post("/intelligence/documents", data={"section": section}, files={"file": (name, data)})


@pytest.fixture(autouse=False)
def no_rate_limit(monkeypatch):
    """No rate limit, and background jobs recorded instead of run (they open their own session)."""
    jobs = []
    monkeypatch.setattr("app.api.intelligence_documents.check_sliding_window", lambda *a, **k: None)
    monkeypatch.setattr(
        "app.api.intelligence_documents.schedule_background_work",
        lambda fn, _bg, *args, **_k: jobs.append((fn.__name__, args)),
    )
    return jobs


def test_upload_list_delete_round_trip(db, no_rate_limit):
    from app.models.intelligence_document import IntelligenceDocumentChunk

    _, user = _user(db)
    c = _api(db, user)
    r = _upload(c, "offers", "offer.pdf", make_pdf("Twelve week Inner Circle program"))
    assert r.status_code == 201, r.text
    doc = r.json()
    assert doc["section"] == "offers" and doc["status"] == "processing" and doc["char_count"] > 0
    chunks = db.query(IntelligenceDocumentChunk).filter_by(document_id=uuid.UUID(doc["id"])).all()
    assert len(chunks) == 1 and "Inner Circle" in chunks[0].content

    listed = c.get("/intelligence/documents", params={"section": "offers"}).json()["documents"]
    assert [d["id"] for d in listed] == [doc["id"]]
    assert c.get("/intelligence/documents", params={"section": "brand"}).json()["documents"] == []

    assert no_rate_limit[0] == ("digest_document", (doc["id"],))
    assert c.delete(f"/intelligence/documents/{doc['id']}").status_code == 204
    assert no_rate_limit[-1] == ("refresh_rollup_job", (str(user.org_id), str(user.id), "offers"))
    assert c.get("/intelligence/documents").json()["documents"] == []
    assert db.query(IntelligenceDocumentChunk).filter_by(document_id=uuid.UUID(doc["id"])).count() == 0


def test_chunks_are_full_text_searchable(db, no_rate_limit):
    from sqlalchemy import text

    _, user = _user(db)
    c = _api(db, user)
    _upload(c, "sales", "script.txt", b"When price comes up, return to the cost of staying stuck.")
    hits = db.execute(
        text("select count(*) from intelligence_document_chunks where org_id = :o and tsv @@ plainto_tsquery('english', 'price stuck')"),
        {"o": user.org_id},
    ).scalar()
    assert hits == 1


def test_duplicate_and_section_cap(db, no_rate_limit):
    _, user = _user(db)
    c = _api(db, user)
    assert _upload(c, "brand", "a.txt", b"story one").status_code == 201
    dup = _upload(c, "brand", "a-copy.txt", b"story one")
    assert dup.status_code == 409 and "already" in dup.json()["detail"]
    for i in range(2, svc.MAX_DOCS_PER_SECTION + 1):
        assert _upload(c, "brand", f"{i}.txt", f"story {i}".encode()).status_code == 201
    over = _upload(c, "brand", "six.txt", b"story six")
    assert over.status_code == 409 and "up to 5" in over.json()["detail"]


def test_rejections_return_readable_errors(db, no_rate_limit):
    _, user = _user(db)
    c = _api(db, user)
    assert _upload(c, "voice", "pic.png", b"\x89PNG\r\n\x1a\nxx").status_code == 400
    assert _upload(c, "nope", "a.txt", b"hi").status_code == 422
    big = b"a" * (svc.MAX_FILE_BYTES + 1)
    assert _upload(c, "voice", "big.txt", big).status_code == 413


def test_documents_are_private_to_their_owner_and_org(db, no_rate_limit):
    org, owner = _user(db)
    _, teammate = _user(db, org)
    _, outsider = _user(db)
    doc = _upload(_api(db, owner), "voice", "v.txt", b"my voice").json()

    for other in (teammate, outsider):
        oc = _api(db, other)
        assert oc.get("/intelligence/documents").json()["documents"] == []
        assert oc.delete(f"/intelligence/documents/{doc['id']}").status_code == 404
    assert len(_api(db, owner).get("/intelligence/documents").json()["documents"]) == 1


def test_pdf_decompression_bomb_is_rejected_not_expanded():
    """A small PDF whose content stream inflates past pypdf's 75 MB cap is refused cleanly."""
    import io
    import zlib

    from pypdf import PdfWriter
    from pypdf.generic import NameObject, StreamObject

    from app.services import intelligence_documents as svc

    writer = PdfWriter()
    page = writer.add_blank_page(width=200, height=200)
    bomb = StreamObject()
    bomb._data = zlib.compress(b" " * (100 * 1024 * 1024), 9)
    bomb[NameObject("/Filter")] = NameObject("/FlateDecode")
    page[NameObject("/Contents")] = writer._add_object(bomb)
    buf = io.BytesIO()
    writer.write(buf)
    data = buf.getvalue()
    assert len(data) < svc.MAX_FILE_BYTES

    # pypdf itself must refuse to inflate the stream (not merely find no text after inflating it).
    from pypdf import PdfReader
    from pypdf.errors import LimitReachedError

    with pytest.raises(LimitReachedError):
        PdfReader(io.BytesIO(data)).pages[0]["/Contents"].get_object().get_data()
    with pytest.raises(svc.DocumentRejected):
        svc.extract_text("pdf", data)
