"""Each prompt consumer passes the user's Intelligence documents through
attach_document_context. Real Postgres, rolled back; no LLM calls."""
import os
import uuid

import pytest

PG_URL = os.environ.get("TEST_POSTGRES_URL")
pytestmark = pytest.mark.skipif(not PG_URL, reason="TEST_POSTGRES_URL not set")


@pytest.fixture()
def db():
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


def _owner_with_doc(db, section="voice", brief="Short sentences, no jargon.", body=None):
    from app.models.intelligence_document import IntelligenceDocument, IntelligenceDocumentChunk
    from app.models.organization import Organization
    from app.models.user import User, UserRole

    org = Organization(id=uuid.uuid4(), name=f"cons-{uuid.uuid4().hex[:6]}")
    db.add(org)
    db.flush()
    user = User(
        id=uuid.uuid4(), org_id=org.id, email=f"{uuid.uuid4().hex[:8]}@example.test",
        role=UserRole.OWNER, ai_profile={"writing_tone": "Warm", "sales_tactics": "Lead with an audit."},
    )
    db.add(user)
    db.flush()
    d = IntelligenceDocument(
        id=uuid.uuid4(), org_id=org.id, user_id=user.id, section=section, filename="doc.txt", size_bytes=1,
        content_sha256=uuid.uuid4().hex * 2, extracted_text=body or brief, brief=brief, status="ready",
    )
    db.add(d)
    db.flush()
    db.add(IntelligenceDocumentChunk(id=uuid.uuid4(), document_id=d.id, org_id=org.id, ordinal=0, content=body or brief))
    db.flush()
    return org, user


def test_automation_email_profile_includes_documents(db):
    from app.services.automation_engine import resolve_ai_profile_context

    org, _ = _owner_with_doc(db)
    profile, _ = resolve_ai_profile_context(db, org.id)
    assert profile["writing_tone"] == "Warm"
    assert profile["documents"] == [{"section": "voice", "source": "doc.txt", "text": "Short sentences, no jargon."}]


def test_recommendation_email_context_includes_documents_and_excerpts(db):
    from app.models.client import Client, LifecycleState
    from app.services.ai_recommendation_email_draft import build_conversion_email_context

    org, user = _owner_with_doc(
        db, section="offers", brief="Inner Circle, 12 weeks.", body="Inner Circle includes a quarterly strategy day."
    )
    client = Client(
        id=uuid.uuid4(), org_id=org.id, first_name="Ana", last_name="Rivera", email=f"{uuid.uuid4().hex[:8]}@c.test",
        lifecycle_state=LifecycleState.ACTIVE, meta={},
    )
    db.add(client)
    db.flush()
    ctx = build_conversion_email_context(db, client, org.id, sender_user=user, doc_query="strategy day")
    profile = next(v for v in ctx.values() if isinstance(v, dict) and "documents" in v)
    assert profile["documents"][0]["text"] == "Inner Circle, 12 weeks."
    assert profile["document_excerpts"][0]["text"] == "Inner Circle includes a quarterly strategy day."


def test_content_transcript_analysis_prompt_includes_documents(db):
    from unittest.mock import patch

    from app.services import content_studio_service as css

    org, user = _owner_with_doc(db, section="brand", brief="Mission: free coaches from admin.")
    with patch.object(css, "chat_json", return_value={"components": []}) as m:
        css.analyze_transcript_llm(db, org.id, "transcript text", "sales", None, user)
    prompts = " ".join(str(a) for a in m.call_args.args)
    assert "Mission: free coaches from admin." in prompts and "Warm" in prompts


def test_call_analysis_sales_lens_includes_sales_documents(db):
    from app.services.user_ai_profile_context import resolve_org_sales_lens

    org, _ = _owner_with_doc(db, section="sales", brief="Handles price by reframing cost of inaction.")
    lens = resolve_org_sales_lens(db, org.id)
    assert lens["sales_tactics"] == "Lead with an audit."
    assert lens["documents"][0]["text"] == "Handles price by reframing cost of inaction."
