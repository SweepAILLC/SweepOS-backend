"""Upload, list and delete documents that give an Intelligence section extra context."""
from __future__ import annotations

import uuid
from typing import Optional

from fastapi import APIRouter, BackgroundTasks, Depends, File, Form, HTTPException, Request, UploadFile
from sqlalchemy.orm import Session

from app.api.deps import get_current_user
from app.core.rate_limit import check_sliding_window
from app.db.session import get_db
from app.long_jobs import schedule_background_work
from app.models.user import User
from app.services import intelligence_documents as svc
from app.services.intelligence_digest import digest_document, refresh_rollup_job

router = APIRouter()

UPLOADS_PER_WINDOW = 20
UPLOAD_WINDOW_SEC = 600


def _org_id(user: User) -> uuid.UUID:
    return getattr(user, "selected_org_id", None) or user.org_id


@router.get("")
def list_intelligence_documents(
    section: Optional[str] = None,
    current_user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
):
    try:
        docs = svc.list_documents(db, org_id=_org_id(current_user), user_id=current_user.id, section=section)
    except svc.DocumentRejected as exc:
        raise HTTPException(status_code=exc.status_code, detail=str(exc))
    return {"documents": [svc.serialize_document(d) for d in docs]}


@router.post("", status_code=201)
def upload_intelligence_document(
    request: Request,
    background_tasks: BackgroundTasks,
    section: str = Form(...),
    file: UploadFile = File(...),
    current_user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
):
    check_sliding_window(
        f"intel_doc_upload:{current_user.id}",
        UPLOADS_PER_WINDOW,
        UPLOAD_WINDOW_SEC,
        endpoint_name="upload_intelligence_document",
    )
    # Sync handler on purpose: extraction can take seconds, so it runs in FastAPI's threadpool
    # and never blocks the event loop.
    data = file.file.read(svc.MAX_FILE_BYTES + 1)
    if len(data) > svc.MAX_FILE_BYTES:
        raise HTTPException(status_code=413, detail="Files can be up to 10 MB.")
    try:
        doc = svc.create_document(
            db,
            org_id=_org_id(current_user),
            user_id=current_user.id,
            section=section,
            filename=file.filename or "document",
            mime_type=file.content_type,
            data=data,
        )
    except svc.DocumentRejected as exc:
        raise HTTPException(status_code=exc.status_code, detail=str(exc))
    schedule_background_work(digest_document, background_tasks, str(doc.id))
    return svc.serialize_document(doc)


@router.delete("/{document_id}", status_code=204)
def delete_intelligence_document(
    document_id: uuid.UUID,
    background_tasks: BackgroundTasks,
    current_user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
):
    org_id = _org_id(current_user)
    section = svc.delete_document(db, org_id=org_id, user_id=current_user.id, document_id=document_id)
    if section is None:
        raise HTTPException(status_code=404, detail="Document not found")
    schedule_background_work(refresh_rollup_job, background_tasks, str(org_id), str(current_user.id), section)
    return None
