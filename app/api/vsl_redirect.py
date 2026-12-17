"""Tracked fulfillment VSL redirect: ``GET /r/vsl/{token}``."""
from __future__ import annotations

import logging

from fastapi import APIRouter, Depends, HTTPException
from fastapi.responses import RedirectResponse
from sqlalchemy.orm import Session

from app.db.session import get_db

LOG = logging.getLogger(__name__)
router = APIRouter(tags=["vsl-redirect"])


@router.get("/r/vsl/{token}")
def redirect_vsl_click(token: str, db: Session = Depends(get_db)):
    """Log the click, ping ops Discord, then redirect to the configured VSL URL."""
    from app.services.vsl_fulfillment import record_vsl_click

    row = record_vsl_click(db, token)
    if row is None:
        raise HTTPException(status_code=404, detail="Unknown or expired VSL link")
    target = (row.target_vsl_url or "").strip()
    if not target:
        raise HTTPException(status_code=410, detail="VSL URL is no longer available")
    try:
        db.commit()
    except Exception:
        LOG.exception("vsl click commit failed token=%s", token[:12])
        db.rollback()
        # Still redirect — click logging is best-effort relative to the client experience.
    return RedirectResponse(url=target, status_code=302)
