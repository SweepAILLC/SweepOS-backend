"""
Connection health: which integrations an org has to reconnect.

GET /integrations/connection-health  - the signed-in org's broken connections (banner)
GET /admin/integration-health        - every org's, for platform admins
"""
from __future__ import annotations

from typing import List, Optional

from fastapi import APIRouter, Depends
from pydantic import BaseModel
from sqlalchemy.orm import Session

from app.api.deps import get_current_user, get_db, require_admin
from app.models.user import User
from app.services import integration_health

router = APIRouter()
admin_router = APIRouter()


class BrokenConnection(BaseModel):
    org_id: str
    provider: str
    capability: str  # "credentials" (nothing syncs) | "webhooks" (polling still works)
    label: str
    title: str
    fix: str
    last_error: Optional[str] = None
    broken_since: Optional[str] = None
    last_checked_at: Optional[str] = None


class BrokenConnectionWithOrg(BrokenConnection):
    org_name: Optional[str] = None


@router.get("", response_model=List[BrokenConnection])
def get_connection_health(
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Broken connections for the selected org. Empty list when everything is healthy."""
    org_id = getattr(current_user, "selected_org_id", current_user.org_id)
    return integration_health.broken_for_org(db, org_id)


@admin_router.get("/integration-health", response_model=List[BrokenConnectionWithOrg])
def get_integration_health_across_orgs(
    db: Session = Depends(get_db),
    admin_user: User = Depends(require_admin),  # noqa: ARG001
):
    """Every org's broken connections, oldest break first, for follow-up."""
    return integration_health.broken_across_orgs(db)
