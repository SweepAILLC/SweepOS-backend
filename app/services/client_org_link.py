"""Link a client in Sweep's own pipeline to that client's consulting org.

Sweep coaches its consulting clients as pipeline clients in the main org, while each
client also has their own org (with its roadmap). The two are linked by email: a
main-org client whose email belongs to a user of exactly one consulting org.

What the link drives:
- Program dates: the pipeline drawer's program start/end and the org's program dates
  (which the roadmap runs on) mirror each other. Editing either updates both.
- Call takeaways: completed Fathom call insights for the client become draft tasks on
  that org's roadmap (see roadmap_call_tasks), and the drawer stops showing them.

An email matching users of more than one consulting org is ambiguous and links to
nothing, rather than guessing.
"""
from __future__ import annotations

import logging
import uuid
from datetime import date, datetime, time
from typing import List, Optional

from sqlalchemy import func, or_
from sqlalchemy.orm import Session

from app.models.client import Client
from app.models.organization import Organization
from app.models.user import User
from app.models.user_organization import UserOrganization

_log = logging.getLogger(__name__)


def _main_org_id() -> uuid.UUID:
    from app.api.deps import MAIN_ORG_ID

    return MAIN_ORG_ID


def _consulting_org_ids_for_email(db: Session, email: str) -> List[uuid.UUID]:
    """Consulting orgs (not the main org) where a user with this email is a member."""
    from app.core.consulting import is_consulting_tier

    users = db.query(User.id, User.org_id).filter(func.lower(User.email) == email.lower()).all()
    if not users:
        return []
    org_ids = {u.org_id for u in users if u.org_id}
    org_ids |= {
        oid
        for (oid,) in db.query(UserOrganization.org_id).filter(UserOrganization.user_id.in_([u.id for u in users]))
    }
    org_ids.discard(_main_org_id())
    if not org_ids:
        return []
    rows = db.query(Organization.id, Organization.consulting_tier).filter(Organization.id.in_(list(org_ids))).all()
    return [oid for oid, tier in rows if is_consulting_tier(tier)]


def linked_org_for_client(db: Session, client: Client) -> Optional[Organization]:
    """The consulting org this main-org pipeline client runs, or None."""
    if client is None or str(client.org_id) != str(_main_org_id()) or not (client.email or "").strip():
        return None
    ids = _consulting_org_ids_for_email(db, client.email.strip())
    if len(ids) != 1:
        return None
    return db.query(Organization).filter(Organization.id == ids[0]).first()


def linked_client_for_org(db: Session, org: Organization) -> Optional[Client]:
    """The main-org pipeline client for this consulting org, or None. Prefers the org
    owner's email, then the most recently updated match; skips emails that are linked
    to more than one consulting org."""
    if org is None or str(org.id) == str(_main_org_id()):
        return None
    member_ids = [uid for (uid,) in db.query(UserOrganization.user_id).filter(UserOrganization.org_id == org.id)]
    cond = or_(User.org_id == org.id, User.id.in_(member_ids)) if member_ids else (User.org_id == org.id)
    emails = {(e or "").strip().lower(): role for e, role in db.query(User.email, User.role).filter(cond) if (e or "").strip()}
    if not emails:
        return None
    clients = (
        db.query(Client)
        .filter(Client.org_id == _main_org_id(), func.lower(Client.email).in_(list(emails)))
        .order_by(Client.updated_at.desc())
        .all()
    )
    clients = [c for c in clients if _consulting_org_ids_for_email(db, c.email) == [org.id]]
    if not clients:
        return None
    owners = [c for c in clients if "OWNER" in str(emails.get(c.email.lower())).upper()]
    return (owners or clients)[0]


def _as_date(v) -> Optional[date]:
    if v is None:
        return None
    return v.date() if isinstance(v, datetime) else v


def push_client_program_to_org(db: Session, client: Client) -> Optional[Organization]:
    """Pipeline drawer → org (and its roadmap). Needs both dates; clearing them in the
    drawer leaves the org's program alone rather than wiping a running roadmap."""
    org = linked_org_for_client(db, client)
    if org is None:
        return None
    start, end = _as_date(client.program_start_date), _as_date(client.program_end_date)
    if not start or not end or end < start:
        return None
    from app.services import client_roadmap as rm

    # The roadmap caps a program's length; keep the org within it.
    end = min(end, rm.roadmap_end(start, rm.MAX_PROGRAM_MONTHS))
    if org.program_start_date == start and org.program_end_date == end:
        return org
    org.program_start_date = start
    org.program_end_date = end
    from app.services.client_roadmap_view import sync_roadmap_to_program

    sync_roadmap_to_program(db, org)
    _log.info("program dates client=%s -> org=%s %s..%s", client.id, org.id, start, end)
    return org


def push_org_program_to_client(db: Session, org: Organization) -> Optional[Client]:
    """Org / roadmap → pipeline drawer."""
    start, end = _as_date(org.program_start_date), _as_date(org.program_end_date)
    if not start or not end:
        return None
    client = linked_client_for_org(db, org)
    if client is None:
        return None
    if _as_date(client.program_start_date) == start and _as_date(client.program_end_date) == end:
        return client
    client.program_start_date = datetime.combine(start, time.min)
    client.program_end_date = datetime.combine(end, time.min)
    client.program_duration_days = max(1, (end - start).days)
    client.update_program_dates()
    client.program_progress_percent = client.calculate_progress()
    client.updated_at = datetime.utcnow()
    _log.info("program dates org=%s -> client=%s %s..%s", org.id, client.id, start, end)
    return client
