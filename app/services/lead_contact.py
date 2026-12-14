"""Contact details for leads named in org emails (daily leads digest, weekly report).

One query per email, always scoped to the org. Every value is escaped and every link is
built here from a validated value, so a stored phone or Instagram field can never become
an arbitrary href in an email.
"""
from __future__ import annotations

import html
import re
import uuid
from dataclasses import dataclass
from typing import Dict, Iterable, Optional
from urllib.parse import quote, urlparse

from sqlalchemy.orm import Session

from app.models.client import Client

_EMAIL_RE = re.compile(r"^[^@\s<>\"']+@[^@\s<>\"']+\.[^@\s<>\"']+$")
_IG_HANDLE_RE = re.compile(r"^[A-Za-z0-9._]{1,30}$")
_IG_HOSTS = {"instagram.com", "www.instagram.com", "m.instagram.com"}


@dataclass(frozen=True)
class LeadContact:
    client_id: uuid.UUID
    name: str
    email: Optional[str]
    phone: Optional[str]
    instagram: Optional[str]  # bare handle, no @

    @property
    def first_name(self) -> str:
        return (self.name.split(" ", 1)[0] if self.name else "") or "Lead"


def clean_email(value: Optional[str]) -> Optional[str]:
    v = (value or "").strip()
    return v if v and len(v) <= 254 and _EMAIL_RE.match(v) else None


def clean_phone(value: Optional[str]) -> Optional[str]:
    """Keep a leading + and the digits; anything with fewer than 7 digits is not a phone."""
    v = (value or "").strip()
    if not v:
        return None
    digits = re.sub(r"\D", "", v)
    if len(digits) < 7 or len(digits) > 15:
        return None
    return ("+" if v.startswith("+") else "") + digits


def clean_instagram(value: Optional[str]) -> Optional[str]:
    """Accept '@handle', 'handle' or an instagram.com profile URL; return the bare handle."""
    v = (value or "").strip()
    if not v:
        return None
    if "/" in v or v.lower().startswith("http"):
        url = v if v.lower().startswith("http") else "https://" + v
        try:
            parsed = urlparse(url)
        except ValueError:
            return None
        if (parsed.hostname or "").lower() not in _IG_HOSTS:
            return None
        parts = [p for p in (parsed.path or "").split("/") if p]
        if not parts:
            return None
        v = parts[0]
    v = v.lstrip("@")
    return v if _IG_HANDLE_RE.match(v) else None


def display_name(first: Optional[str], last: Optional[str], email: Optional[str]) -> str:
    name = " ".join(p.strip() for p in (first or "", last or "") if p and p.strip())
    return name or (email or "").split("@", 1)[0] or "Unnamed lead"


def load_contacts(db: Session, org_id: uuid.UUID, client_ids: Iterable[Optional[uuid.UUID]]) -> Dict[uuid.UUID, LeadContact]:
    ids = list({cid for cid in client_ids if cid})
    if not ids:
        return {}
    rows = (
        db.query(Client.id, Client.first_name, Client.last_name, Client.email, Client.phone, Client.instagram)
        .filter(Client.org_id == org_id, Client.id.in_(ids))
        .all()
    )
    return {
        r.id: LeadContact(
            client_id=r.id,
            name=display_name(r.first_name, r.last_name, r.email),
            email=clean_email(r.email),
            phone=clean_phone(r.phone),
            instagram=clean_instagram(r.instagram),
        )
        for r in rows
    }


def contact_links_html(contact: Optional[LeadContact]) -> str:
    """'email · phone · @handle' as links; a muted note when nothing is on file."""
    if contact is None:
        return ""
    parts = []
    if contact.email:
        parts.append(
            f"<a href='mailto:{html.escape(quote(contact.email, safe='@.+-_'))}'>{html.escape(contact.email)}</a>"
        )
    if contact.phone:
        parts.append(f"<a href='tel:{html.escape(contact.phone)}'>{html.escape(contact.phone)}</a>")
    if contact.instagram:
        parts.append(
            f"<a href='https://instagram.com/{html.escape(contact.instagram)}'>@{html.escape(contact.instagram)}</a>"
        )
    if not parts:
        return "<span style='color:#9ca3af;'>No contact details on file</span>"
    return " · ".join(parts)
