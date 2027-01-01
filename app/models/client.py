from sqlalchemy import Column, String, DateTime, Numeric, JSON, Integer, SmallInteger, Text, ForeignKey, Index, or_, TypeDecorator, event, func, inspect, select
from sqlalchemy.orm import Session
from sqlalchemy.dialects.postgresql import UUID
import uuid
import re
from datetime import datetime, timedelta, timezone
from typing import Optional
import enum
from app.db.session import Base


def _as_naive_utc(dt: Optional[datetime]) -> Optional[datetime]:
    """Avoid TypeError comparing tz-aware program dates with naive utcnow()."""
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt
    return dt.astimezone(timezone.utc).replace(tzinfo=None)


class LifecycleState(str, enum.Enum):
    COLD_LEAD = "cold_lead"
    ENGAGED = "engaged"
    BOOKED = "booked"
    NO_SHOW = "no_show"
    # The sales call happened and did not close. No follow-up clock: the card stays
    # until someone moves it, the lead books again, or pays.
    NO_CLOSE = "no_close"
    ACTIVE = "active"
    OFFBOARDING = "offboarding"
    DEAD = "dead"


# Retired stage names still present in the Postgres enum, old snapshots, CSVs,
# and API callers. Migration 128 rewrote the rows; this covers everything else.
LEGACY_LIFECYCLE_ALIASES = {
    "warm_lead": LifecycleState.BOOKED,
    "nurturing": LifecycleState.ENGAGED,
    "qualified": LifecycleState.ENGAGED,
}


def parse_lifecycle_state_from_db(raw: object) -> LifecycleState:
    """Map DB lifecyclestate (any legacy casing or retired name) to LifecycleState."""
    if raw is None:
        return LifecycleState.ENGAGED
    if isinstance(raw, LifecycleState):
        return raw
    key = str(raw).strip().lower()
    if key in LEGACY_LIFECYCLE_ALIASES:
        return LEGACY_LIFECYCLE_ALIASES[key]
    try:
        return LifecycleState(key)
    except ValueError:
        return LifecycleState.ENGAGED


def lifecyclestate_bind_value(state: LifecycleState | str) -> str:
    """
    PostgreSQL lifecyclestate label for raw SQL / legacy DBs.

    Older production DBs store UPPERCASE labels (DEAD, COLD_LEAD); migration 047 adds
    lowercase. Prefer uppercase on bind so column moves work before migrations run.
    """
    if isinstance(state, LifecycleState):
        key = state.value
    else:
        key = str(state).strip().lower()
    if key in LEGACY_LIFECYCLE_ALIASES:
        key = LEGACY_LIFECYCLE_ALIASES[key].value
    return key.upper()


class PgLifecycleState(TypeDecorator):
    """Bind lifecycle values using labels that exist on legacy PostgreSQL enums."""

    impl = String(32)
    cache_ok = True

    def process_bind_param(self, value, dialect):
        if value is None:
            return None
        if isinstance(value, LifecycleState):
            return lifecyclestate_bind_value(value)
        return lifecyclestate_bind_value(str(value))

    def process_result_value(self, value, dialect):
        if value is None:
            return None
        return parse_lifecycle_state_from_db(value)


# Pre-payment pipeline stages (funnel → engaged → booked → active).
PRE_PAYMENT_LIFECYCLE_STATES = frozenset(
    {
        LifecycleState.COLD_LEAD,
        LifecycleState.ENGAGED,
        LifecycleState.BOOKED,
        LifecycleState.NO_SHOW,
        LifecycleState.NO_CLOSE,
    }
)

def lifecycle_state_in(*states: "LifecycleState"):
    """
    Case-insensitive lifecycle filter. Older rows carry lowercase labels
    (cold_lead) while the ORM binds UPPERCASE (COLD_LEAD), so a plain
    Client.lifecycle_state.in_(...) silently skips the lowercase rows.
    """
    from sqlalchemy import String, cast

    return func.lower(cast(Client.lifecycle_state, String)).in_([s.value for s in states])


# Stages that show follow-up urgency bars and receive lead call-insight rules.
LEAD_PIPELINE_LIFECYCLE_STATES = PRE_PAYMENT_LIFECYCLE_STATES


# Client.meta key: conversations a person linked to the card, as {thread id: {"handle": bool,
# "stage": lifecycle state or None, "booked": True}}. handle: the link filled in the Instagram
# handle. stage: the card's stage when it was linked, None before booking. booked: only set once
# the lead booked, paid or had its sales call while the conversation was on the card.
# Undoing a link restores only what the link changed.
LINKS_META = "instagram_links"
# Client.meta key: the setter credit those conversations gave, newest last, as
# [[thread id, user id or None], ...]. The first entry has no thread: the setter from before.
CREDIT_META = "instagram_credit"
# Client.meta key: True once the card was combined with another one that had, or itself had, an
# Instagram conversation, so it is no longer only a chat's lead.
MERGED_META = "instagram_merged"
LINK_KEYS = (LINKS_META, CREDIT_META, MERGED_META)


class Client(Base):
    __tablename__ = "clients"
    __table_args__ = (Index("ix_clients_org_setter", "org_id", "setter_user_id"),)

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    org_id = Column(UUID(as_uuid=True), ForeignKey("organizations.id"), nullable=False, index=True)
    tenant_id = Column(UUID(as_uuid=True), nullable=True)  # Deprecated: use org_id instead, kept for backward compatibility
    first_name = Column(String, nullable=True)
    last_name = Column(String, nullable=True)
    email = Column(String, index=True, nullable=True)  # Primary email (backward compat)
    emails = Column(JSON, nullable=True)  # Additional emails: list of strings, e.g. ["a@x.com", "b@x.com"]
    phone = Column(String, nullable=True)
    instagram = Column(String, nullable=True)
    dialed_at = Column(DateTime, nullable=True)
    lifecycle_state = Column(
        PgLifecycleState(),
        default=LifecycleState.ENGAGED,
        nullable=False,
    )
    # Attribution channel — set automatically at creation (create_lead_from_funnel
    # sets both when the client came from a tracked funnel), not asked for later.
    source_channel = Column(String, nullable=True, default="organic")  # "organic" | "paid"
    source_funnel_id = Column(UUID(as_uuid=True), ForeignKey("funnels.id"), nullable=True)
    # Setter credit: the DM owner, kept in step while the lead is pre-booking and frozen
    # once it books (instagram_dm_assignment.sync_setter).
    setter_user_id = Column(UUID(as_uuid=True), ForeignKey("users.id", ondelete="SET NULL"), nullable=True)
    # When the lead opted in, if later than created_at (GHL sync, re-attribution).
    # Funnel opt-in counts use coalesce(opted_in_at, created_at).
    opted_in_at = Column(DateTime(timezone=True), nullable=True)
    last_activity_at = Column(DateTime, nullable=True)
    stripe_customer_id = Column(String, nullable=True, index=True)
    estimated_mrr = Column(Numeric(10, 2), default=0, nullable=False)
    lifetime_revenue_cents = Column(Integer, default=0, nullable=False)  # Lifetime revenue in cents
    notes = Column(Text, nullable=True)  # Client notes
    meta = Column(JSON, nullable=True)
    # Intelligence offer ladder slot + payment-plan tracking (total/paid in cents)
    offer_enrollment = Column(JSON, nullable=True)

    # Lead score (app/services/lead_score.py): deterministic 0-100 from funnel,
    # call and engagement signals. Band: high (>=70) / medium (40-69) / low.
    lead_score = Column(SmallInteger, nullable=True)
    lead_score_band = Column(String(8), nullable=True)
    lead_score_factors = Column(JSON, nullable=True)
    lead_score_at = Column(DateTime, nullable=True)
    # Operator pin: 'high' | 'low' | None. Overrides the band, not the score.
    lead_priority_override = Column(String(8), nullable=True)
    
    # Program tracking fields
    program_start_date = Column(DateTime, nullable=True)  # When the program started
    program_duration_days = Column(Integer, nullable=True)  # Program duration in days
    program_end_date = Column(DateTime, nullable=True, index=True)  # Calculated: start_date + duration_days
    program_progress_percent = Column(Numeric(5, 2), nullable=True)  # Calculated progress percentage (0-100)
    
    created_at = Column(DateTime, default=datetime.utcnow, nullable=False)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow, nullable=False)
    
    def calculate_progress(self) -> Optional[float]:
        """
        Calculate program progress percentage based on current date.
        Returns 0-100, or None if program not set.
        """
        start = _as_naive_utc(self.program_start_date)
        if not start or not self.program_duration_days:
            return None

        now = datetime.utcnow()
        end_date = _as_naive_utc(self.program_end_date)
        if end_date is None:
            end_date = start + timedelta(days=self.program_duration_days)

        if now < start:
            return 0.0
        if now >= end_date:
            return 100.0

        total_duration = (end_date - start).total_seconds()
        elapsed = (now - start).total_seconds()
        if total_duration <= 0:
            return None
        progress = (elapsed / total_duration) * 100.0

        return min(100.0, max(0.0, progress))
    
    def update_program_dates(self):
        """Update program dates based on start_date and end_date or duration."""
        if self.program_start_date is not None:
            self.program_start_date = _as_naive_utc(self.program_start_date)
        if self.program_end_date is not None:
            self.program_end_date = _as_naive_utc(self.program_end_date)

        if self.program_start_date and self.program_end_date:
            # Calculate duration from start and end dates
            duration = (self.program_end_date - self.program_start_date).days
            if duration > 0:
                self.program_duration_days = duration
            else:
                self.program_duration_days = None
                self.program_end_date = None
        elif self.program_start_date and self.program_duration_days:
            # Calculate end date from start date and duration
            self.program_end_date = self.program_start_date + timedelta(days=self.program_duration_days)
        else:
            self.program_end_date = None
            if not self.program_start_date:
                self.program_duration_days = None

    def get_all_emails_normalized(self) -> set:
        """Return set of normalized (lowercase, no whitespace) emails for this client: primary email + emails list."""
        out = set()
        if self.email:
            out.add(re.sub(r'\s+', '', self.email.lower().strip()))
        if self.emails and isinstance(self.emails, list):
            for e in self.emails:
                if e and isinstance(e, str):
                    out.add(re.sub(r'\s+', '', e.lower().strip()))
        return out


def find_client_by_email(db: Session, org_id: uuid.UUID, email: str) -> Optional[Client]:
    """Find a client in the org by any of their emails (primary or emails list)."""
    if not email:
        return None
    normalized = re.sub(r'\s+', '', email.lower().strip())
    if not normalized:
        return None
    # Primary email first (single indexed-friendly query) — the common case.
    primary = (
        db.query(Client)
        .filter(Client.org_id == org_id, func.lower(func.trim(Client.email)) == normalized)
        .order_by(Client.created_at.asc())
        .first()
    )
    if primary is not None:
        return primary
    # Secondary emails live in a JSON list on merged profiles only, so this scan
    # stays small: a merged contact keeps matching on every email it absorbed.
    candidates = (
        db.query(Client)
        .filter(Client.org_id == org_id, Client.emails.isnot(None))
        .order_by(Client.created_at.asc())
        .all()
    )
    for c in candidates:
        if normalized in c.get_all_emails_normalized():
            return c
    return None


def normalize_phone(phone: Optional[str]) -> str:
    """
    Digits-only phone key for matching.
    US numbers with a leading country code 1 are normalized to 10 digits.
    """
    if not phone or not isinstance(phone, str):
        return ""
    digits = re.sub(r"\D", "", phone.strip())
    if len(digits) == 11 and digits.startswith("1"):
        return digits[1:]
    return digits


def find_client_by_phone(db: Session, org_id: uuid.UUID, phone: str) -> Optional[Client]:
    """Find a client in the org whose phone matches (digits-normalized)."""
    target = normalize_phone(phone)
    if not target or len(target) < 7:
        # Too short to be a reliable match key
        return None
    candidates = (
        db.query(Client)
        .filter(Client.org_id == org_id, Client.phone.isnot(None))
        .all()
    )
    for c in candidates:
        if normalize_phone(c.phone) == target:
            return c
    return None


# Entering one of these means the lead booked, paid, or had its sales call.
_EARNED_STATES = (LifecycleState.BOOKED, LifecycleState.ACTIVE, LifecycleState.NO_CLOSE)


def changes_link_records(client: Client) -> None:
    """Call before changing the link records in meta, holding the card. Any other change to meta
    keeps the records that are in the database."""
    client._link_records_changed = True


@event.listens_for(Client, "before_update")
def _keep_link_records(mapper, connection, client: Client) -> None:
    """Many places rewrite all of meta, some from a card they read a while ago, so the link
    records are taken from the row unless linking itself changed them. A lead that books, pays or
    has its call while a conversation is linked is noted on the link: its setter stays earned,
    even if the lead lapses again later."""
    state = inspect(client)
    stage = state.attrs.lifecycle_state.history.added
    earned = bool(stage) and stage[0] in _EARNED_STATES
    writes_meta = state.attrs.meta.history.has_changes()
    ours = client.__dict__.pop("_link_records_changed", False)
    if not earned and (ours or not writes_meta):
        return
    # key_share: as strong as the lock this update takes, so inserts that point at the card do not
    # wait. It is taken a little earlier, before the flush writes any of its cards.
    table = Client.__table__
    row = connection.execute(
        select(table.c.lifecycle_state, table.c.meta)
        .where(table.c.id == client.id)
        .with_for_update(key_share=True)
    ).first()
    if row is None:
        return
    saved = row.meta if isinstance(row.meta, dict) else {}
    current = client.meta if isinstance(client.meta, dict) else {}
    meta = current if writes_meta else saved
    records = {k: v for k, v in (current if ours else saved).items() if k in LINK_KEYS}
    links = records.get(LINKS_META)
    if earned and links and row.lifecycle_state != stage[0]:
        records[LINKS_META] = {t: {**link, "booked": True} for t, link in links.items()}
    if records != {k: v for k, v in current.items() if k in LINK_KEYS}:
        client.meta = {**{k: v for k, v in meta.items() if k not in LINK_KEYS}, **records}
