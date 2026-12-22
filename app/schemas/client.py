import re
import uuid
from decimal import Decimal
from datetime import datetime, timezone
from typing import Dict, Literal, List, Optional, Union

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from app.models.client import LifecycleState

_OFFER_SLOT_RE = re.compile(r"^(core|referral|custom|upsell:\d+|downsell:\d+)$")


def _naive_utc_program(dt: datetime) -> datetime:
    """Program dates are stored/compared as naive UTC (matches utcnow in model helpers)."""
    if dt.tzinfo is None:
        return dt
    return dt.astimezone(timezone.utc).replace(tzinfo=None)


def parse_optional_program_datetime(v):
    """Parse program date fields from API (ISO-Z) or datetime; always naive UTC."""
    if v is None or v == "":
        return None
    if isinstance(v, datetime):
        return _naive_utc_program(v)
    if isinstance(v, str):
        try:
            s = v
            if s.endswith("Z"):
                s = s.replace("Z", "+00:00")
            if "T" not in s and len(s) == 10:
                s = s + "T00:00:00"
            return _naive_utc_program(datetime.fromisoformat(s))
        except Exception:
            raise ValueError(f"Invalid datetime format: {v}")
    return v


class ClientBase(BaseModel):
    first_name: Optional[str] = None
    last_name: Optional[str] = None
    email: Optional[str] = None  # Primary email (backward compat)
    emails: Optional[List[str]] = None  # Additional emails; client can have multiple
    phone: Optional[str] = None
    instagram: Optional[str] = None
    lifecycle_state: LifecycleState = LifecycleState.ENGAGED
    source_channel: Optional[str] = None  # "organic" | "paid"
    source_funnel_id: Optional[uuid.UUID] = None
    stripe_customer_id: Optional[str] = None
    estimated_mrr: Optional[Union[float, Decimal]] = 0.0
    notes: Optional[str] = None
    # Program tracking fields
    program_start_date: Optional[datetime] = None
    program_duration_days: Optional[int] = None
    program_end_date: Optional[datetime] = None
    
    @field_validator('estimated_mrr', mode='before')
    @classmethod
    def convert_decimal_to_float(cls, v):
        """Convert Decimal to float for serialization"""
        if isinstance(v, Decimal):
            return float(v)
        return v if v is not None else 0.0
    
    @field_validator('email', mode='before')
    @classmethod
    def validate_email(cls, v):
        """Accept any string as email (including test emails like @stripe.test)"""
        # Just return the string as-is - no validation
        # This allows test emails that EmailStr would reject
        return str(v) if v is not None else None
    
    @field_validator('emails', mode='before')
    @classmethod
    def normalize_emails_list(cls, v):
        """Coerce DB JSON to a clean list of strings so email-only clients serialize reliably."""
        if v is None:
            return None
        if isinstance(v, list):
            out: List[str] = []
            for e in v:
                if e is None:
                    continue
                s = str(e).strip()
                if s:
                    out.append(s)
            return out if out else None
        return None

    @field_validator("program_start_date", "program_end_date", mode="before")
    @classmethod
    def parse_program_date(cls, v):
        return parse_optional_program_datetime(v)


class ClientCreate(ClientBase):
    pass


class MergeClientsRequest(BaseModel):
    """Request to merge multiple client records into one (e.g. same email)."""
    client_ids: List[uuid.UUID]


class ClientOfferEnrollmentPatch(BaseModel):
    """Maps a client to an Intelligence offer-ladder slot + optional payment-plan amounts (cents)."""

    slot: str = Field(..., min_length=3, max_length=48)
    name_snapshot: Optional[str] = Field(None, max_length=220)
    total_cents: int = Field(0, ge=0, le=1_000_000_000)
    paid_cents: int = Field(0, ge=0, le=1_000_000_000)
    currency: str = Field(default="usd", max_length=8)
    notes: Optional[str] = Field(None, max_length=2000)

    @field_validator("slot")
    @classmethod
    def validate_slot(cls, v: str) -> str:
        s = (v or "").strip()
        if not _OFFER_SLOT_RE.match(s):
            raise ValueError(
                "slot must be core, referral, custom, upsell:N, or downsell:N (e.g. upsell:0)"
            )
        return s


class ClientOfferEnrollmentPublic(BaseModel):
    """Stored enrollment plus computed balance (total − paid)."""

    slot: str
    name_snapshot: Optional[str] = None
    total_cents: int = 0
    paid_cents: int = 0
    currency: str = "usd"
    notes: Optional[str] = None
    balance_cents: int = 0

    @model_validator(mode="before")
    @classmethod
    def compute_balance(cls, data):
        if isinstance(data, dict):
            d = dict(data)
            t = int(d.get("total_cents") or 0)
            p = int(d.get("paid_cents") or 0)
            d["balance_cents"] = t - p
            return d
        return data


class ClientUpdate(BaseModel):
    first_name: Optional[str] = None
    last_name: Optional[str] = None
    email: Optional[str] = None
    emails: Optional[List[str]] = None
    phone: Optional[str] = None
    instagram: Optional[str] = None
    dialed_at: Optional[datetime] = None
    lifecycle_state: Optional[LifecycleState] = None
    source_channel: Optional[str] = None
    source_funnel_id: Optional[uuid.UUID] = None
    stripe_customer_id: Optional[str] = None
    estimated_mrr: Optional[float] = None
    notes: Optional[str] = None
    # Operator bump (e.g. after outreach); stored naive UTC like program dates.
    last_activity_at: Optional[datetime] = None
    meta: Optional[dict] = None  # e.g. sort_orders: { cold_lead: 0, warm_lead: 1 } for column ordering
    # Program tracking fields
    program_start_date: Optional[datetime] = None
    program_duration_days: Optional[int] = None
    program_end_date: Optional[datetime] = None
    program_progress_percent: Optional[float] = None
    offer_enrollment: Optional[ClientOfferEnrollmentPatch] = None
    # Operator priority pin: "high" | "low", or null to follow the lead score.
    lead_priority_override: Optional[Literal["high", "low"]] = None

    @field_validator("program_start_date", "program_end_date", mode="before")
    @classmethod
    def parse_program_dates_update(cls, v):
        return parse_optional_program_datetime(v)

    @field_validator("last_activity_at", "dialed_at", mode="before")
    @classmethod
    def parse_last_activity_update(cls, v):
        return parse_optional_program_datetime(v)


class Client(ClientBase):
    id: uuid.UUID
    tenant_id: Optional[uuid.UUID] = None
    last_activity_at: Optional[datetime] = None
    dialed_at: Optional[datetime] = None
    opted_in_at: Optional[datetime] = None  # read-only; set by funnel lead capture / GHL sync
    lifetime_revenue_cents: Optional[int] = 0
    notes: Optional[str] = None
    meta: Optional[dict] = None
    offer_enrollment: Optional[ClientOfferEnrollmentPublic] = None
    # Program tracking fields (read-only, calculated)
    program_end_date: Optional[datetime] = None
    program_progress_percent: Optional[Union[float, Decimal]] = None
    # Lead score (read-only; app/services/lead_score.py) + operator pin.
    lead_score: Optional[int] = None
    lead_score_band: Optional[str] = None
    lead_score_factors: Optional[List[dict]] = None
    lead_score_at: Optional[datetime] = None
    lead_priority_override: Optional[str] = None
    # Booked cards only, on the board list: the sales call the card waits on
    # ({"call_at", "booked_at"}, naive UTC). The Booked bar runs from booked_at to call_at.
    booked_call: Optional[Dict[str, datetime]] = None
    created_at: datetime
    updated_at: datetime

    @field_validator("offer_enrollment", mode="before")
    @classmethod
    def coerce_offer_enrollment(cls, v):
        if v is None:
            return None
        if isinstance(v, dict):
            try:
                return ClientOfferEnrollmentPublic.model_validate(v)
            except Exception:
                return None
        return v

    @field_validator('program_progress_percent', mode='before')
    @classmethod
    def coerce_program_progress_percent(cls, v):
        """SQLAlchemy may return Decimal; coerce so unnamed/email-only clients never fail validation."""
        if v is None:
            return None
        if isinstance(v, Decimal):
            return float(v)
        try:
            return float(v)
        except (TypeError, ValueError):
            return None

    @field_validator('meta', mode='before')
    @classmethod
    def coerce_meta_dict(cls, v):
        if v is None:
            return None
        if isinstance(v, dict):
            return v
        return None

    class Config:
        from_attributes = True
        json_encoders = {
            Decimal: lambda v: float(v) if v is not None else 0.0
        }


# Terminal dashboard summary (cash, MRR, top contributors) - precomputed to avoid N+1
class TerminalCashCollected(BaseModel):
    today: float = 0.0
    last_7_days: float = 0.0
    last_30_days: float = 0.0
    last_mtd: float = 0.0  # Month to date (1st of current month to now)


class TerminalCashSourceTotals(BaseModel):
    """Cash collected from one source (same window definitions as TerminalCashCollected)."""

    today: float = 0.0
    last_7_days: float = 0.0
    last_30_days: float = 0.0
    last_mtd: float = 0.0


class TerminalCashBySourceBreakdown(BaseModel):
    stripe: TerminalCashSourceTotals = Field(default_factory=TerminalCashSourceTotals)
    whop: TerminalCashSourceTotals = Field(default_factory=TerminalCashSourceTotals)
    manual: TerminalCashSourceTotals = Field(default_factory=TerminalCashSourceTotals)


class TerminalMRR(BaseModel):
    current_mrr: float = 0.0
    arr: float = 0.0


class TerminalTopContributor(BaseModel):
    client_id: str
    display_name: str
    revenue: float
    last_payment_date: Optional[str] = None
    merged_client_ids: Optional[List[str]] = None


class TerminalSummaryResponse(BaseModel):
    cash_collected: TerminalCashCollected
    mrr: TerminalMRR
    top_contributors_30d: List[TerminalTopContributor]
    top_contributors_90d: List[TerminalTopContributor]
    cash_by_source: Optional[TerminalCashBySourceBreakdown] = None
    # Active + offboarding clients (pipeline "Active Clients" metric).
    active_clients_count: int = 0


# Client health score (logic-based; AI-ready factors for future referral/testimonial/retention/upsell)
class ClientHealthFactor(BaseModel):
    key: str
    label: str
    value: Optional[Union[float, int]] = None
    raw: Optional[dict] = None
    unit: Optional[str] = None
    description: Optional[str] = None


class ClientHealthScoreResponse(BaseModel):
    client_id: str
    score: float
    grade: str
    factors: List[ClientHealthFactor]
    computed_at: Optional[str] = None
    source: Optional[str] = None  # "logic" | "ai"
    explanation: Optional[str] = None
    source_reason: Optional[str] = None  # e.g. ai_unavailable when AI requested but skipped


# AI recommendation checklist (modular actions; manual completion until call-insights pipeline)
class AIRecommendationActionOut(BaseModel):
    model_config = ConfigDict(extra="ignore")

    id: str
    title: str
    detail: Optional[str] = None
    category: Optional[str] = None
    priority: int = 0
    completed: bool = False
    completed_at: Optional[str] = None
    supports_email_draft: bool = False


class ClientAIRecommendationsResponse(BaseModel):
    client_id: str
    headline: Optional[str] = None
    actions: List[AIRecommendationActionOut]
    updated_at: Optional[str] = None


class AIRecommendationActionPatch(BaseModel):
    completed: bool


class AIRecommendationEmailDraftResponse(BaseModel):
    subject: str
    body_plain: str
    body_html: str
    source: str = "template"  # "llm" | "template"


# ---------------------------------------------------------------------------
# CSV / bulk import
# ---------------------------------------------------------------------------

class ClientImportRow(BaseModel):
    email: str
    first_name: Optional[str] = None
    last_name: Optional[str] = None
    phone: Optional[str] = None
    instagram: Optional[str] = None
    notes: Optional[str] = None
    pipeline_column: Optional[LifecycleState] = None
    program_start_date: Optional[datetime] = None
    program_duration_days: Optional[int] = None

    @field_validator("program_start_date", mode="before")
    @classmethod
    def parse_import_program_date(cls, v):
        return parse_optional_program_datetime(v)


class ClientImportRequest(BaseModel):
    rows: List[ClientImportRow]
    default_pipeline_column: LifecycleState = LifecycleState.ENGAGED
    run_lifecycle_reconcile: bool = True
    source_filename: Optional[str] = None


class ClientImportFailedRow(BaseModel):
    row_index: int
    email: Optional[str] = None
    error: str


class ClientImportResponse(BaseModel):
    success: bool = True
    created_count: int = 0
    updated_count: int = 0
    skipped_count: int = 0
    failed_count: int = 0
    failed_rows: List[ClientImportFailedRow] = []
    imported_client_ids: List[str] = []
    lifecycle_adjusted_count: int = 0

