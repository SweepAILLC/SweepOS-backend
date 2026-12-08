"""Request schemas for the client roadmap API.

Coach (admin) and client (portal) writes use separate schemas. Client schemas forbid
unknown fields, so a client sending coach-only fields gets a 422 instead of a silent drop.
"""
from __future__ import annotations

from datetime import date
from typing import Dict, List, Literal, Optional

from pydantic import BaseModel, ConfigDict, Field, field_validator

from app.services.client_roadmap import PERCENT_RATE_KEYS, TARGET_KEYS, normalize_rate_key

FunnelMode = Literal["organic_dm", "paid_vsl"]


def _clean_rates(v: Optional[Dict[str, float]]) -> Optional[Dict[str, float]]:
    if v is None:
        return v
    bad = [k for k in v if normalize_rate_key(k) is None]
    if bad:
        raise ValueError(f"Unknown rate keys: {', '.join(sorted(bad))}")
    for k, x in v.items():
        if x is None:
            continue
        if normalize_rate_key(k) in PERCENT_RATE_KEYS:
            if not (0 < float(x) <= 100):
                raise ValueError(f"{k} must be between 0 and 100")
        elif not (0 < float(x) <= 100_000_000):
            raise ValueError(f"{k} must be greater than 0")
    # Store generic keys only (legacy funnel-specific keys are renamed).
    return {normalize_rate_key(k): float(x) for k, x in v.items() if x is not None}


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


# ----- coach ---------------------------------------------------------------
class RoadmapSettingsIn(_Strict):
    title: Optional[str] = Field(None, min_length=1, max_length=160)
    # Program start/end, saved to the org's program dates (the client card).
    start_date: Optional[date] = None
    end_date: Optional[date] = None
    # Legacy: a month count instead of an end date. Ignored when end_date is sent.
    duration_months: Optional[int] = Field(None, ge=1, le=36)
    baseline_monthly_revenue_cents: Optional[int] = Field(None, ge=0, le=10**12)
    target_monthly_revenue_cents: Optional[int] = Field(None, ge=0, le=10**12)
    aov_cents: Optional[int] = Field(None, ge=0, le=10**11)
    # Deprecated: the roadmap uses one funnel-agnostic chain. Accepted for old clients, ignored.
    funnel_mode: Optional[FunnelMode] = None
    rates: Optional[Dict[str, float]] = None

    _rates = field_validator("rates")(_clean_rates)


class ApplyTemplateIn(_Strict):
    template_key: str = Field(..., min_length=1, max_length=64)


class IntangibleGoalIn(_Strict):
    id: Optional[str] = Field(None, max_length=32)
    text: str = Field(..., min_length=1, max_length=300)
    done: bool = False


class MonthUpdateIn(_Strict):
    phase_name: Optional[str] = Field(None, max_length=120)
    focus: Optional[str] = Field(None, max_length=2000)
    revenue_goal_cents: Optional[int] = Field(None, ge=0, le=10**12)
    rate_overrides: Optional[Dict[str, float]] = None
    intangible_goals: Optional[List[IntangibleGoalIn]] = Field(None, max_length=20)

    _rates = field_validator("rate_overrides")(_clean_rates)


class CoachWeekUpdateIn(_Strict):
    focus: Optional[str] = Field(None, max_length=4000)
    pro_tip: Optional[str] = Field(None, max_length=1000)
    coach_note: Optional[str] = Field(None, max_length=4000)
    # Deprecated: weekly targets always follow the month goal. Accepted for old clients, ignored.
    target_overrides: Optional[Dict[str, Optional[float]]] = None
    completed: Optional[bool] = None

    @field_validator("target_overrides")
    @classmethod
    def _targets(cls, v):
        if v is None:
            return v
        bad = [k for k in v if k not in TARGET_KEYS]
        if bad:
            raise ValueError(f"Unknown target keys: {', '.join(sorted(bad))}")
        for k, x in v.items():
            if x is not None and x < 0:
                raise ValueError(f"{k} must be >= 0")
        return {k: x for k, x in v.items() if x is not None}


class CoachTaskCreateIn(_Strict):
    week_start: date
    title: str = Field(..., min_length=1, max_length=200)
    description: str = Field("", max_length=2000)
    due_date: Optional[date] = None
    resource_doc_id: Optional[str] = Field(None, max_length=128)
    sort_order: Optional[int] = Field(None, ge=0, le=10_000)


class CoachTaskUpdateIn(_Strict):
    week_start: Optional[date] = None
    title: Optional[str] = Field(None, min_length=1, max_length=200)
    description: Optional[str] = Field(None, max_length=2000)
    due_date: Optional[date] = None
    resource_doc_id: Optional[str] = Field(None, max_length=128)
    sort_order: Optional[int] = Field(None, ge=0, le=10_000)
    completed: Optional[bool] = None
    # Approve a draft (e.g. from call takeaways) so the client sees it.
    approved: Optional[bool] = None


# ----- client --------------------------------------------------------------
class ClientTaskCreateIn(_Strict):
    week_start: date
    title: str = Field(..., min_length=1, max_length=200)
    description: str = Field("", max_length=2000)
    due_date: Optional[date] = None


class ClientTaskUpdateIn(_Strict):
    """``completed`` works on any task; the rest only on tasks the client created."""

    completed: Optional[bool] = None
    title: Optional[str] = Field(None, min_length=1, max_length=200)
    description: Optional[str] = Field(None, max_length=2000)
    due_date: Optional[date] = None


class ClientWeekUpdateIn(_Strict):
    client_note: Optional[str] = Field(None, max_length=4000)
    completed: Optional[bool] = None


class GoalDoneIn(_Strict):
    done: bool
