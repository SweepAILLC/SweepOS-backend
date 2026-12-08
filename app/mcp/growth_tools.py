"""
MCP tools for the Sales Data tab (sales dashboard, call audits), the rest of the Marketing
Intel tab (Meta Ads drill-downs, Content Engine survey + transcript analyses) and funnel
snapshots (read, model, save).

server.py registers GROWTH_TOOLS and routes calls to run_growth_tool(). Reads wrap the same
REST handlers the app uses, so org scoping and tab gates (call_library, content_studio)
match the UI. The one write tool, save_funnel_snapshot, uses the same gate as the
scorecard write tools: the 'funnels:write' scope plus the org's scorecard-write opt-in.

The snapshot math mirrors frontend lib/funnelSimulator.ts (calculatePaidVsl,
calculateOrganicDm, paidSnapshotWeeklyBenchmarks). Keep the two in step.
"""
from __future__ import annotations

import logging
import math
import uuid
from typing import Any, Dict, List, Optional

from fastapi import BackgroundTasks, HTTPException
from sqlalchemy.orm import Session

logger = logging.getLogger(__name__)


def _tool(name: str, description: str, properties: Optional[dict] = None, required: Optional[list] = None) -> dict:
    schema: Dict[str, Any] = {"type": "object", "properties": properties or {}}
    if required:
        schema["required"] = required
    return {"name": name, "description": description, "inputSchema": schema}


_DATE = {"type": "string", "description": "YYYY-MM-DD"}
_ADS_WINDOW = {
    "days": {"type": "integer", "default": 28, "minimum": 7, "maximum": 90},
    "start": {**_DATE, "description": "YYYY-MM-DD inclusive; needs end"},
    "end": {**_DATE, "description": "YYYY-MM-DD inclusive; overrides days"},
    "include_series": {"type": "boolean", "default": False,
                       "description": "Include each row's daily time series (large; only for trend questions)"},
}

_NUM = {"type": ["number", "null"]}
_PAID_INPUT_PROPS = {
    "daysInMonth": {"type": "number", "minimum": 1, "maximum": 31, "default": 30},
    "dailyAdSpend": {**_NUM, "description": "USD per day"},
    "cpc": {**_NUM, "description": "Cost per landing-page visitor (USD)"},
    "lpConvPct": {**_NUM, "description": "Landing page visitor -> lead, 0-100"},
    "bookCallPct": {**_NUM, "description": "Lead -> booked call, 0-100"},
    "showPct": {**_NUM, "description": "Booked -> showed, 0-100"},
    "closePct": {**_NUM, "description": "Showed -> closed, 0-100"},
    "aov": {**_NUM, "description": "Cash per close (USD)"},
    "salesTeamPct": {**_NUM, "description": "Sales commissions, % of revenue (legacy cost line)"},
    "operatorPct": {**_NUM, "description": "Operator share, % of revenue (legacy cost line)"},
    "tech": {**_NUM, "description": "Flat monthly tech cost (legacy cost line)"},
    "extras": {**_NUM, "description": "Flat monthly extras (legacy cost line)"},
    "processorPct": {**_NUM, "description": "Payment processor fee, % of revenue (default 2.9)"},
}
_ORGANIC_INPUT_PROPS = {
    "daysInMonth": {"type": "number", "minimum": 1, "maximum": 31, "default": 30},
    "aov": {**_NUM, "description": "Cash per close (USD)"},
    "goalMode": {"type": "string", "enum": ["cash", "commission"]},
    "cashCollectedGoal": {**_NUM, "description": "Monthly cash goal (goalMode=cash)"},
    "commissionGoal": {**_NUM, "description": "Monthly commission goal (goalMode=commission)"},
    "commissionPct": {**_NUM, "description": "Commission % of cash (goalMode=commission)"},
    "pitchToBookPct": {**_NUM, "description": "Pitched -> booked, 0-100"},
    "convoToBookPct": {**_NUM, "description": "Conversation -> booked, 0-100"},
    "qualifiedBookingsPct": {**_NUM, "description": "Share of bookings that qualify, 0-100 (default 100)"},
    "showPct": {**_NUM, "description": "Booked -> showed, 0-100"},
    "closePct": {**_NUM, "description": "Showed -> closed, 0-100"},
    "dailyConvosOverride": {**_NUM, "description": "Optional: daily conversations for a forward projection"},
}
_PLANNER_INPUT_PROPS = {
    "fixedMonthly": {**_NUM, "description": "Whole-business fixed costs per month (USD)"},
    "fixedSharePct": {**_NUM, "description": "Share of fixed costs this funnel carries, 0-100"},
    "variablePct": {**_NUM, "description": "Commissions + processor + delivery, % of revenue"},
    "worstRoas": {**_NUM, "description": "Worst-week ROAS; null assumes ROAS halves on a push"},
    "decay": {**_NUM, "description": "How fast ROAS falls as spend grows (0.5 default)"},
    "goalProfit": {**_NUM, "description": "Monthly profit goal (USD)"},
    "goalMonths": {"type": "number", "minimum": 1, "maximum": 60},
    "growthPct": {"type": "number", "minimum": 0, "maximum": 1000},
}
# The *_INPUT_PROPS above are the validation allowlists (see _section). The advertised
# schema documents the fields once, compactly, instead of a nested schema per field: the
# full per-field schema in two tools cost ~2k tokens of every conversation's tool list.
_SNAPSHOT_INPUTS = {
    "type": "object",
    "description": (
        "Only the fields you pass change; the rest come from history (use_baselines) or "
        "defaults. Rates are percents 0-100, money in USD, numbers or null. "
        "paid (mode=paid_vsl): dailyAdSpend, cpc (cost per landing-page visitor), lpConvPct, "
        "bookCallPct (lead->booked), showPct, closePct, aov, processorPct (default 2.9), "
        "daysInMonth (default 30); legacy cost lines salesTeamPct, operatorPct, tech, extras. "
        "organic (mode=organic_dm): goalMode cash|commission, cashCollectedGoal or "
        "commissionGoal+commissionPct, aov, showPct, closePct, convoToBookPct, pitchToBookPct, "
        "qualifiedBookingsPct (default 100), dailyConvosOverride (forward check), daysInMonth. "
        "planner (paid only): fixedMonthly, fixedSharePct, variablePct, worstRoas, decay, "
        "goalProfit, goalMonths, growthPct."
    ),
    "properties": {
        "paid": {"type": "object"},
        "organic": {"type": "object"},
        "planner": {"type": "object"},
    },
}
_SAVE_INPUTS = {"type": "object", "description": "Same shape as model_funnel_snapshot inputs."}
_MODE = {"type": "string", "enum": ["paid_vsl", "organic_dm"]}

GROWTH_WRITE_TOOLS = {"save_funnel_snapshot"}

GROWTH_TOOLS: List[dict] = [
    # ---- Sales Data tab (requires the Call Library tab) ----------------------------------
    _tool(
        "get_sales_dashboard",
        "Sales Dashboard from completed sales-call audits: totals (calls, close rate, avg score),"
        " objections by type with handled-well vs unhandled counts and example quotes, hang-up "
        "stages, closer weaknesses / missed steps, stage scores and per-closer scorecards. Filter"
        " by salesperson. Defaults to the last 90 days.",
        {
            "days": {"type": "integer", "default": 90, "minimum": 0, "maximum": 3650,
                     "description": "Lookback days; 0 = all time. Ignored when end is set."},
            "start": {**_DATE, "description": "YYYY-MM-DD inclusive (org-local)"},
            "end": {**_DATE, "description": "YYYY-MM-DD inclusive (org-local); overrides days"},
            "salesperson": {"type": "string", "description": "Closer name as shown in the dashboard"},
        },
    ),
    _tool(
        "list_sales_call_audits",
        "Call Library rows (newest first): call title, date, client, analysis kind, status, call "
        "score, deal closed / value, salesperson, summary, recording link. include_report=true "
        "adds each call's full audit; use get_sales_call_audit for a single report instead.",
        {
            "limit": {"type": "integer", "default": 25, "minimum": 1, "maximum": 100},
            "offset": {"type": "integer", "default": 0, "minimum": 0},
            "include_report": {"type": "boolean", "default": False,
                               "description": "Include full audit JSON (limit capped at 10)"},
        },
    ),
    _tool(
        "get_sales_call_audit",
        "One Call Library audit in full: call score, deal outcome, salesperson, stage-by-stage "
        "scoring, objections with how they were handled, missed steps and coaching notes. "
        "report_id comes from list_sales_call_audits.",
        {"report_id": {"type": "string", "description": "Call Library report UUID"}},
        ["report_id"],
    ),
    # ---- Meta Ads drill-downs (requires the Marketing Intel tab) -------------------------
    _tool(
        "get_meta_ads_campaign_breakdown",
        "One Meta campaign broken down: daily series, ad sets and ads with spend, results, CPL, "
        "CTR, frequency and signals. campaign_id is the Sweep campaign UUID from "
        "get_meta_ads_dashboard.",
        {"campaign_id": {"type": "string"}, **_ADS_WINDOW},
        ["campaign_id"],
    ),
    _tool(
        "get_funnel_creative_grid",
        "Per-creative (ad) metrics across a funnel's linked Meta campaign(s), the grid shown "
        "under the funnel scorecard, highest spend first. Optional campaign_id narrows to one "
        "linked campaign; limit caps the rows (ads_total gives the full count).",
        {
            "funnel_id": {"type": "string"}, "campaign_id": {"type": "string"}, **_ADS_WINDOW,
            "limit": {"type": "integer", "default": 25, "minimum": 1, "maximum": 60},
        },
        ["funnel_id"],
    ),
    _tool(
        "get_meta_ads_funnel_mappings",
        "Which Meta campaigns are linked to which funnel: every funnel with its linked "
        "campaigns, plus every campaign on the ad account and its funnel (if any).",
    ),
    _tool(
        "get_meta_ads_status",
        "Meta Ads connection status: connected, ad account id, token expiry and last sync time.",
    ),
    # ---- Content Engine (requires the Marketing Intel tab) -------------------------------
    _tool(
        "get_content_engine_survey",
        "Content Engine onboarding-survey dashboard: total submissions, the content new clients "
        "say got them to buy (top selected posts with permalinks), and each respondent's "
        "answers (problem to solve, why the offer fit, investment reason, decision blocker, "
        "commitment score, conversion trigger, referral source). Referral contact details are "
        "left out.",
        {"limit": {"type": "integer", "default": 50, "minimum": 1, "maximum": 200,
                   "description": "Max respondent rows"}},
    ),
    _tool(
        "list_content_transcript_analyses",
        "Recent Content Engine transcript analyses (pasted or uploaded transcripts analyzed for "
        "content): purpose, summary and date.",
        {"limit": {"type": "integer", "default": 20, "minimum": 1, "maximum": 50}},
    ),
    # ---- Funnel snapshots -----------------------------------------------------------------
    _tool(
        "get_funnel_snapshot_baselines",
        "Historic rates the funnel snapshot tool prefills from (trailing 30 days): show %, "
        "close %, AOV, lead -> book %, landing-page conversion %, conversation -> book % and "
        "pitch -> book %, each with its source, sample size or why it is missing. Pass funnel_id "
        "for a paid funnel; omit for the org-wide (organic) view.",
        {"funnel_id": {"type": "string", "description": "Funnel UUID (from list_funnels)"}},
    ),
    _tool(
        "list_funnel_snapshots",
        "Saved funnel snapshots (paid VSL forward models and organic DM reverse models) with "
        "their inputs and computed outputs (leads, booked, showed, sales, revenue, CPL, CPA, "
        "ROAS, net; or for organic: closes, calls and daily conversations needed). Paid "
        "snapshots also include the modeled week in funnel-scorecard metric keys.",
        {
            "mode": _MODE,
            "funnel_id": {"type": "string", "description": "Only snapshots for this funnel"},
            "snapshot_id": {"type": "string", "description": "Return just this snapshot"},
        },
    ),
    _tool(
        "model_funnel_snapshot",
        "READ-ONLY what-if: run the funnel snapshot math on inputs without saving. When "
        "starting fresh, missing rates are filled from the funnel's historic baselines "
        "(use_baselines, default true), then defaults. Pass snapshot_id to start from a saved "
        "snapshot and override some fields. Returns the inputs used, which values came from "
        "history, and the outputs. Use save_funnel_snapshot to keep a result.",
        {
            "mode": _MODE,
            "funnel_id": {"type": "string", "description": "Paid: the funnel whose baselines to use"},
            "snapshot_id": {"type": "string", "description": "Start from this saved snapshot"},
            "inputs": _SNAPSHOT_INPUTS,
            "use_baselines": {"type": "boolean", "default": True},
        },
    ),
    _tool(
        "save_funnel_snapshot",
        "WRITE. Create a funnel snapshot, or update one when snapshot_id is given (only the "
        "fields you pass change). New snapshots are filled the same way as model_funnel_snapshot."
        " The snapshot shows up in the Funnels tab's Snapshots tool. Returns the saved row with "
        "its outputs. Gated: funnels:write scope + org write opt-in.",
        {
            "snapshot_id": {"type": "string", "description": "Update this snapshot instead of creating"},
            "name": {"type": "string", "maxLength": 120, "description": "Required when creating"},
            "mode": {**_MODE, "description": "Required when creating"},
            "funnel_id": {"type": ["string", "null"], "description": "Paid: the funnel this models"},
            "inputs": _SAVE_INPUTS,
            "use_baselines": {"type": "boolean", "default": True,
                              "description": "Prefill missing rates from history when creating"},
        },
    ),
]

GROWTH_TOOL_NAMES = {t["name"] for t in GROWTH_TOOLS}


# ---------------------------------------------------------------------------------------
# arg helpers
# ---------------------------------------------------------------------------------------
def _int(args: dict, key: str, default: int, lo: int, hi: int) -> int:
    try:
        value = int(args.get(key) if args.get(key) is not None else default)
    except (TypeError, ValueError):
        value = default
    return max(lo, min(hi, value))


def _opt_str(args: dict, key: str) -> Optional[str]:
    raw = args.get(key)
    if raw is None:
        return None
    text = str(raw).strip()
    return text or None


def _opt_uuid(args: dict, key: str) -> Optional[uuid.UUID]:
    raw = _opt_str(args, key)
    return uuid.UUID(raw) if raw else None  # ValueError -> invalid_input


def _opt_date(args: dict, key: str):
    from datetime import date

    raw = _opt_str(args, key)
    return date.fromisoformat(raw) if raw else None


# ---------------------------------------------------------------------------------------
# snapshot math (mirrors frontend lib/funnelSimulator.ts)
# ---------------------------------------------------------------------------------------
def _num(v: Any) -> Optional[float]:
    if v is None or isinstance(v, bool):
        return None
    try:
        n = float(v)
    except (TypeError, ValueError):
        return None
    return n if math.isfinite(n) else None


def _div(n: Optional[float], d: Optional[float]) -> Optional[float]:
    if n is None or d is None or d == 0:
        return None
    return n / d


def _rate(pct: Any) -> Optional[float]:
    p = _num(pct)
    return None if p is None else p / 100


def _js_round(x: float) -> float:
    # Math.round: halves round toward +infinity (Python's round() is banker's rounding).
    return float(math.floor(x + 0.5))


def _money(n: Optional[float]) -> Optional[float]:
    return None if n is None else _js_round(n * 100) / 100


def _one(n: Optional[float]) -> Optional[float]:
    return None if n is None else _js_round(n * 10) / 10


def default_paid_inputs() -> Dict[str, Any]:
    return {
        "daysInMonth": 30, "dailyAdSpend": None, "cpc": None, "lpConvPct": None,
        "bookCallPct": None, "showPct": None, "closePct": None, "aov": None,
        "salesTeamPct": None, "operatorPct": None, "tech": None, "extras": None,
        "processorPct": 2.9,
    }


def default_organic_inputs() -> Dict[str, Any]:
    return {
        "daysInMonth": 30, "aov": None, "goalMode": "cash", "cashCollectedGoal": None,
        "commissionGoal": None, "commissionPct": None, "pitchToBookPct": None,
        "convoToBookPct": None, "qualifiedBookingsPct": 100, "showPct": None,
        "closePct": None, "dailyConvosOverride": None,
    }


def default_planner_inputs() -> Dict[str, Any]:
    return {
        "fixedMonthly": None, "fixedSharePct": None, "variablePct": None, "worstRoas": None,
        "decay": None, "goalProfit": None, "goalMonths": 6, "growthPct": 30,
    }


def _days(inputs: dict) -> float:
    return max(1.0, _num(inputs.get("daysInMonth")) or 30.0)


def calculate_paid_vsl(i: dict) -> Dict[str, Optional[float]]:
    days = _days(i)
    daily_ad = _num(i.get("dailyAdSpend"))
    cpc = _num(i.get("cpc"))
    lp, book = _rate(i.get("lpConvPct")), _rate(i.get("bookCallPct"))
    show, close = _rate(i.get("showPct")), _rate(i.get("closePct"))
    aov = _num(i.get("aov"))
    sales_team = _rate(i.get("salesTeamPct")) or 0.0
    operator = _rate(i.get("operatorPct")) or 0.0
    tech = _num(i.get("tech")) or 0.0
    extras = _num(i.get("extras")) or 0.0
    processor = _rate(i.get("processorPct")) or 0.0

    spend = None if daily_ad is None else daily_ad * days
    visitors = _div(daily_ad, cpc)
    leads = None if visitors is None or lp is None else visitors * days * lp
    booked = None if leads is None or book is None else leads * book
    showed = None if booked is None or show is None else booked * show
    sales = None if showed is None or close is None else showed * close
    revenue = None if sales is None or aov is None else sales * aov
    roas = _div(revenue, spend)
    sales_cost = None if revenue is None else revenue * sales_team
    operator_cost = None if revenue is None else revenue * operator
    processor_cost = None if revenue is None else revenue * processor
    total = (
        None if spend is None
        else spend + (sales_cost or 0) + (operator_cost or 0) + tech + extras + (processor_cost or 0)
    )
    net = None if revenue is None or total is None else revenue - total
    return {
        "monthlyAdSpend": _money(spend),
        "dailyVisitors": _one(visitors),
        "monthlyLeads": _one(leads),
        "cpl": _money(_div(spend, leads)),
        "booked": _one(booked),
        "showed": _one(showed),
        "sales": _one(sales),
        "revenue": _money(revenue),
        "costPerCall": _money(_div(spend, showed)),
        "cpa": _money(_div(spend, sales)),
        "roas": None if roas is None else _js_round(roas * 100) / 100,
        "salesCost": _money(sales_cost),
        "operatorCost": _money(operator_cost),
        "processorCost": _money(processor_cost),
        "totalCosts": _money(total),
        "net": _money(net),
    }


def calculate_organic_dm(i: dict) -> Dict[str, Optional[float]]:
    days = _days(i)
    aov = _num(i.get("aov"))
    close, show = _rate(i.get("closePct")), _rate(i.get("showPct"))
    qualified = _rate(i.get("qualifiedBookingsPct"))
    qualified = 1.0 if qualified is None else qualified
    pitch, convo = _rate(i.get("pitchToBookPct")), _rate(i.get("convoToBookPct"))

    if i.get("goalMode") == "commission":
        cc_goal = _div(_num(i.get("commissionGoal")), _rate(i.get("commissionPct")))
    else:
        cc_goal = _num(i.get("cashCollectedGoal"))
    closes = _div(cc_goal, aov)
    taken = _div(closes, close)
    after_show = _div(taken, show)
    booked = None if after_show is None else _div(after_show, qualified)
    pitched = _div(booked, pitch)
    convos = _div(booked, convo)

    f_booked = f_showed = f_sales = f_revenue = None
    daily_override = _num(i.get("dailyConvosOverride"))
    if daily_override is not None and convo is not None:
        f_booked = daily_override * days * convo
        f_showed = None if show is None else f_booked * show * qualified
        f_sales = None if f_showed is None or close is None else f_showed * close
        f_revenue = None if f_sales is None or aov is None else f_sales * aov

    return {
        "ccGoal": _money(cc_goal),
        "closesNeeded": _one(closes),
        "callsTaken": _one(taken),
        "callsBooked": _one(booked),
        "callsPitched": _one(pitched),
        "convos": _one(convos),
        "dailyConvos": _one(_div(convos, days)),
        "dailyPitched": _one(_div(pitched, days)),
        "dailyBookings": _one(_div(booked, days)),
        "forwardBooked": _one(f_booked),
        "forwardShowed": _one(f_showed),
        "forwardSales": _one(f_sales),
        "forwardRevenue": _money(f_revenue),
    }


def paid_weekly_benchmarks(i: dict) -> Dict[str, Optional[float]]:
    """A paid snapshot as one modeled week, keyed like the funnel scorecard's metrics."""
    out = calculate_paid_vsl(i)
    days = _days(i)

    def week(monthly: Optional[float]) -> Optional[float]:
        return None if monthly is None else monthly * 7 / days

    spend, cash = week(out["monthlyAdSpend"]), week(out["revenue"])
    book, show, close = _rate(i.get("bookCallPct")), _rate(i.get("showPct")), _rate(i.get("closePct"))
    return {
        "ad_spend": spend,
        "visitors": None if out["dailyVisitors"] is None else out["dailyVisitors"] * 7,
        "cost_per_lpv": _num(i.get("cpc")),
        "leads": week(out["monthlyLeads"]),
        "lp_conv_rate": _rate(i.get("lpConvPct")),
        "booked_calls": week(out["booked"]),
        "lead_to_book_rate": book,
        "calls_on_calendar": week(out["booked"]),
        "live_calls": week(out["showed"]),
        "show_rate": show,
        "deals_closed": week(out["sales"]),
        "close_rate": close,
        "cash_collected": cash,
        "cash_per_close": _num(i.get("aov")),
        "lead_to_close_rate": None if None in (book, show, close) else book * show * close,
        "cost_per_lead": out["cpl"],
        "cost_per_booking": _div(out["monthlyAdSpend"], out["booked"]),
        "cac": out["cpa"],
        "roas": out["roas"],
        "profit": None if cash is None or spend is None else cash - spend,
        "margin": None if cash is None or spend is None else _div(cash - spend, cash),
    }


def _section(raw: Any, allowed: dict) -> Dict[str, Any]:
    """Keep only known input keys; numeric fields must be non-negative numbers or null."""
    if raw is None:
        return {}
    if not isinstance(raw, dict):
        raise ValueError("inputs sections must be objects")
    out: Dict[str, Any] = {}
    for key, value in raw.items():
        if key not in allowed:
            raise ValueError(f"unknown input field: {key}")
        if key == "goalMode":
            if value not in ("cash", "commission"):
                raise ValueError("goalMode must be 'cash' or 'commission'")
            out[key] = value
            continue
        if value is None:
            out[key] = None
            continue
        n = _num(value)
        if n is None:
            raise ValueError(f"{key} must be a number or null")
        if n < 0:
            raise ValueError(f"{key} must not be negative")
        out[key] = n
    return out


def scenario_inputs(stored: Any) -> Dict[str, Any]:
    """A saved snapshot's inputs over the defaults (older rows may miss fields)."""
    stored = stored if isinstance(stored, dict) else {}
    out: Dict[str, Any] = {
        "paid": {**default_paid_inputs(), **(stored.get("paid") or {})},
        "organic": {**default_organic_inputs(), **(stored.get("organic") or {})},
    }
    if isinstance(stored.get("planner"), dict):
        out["planner"] = {**default_planner_inputs(), **stored["planner"]}
    return out


_BASELINE_MAP = {
    # baseline field -> [(section, input key), ...] (same as the UI's applyHistoric)
    "show_pct": [("paid", "showPct"), ("organic", "showPct")],
    "close_pct": [("paid", "closePct"), ("organic", "closePct")],
    "aov": [("paid", "aov"), ("organic", "aov")],
    "book_call_pct": [("paid", "bookCallPct")],
    "lp_conv_pct": [("paid", "lpConvPct")],
    "convo_to_book_pct": [("organic", "convoToBookPct")],
    "pitch_to_book_pct": [("organic", "pitchToBookPct")],
}


def apply_baselines(inputs: Dict[str, Any], baselines: dict) -> Dict[str, str]:
    """Fill still-empty rates from history in place; returns {section.key: baseline field}."""
    filled: Dict[str, str] = {}
    fields = (baselines or {}).get("fields") or {}
    for field, targets in _BASELINE_MAP.items():
        value = (fields.get(field) or {}).get("value")
        if value is None:
            continue
        for section, key in targets:
            if inputs[section].get(key) is None:
                inputs[section][key] = value
                filled[f"{section}.{key}"] = field
    return filled


_REQUIRED = {
    "paid_vsl": ("paid", ("dailyAdSpend", "cpc", "lpConvPct", "bookCallPct", "showPct", "closePct", "aov")),
    "organic_dm": ("organic", ("aov", "showPct", "closePct", "convoToBookPct", "pitchToBookPct")),
}


def missing_inputs(mode: str, inputs: Dict[str, Any]) -> List[str]:
    """Inputs still empty that the model needs for a full set of outputs."""
    section, keys = _REQUIRED[mode]
    missing = [f"{section}.{k}" for k in keys if inputs[section].get(k) is None]
    if mode == "organic_dm":
        org = inputs["organic"]
        goal = ("commissionGoal", "commissionPct") if org.get("goalMode") == "commission" else ("cashCollectedGoal",)
        missing += [f"organic.{k}" for k in goal if org.get(k) is None]
    return missing


def compute_outputs(mode: str, inputs: Dict[str, Any]) -> Dict[str, Any]:
    if mode == "organic_dm":
        return {"organic": calculate_organic_dm(inputs["organic"])}
    return {
        "paid": calculate_paid_vsl(inputs["paid"]),
        "weekly_scorecard_model": paid_weekly_benchmarks(inputs["paid"]),
    }


def _snapshot_out(row: Any) -> Dict[str, Any]:
    inputs = scenario_inputs(row.inputs)
    return {
        "snapshot_id": str(row.id),
        "name": row.name,
        "mode": row.mode,
        "funnel_id": str(row.funnel_id) if row.funnel_id else None,
        "lookback_days": row.lookback_days,
        "created_at": row.created_at.isoformat() if row.created_at else None,
        "updated_at": row.updated_at.isoformat() if row.updated_at else None,
        "inputs": inputs,
        "outputs": compute_outputs(row.mode, inputs),
    }


# ---------------------------------------------------------------------------------------
# snapshot handlers
# ---------------------------------------------------------------------------------------
def _load_snapshot(db: Session, org_id: uuid.UUID, snapshot_id: uuid.UUID):
    from app.models.funnel_simulator_scenario import FunnelSimulatorScenario

    return (
        db.query(FunnelSimulatorScenario)
        .filter(FunnelSimulatorScenario.id == snapshot_id, FunnelSimulatorScenario.org_id == org_id)
        .first()
    )


def _baselines(db: Session, org_id: uuid.UUID, funnel_id: Optional[uuid.UUID]) -> dict:
    from app.api.portal_funnel_simulator import _check_funnel
    from app.services.funnel_simulator import build_funnel_simulator_baselines

    _check_funnel(db, org_id, funnel_id)  # 404 for another org's funnel
    payload = build_funnel_simulator_baselines(db, org_id, days=30, mtd=False, funnel_id=funnel_id)
    if payload.get("error"):
        raise HTTPException(status_code=404, detail=payload["error"])
    return payload


def _merge_inputs(base: Dict[str, Any], raw: Any) -> Dict[str, Any]:
    if raw is not None and not isinstance(raw, dict):
        raise ValueError("inputs must be an object")
    raw = raw or {}
    unknown = set(raw) - {"paid", "organic", "planner"}
    if unknown:
        raise ValueError(f"unknown inputs section: {sorted(unknown)[0]}")
    out = {k: dict(v) for k, v in base.items()}
    out["paid"].update(_section(raw.get("paid"), _PAID_INPUT_PROPS))
    out["organic"].update(_section(raw.get("organic"), _ORGANIC_INPUT_PROPS))
    planner = _section(raw.get("planner"), _PLANNER_INPUT_PROPS)
    if planner:
        out["planner"] = {**(out.get("planner") or default_planner_inputs()), **planner}
    return out


def _model(db: Session, org_id: uuid.UUID, args: dict) -> Dict[str, Any]:
    snapshot_id = _opt_uuid(args, "snapshot_id")
    row = None
    if snapshot_id:
        row = _load_snapshot(db, org_id, snapshot_id)
        if row is None:
            return {"error": "Snapshot not found"}
    mode = _opt_str(args, "mode") or (row.mode if row else "paid_vsl")
    if mode not in ("paid_vsl", "organic_dm"):
        raise ValueError("mode must be paid_vsl or organic_dm")
    funnel_id = _opt_uuid(args, "funnel_id") or (row.funnel_id if row else None)
    if mode == "organic_dm":
        funnel_id = None  # organic snapshots share one org-wide scope

    inputs = _merge_inputs(scenario_inputs(row.inputs if row else None), args.get("inputs"))
    filled: Dict[str, str] = {}
    baselines = None
    if row is None and args.get("use_baselines") is not False:
        baselines = _baselines(db, org_id, funnel_id)
        filled = apply_baselines(inputs, baselines)
    elif funnel_id:
        from app.api.portal_funnel_simulator import _check_funnel

        _check_funnel(db, org_id, funnel_id)
    return {
        "mode": mode,
        "funnel_id": str(funnel_id) if funnel_id else None,
        "based_on_snapshot_id": str(row.id) if row else None,
        "inputs": inputs,
        "prefilled_from_baselines": filled,
        "baseline_window": (
            {"start": baselines.get("lookback_start"), "end": baselines.get("lookback_end")}
            if baselines else None
        ),
        "missing_inputs": missing_inputs(mode, inputs),
        "outputs": compute_outputs(mode, inputs),
        "saved": False,
    }


def _save(db: Session, org_id: uuid.UUID, args: dict, user_id: Optional[uuid.UUID]) -> Dict[str, Any]:
    from pydantic import ValidationError

    from app.api import portal_funnel_simulator as sim
    from app.mcp.server import _McpUser
    from app.schemas.portal import FunnelSimulatorScenarioCreate, FunnelSimulatorScenarioUpdate

    snapshot_id = _opt_uuid(args, "snapshot_id")
    if snapshot_id:
        row = _load_snapshot(db, org_id, snapshot_id)
        if row is None:
            return {"error": "Snapshot not found"}
        fields: Dict[str, Any] = {}
        if "name" in args:
            fields["name"] = args.get("name")
        if "mode" in args:
            fields["mode"] = args.get("mode")
        if "funnel_id" in args:
            fields["funnel_id"] = _opt_uuid(args, "funnel_id")
        if args.get("inputs") is not None:
            fields["inputs"] = _merge_inputs(scenario_inputs(row.inputs), args.get("inputs"))
        if not fields:
            return {"error": "invalid_input", "detail": "Nothing to update."}
        try:
            body = FunnelSimulatorScenarioUpdate(**fields)
        except ValidationError as exc:
            return {"error": "invalid_input", "detail": str(exc)}
        saved = sim.update_funnel_simulator_scenario(scenario_id=snapshot_id, body=body, org_id=org_id, db=db)
        action = "updated"
    else:
        if not _opt_str(args, "name") or not _opt_str(args, "mode"):
            return {"error": "invalid_input", "detail": "name and mode are required to create a snapshot."}
        modeled = _model(db, org_id, {**args, "snapshot_id": None})
        if "error" in modeled:
            return modeled
        try:
            body = FunnelSimulatorScenarioCreate(
                name=args["name"],
                mode=modeled["mode"],
                funnel_id=_opt_uuid(modeled, "funnel_id"),
                lookback_days="30",
                inputs=modeled["inputs"],
            )
        except ValidationError as exc:
            return {"error": "invalid_input", "detail": str(exc)}
        saved = sim.create_funnel_simulator_scenario(
            body=body, org_id=org_id, db=db, current_user=_McpUser(user_id, org_id)
        )
        action = "created"
    logger.info(
        "mcp snapshot write tool=save_funnel_snapshot action=%s org=%s user=%s snapshot=%s",
        action, org_id, user_id, saved.id,
    )
    return {"saved": True, "action": action, **_snapshot_out(saved)}


def _list_snapshots(db: Session, org_id: uuid.UUID, args: dict) -> Dict[str, Any]:
    from app.models.funnel_simulator_scenario import FunnelSimulatorScenario
    from app.services.funnel_simulator import ensure_funnel_simulator_scenarios_table

    try:
        ensure_funnel_simulator_scenarios_table(db)
        db.commit()
    except Exception:
        db.rollback()
    q = db.query(FunnelSimulatorScenario).filter(FunnelSimulatorScenario.org_id == org_id)
    snapshot_id = _opt_uuid(args, "snapshot_id")
    if snapshot_id:
        q = q.filter(FunnelSimulatorScenario.id == snapshot_id)
    mode = _opt_str(args, "mode")
    if mode:
        if mode not in ("paid_vsl", "organic_dm"):
            raise ValueError("mode must be paid_vsl or organic_dm")
        q = q.filter(FunnelSimulatorScenario.mode == mode)
    funnel_id = _opt_uuid(args, "funnel_id")
    if funnel_id:
        q = q.filter(FunnelSimulatorScenario.funnel_id == funnel_id)
    rows = q.order_by(FunnelSimulatorScenario.updated_at.desc()).limit(50).all()
    return {"count": len(rows), "snapshots": [_snapshot_out(r) for r in rows]}


# ---------------------------------------------------------------------------------------
# sales call audit (single)
# ---------------------------------------------------------------------------------------
def _sales_call_audit(db: Session, org_id: uuid.UUID, user: Any, args: dict) -> Dict[str, Any]:
    from app.api.call_library import _require_call_library_tab
    from app.models.call_library_report import CallLibraryReport
    from app.services import call_library_service as cls

    report_id = _opt_uuid(args, "report_id")
    if report_id is None:
        return {"error": "invalid_input", "detail": "report_id is required"}
    _require_call_library_tab(db, user)  # HTTPException -> {"error": ...}
    # Same lazy column guards the REST endpoints run; old DBs may lack these columns.
    cls._ensure_call_title_override_column(db)
    cls._ensure_call_deal_columns(db)
    cls._ensure_call_analysis_kind_column(db)
    row = (
        db.query(CallLibraryReport)
        .filter(CallLibraryReport.id == report_id, CallLibraryReport.org_id == org_id)
        .first()
    )
    if row is None:
        return {"error": "Call audit not found"}
    rec = row.fathom_call_record
    return {
        "report_id": str(row.id),
        "call_title": row.call_title_override or row.call_title or (rec.meeting_title if rec else None),
        "meeting_at": rec.meeting_at.isoformat() if rec and rec.meeting_at else None,
        "status": row.status,
        "analysis_kind": row.analysis_kind,
        "call_score": row.call_score,
        "deal_closed": bool(row.deal_closed),
        "deal_value_cents": row.deal_value_cents,
        "deal_currency": row.deal_currency,
        "share_url": row.share_url or row.recording_url,
        "computed_at": row.computed_at.isoformat() if row.computed_at else None,
        "report": row.report_json,
    }


# ---------------------------------------------------------------------------------------
# dispatcher
# ---------------------------------------------------------------------------------------
_SURVEY_DROP = {"referral_contact"}
_ADS_TOOLS = {
    "get_meta_ads_campaign_breakdown", "get_funnel_creative_grid",
    "get_meta_ads_funnel_mappings", "get_meta_ads_status",
}


def run_growth_tool(
    name: str,
    args: dict,
    org_id: uuid.UUID,
    db: Session,
    *,
    user_id: Optional[uuid.UUID] = None,
    auth_ctx: Optional[dict] = None,
) -> dict:
    from app.mcp.extra_tools import _gate_content_studio, slim_ad_rows
    from app.mcp.server import _McpUser, _call_api, _dump, _require_funnel_write_access, _text_result

    user = _McpUser(user_id, org_id)
    try:
        if name == "get_sales_dashboard":
            from app.api import call_library as cl

            return _text_result(_call_api(
                db, cl.get_sales_dashboard,
                days=_int(args, "days", 90, 0, 3650), start=_opt_str(args, "start"),
                end=_opt_str(args, "end"), salesperson=_opt_str(args, "salesperson"),
                current_user=user,
            ))
        if name == "list_sales_call_audits":
            from app.api import call_library as cl

            full = bool(args.get("include_report"))
            payload = _call_api(
                db, cl.list_call_library,
                background_tasks=BackgroundTasks(),  # never run: MCP reads don't drain stuck rows
                limit=_int(args, "limit", 25, 1, 10 if full else 100),
                offset=_int(args, "offset", 0, 0, 1_000_000),
                current_user=user,
            )
            if not full and isinstance(payload, dict):
                for item in payload.get("items") or []:
                    report = item.pop("report", None)
                    if isinstance(report, dict):
                        item["salesperson"] = report.get("salesperson")
                        item["summary"] = report.get("summary")
            return _text_result(payload)
        if name == "get_sales_call_audit":
            return _text_result(_dump(_sales_call_audit(db, org_id, user, args)))

        if name in _ADS_TOOLS:
            from app.api import meta_ads as ads

            days = _int(args, "days", 28, 7, 90)
            start, end = _opt_date(args, "start"), _opt_date(args, "end")
            if name == "get_meta_ads_campaign_breakdown":
                if not _opt_str(args, "campaign_id"):
                    return _text_result({"error": "invalid_input", "detail": "campaign_id is required"})
                return _text_result(slim_ad_rows(_call_api(
                    db, ads.ads_campaign_breakdown, campaign_id=_opt_str(args, "campaign_id"),
                    days=days, start=start, end=end, current_user=user,
                ), keep_series=bool(args.get("include_series"))))
            if name == "get_funnel_creative_grid":
                if not _opt_str(args, "funnel_id"):
                    return _text_result({"error": "invalid_input", "detail": "funnel_id is required"})
                payload = _call_api(
                    db, ads.funnel_creative_grid, funnel_id=_opt_str(args, "funnel_id"),
                    days=days, start=start, end=end, campaign_id=_opt_str(args, "campaign_id"),
                    current_user=user,
                )
                return _text_result(slim_ad_rows(
                    payload, keep_series=bool(args.get("include_series")),
                    limit=_int(args, "limit", 25, 1, 60), list_key="ads",
                ))
            if name == "get_meta_ads_funnel_mappings":
                return _text_result(_call_api(db, ads.list_funnel_meta_mappings, current_user=user))
            return _text_result(_call_api(db, ads.meta_ads_status, current_user=user))

        if name == "get_content_engine_survey":
            denial = _gate_content_studio(db, org_id, user_id)
            if denial:
                return denial
            from app.api import onboarding_survey as survey

            payload = _call_api(db, survey.get_onboarding_survey_dashboard, current_user=user)
            if isinstance(payload, dict) and isinstance(payload.get("responses"), list):
                limit = _int(args, "limit", 50, 1, 200)
                payload["responses"] = [
                    {k: v for k, v in r.items() if k not in _SURVEY_DROP}
                    for r in payload["responses"][:limit]
                    if isinstance(r, dict)
                ]
            return _text_result(payload)
        if name == "list_content_transcript_analyses":
            from app.api import content_studio as cs

            return _text_result(_call_api(
                db, cs.list_transcripts, limit=_int(args, "limit", 20, 1, 50), current_user=user,
            ))

        if name == "get_funnel_snapshot_baselines":
            from app.api import portal_funnel_simulator as sim

            return _text_result(_call_api(
                db, sim.get_funnel_simulator_baselines,
                days=30, mtd=False, funnel_id=_opt_uuid(args, "funnel_id"), org_id=org_id,
            ))
        if name == "list_funnel_snapshots":
            return _text_result(_dump(_list_snapshots(db, org_id, args)))
        if name == "model_funnel_snapshot":
            return _text_result(_dump(_model(db, org_id, args)))
        if name == "save_funnel_snapshot":
            denial = _require_funnel_write_access(db, org_id, auth_ctx)
            if denial:
                return denial
            return _text_result(_dump(_save(db, org_id, args, user_id)))
    except ValueError as exc:  # malformed uuid / date / input value
        db.rollback()
        return _text_result({"error": "invalid_input", "detail": str(exc)})
    except HTTPException as exc:
        db.rollback()
        return _text_result({"error": exc.detail})
    except Exception:
        logger.exception("MCP growth tool %s failed", name)
        db.rollback()
        return _text_result({"error": "internal error"})
    return _text_result({"error": f"Unknown tool: {name}"})
