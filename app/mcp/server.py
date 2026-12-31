"""
Remote MCP server for Claude and ChatGPT custom connectors (Streamable HTTP).

Mounted at /mcp. Unauthenticated requests return 401 with WWW-Authenticate
pointing at protected-resource metadata (Claude OAuth discovery).
"""
from __future__ import annotations

import json
import logging
import uuid
from typing import Any, Optional

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse
from sqlalchemy.orm import Session
import asyncio

from app.db.session import SessionLocal
from starlette.concurrency import run_in_threadpool
from app.services.client_profile_bundle import (
    BOOKING_STATUSES,
    build_client_profile_bundle,
    list_clients_for_mcp,
    list_pipeline_grid_for_mcp,
    search_clients_by_email,
)
from app.services.brevo_mcp_bundle import list_brevo_senders_for_mcp, send_client_email_for_mcp
from app.services.marketing_intel_bundle import (
    get_client_call_insights_for_mcp,
    get_marketing_intel_bootstrap_for_mcp,
    get_org_intelligence_for_mcp,
    get_org_sales_signals_for_mcp,
    list_org_sales_themes_for_mcp,
    search_sales_clips_for_mcp,
)
from app.services.kpi_mcp_bundle import (
    get_kpi_flags_for_mcp,
    get_kpi_monthly_rollups_for_mcp,
    get_kpi_snapshot_for_mcp,
    get_kpi_trends_for_mcp,
)
from app.services.instagram_mcp_bundle import (
    get_instagram_performance_for_mcp,
    get_instagram_top_posts_for_mcp,
    get_instagram_underperforming_posts_for_mcp,
    get_marketing_ideas_for_mcp,
)
from app.services.resource_documents import (
    ensure_doc_content,
    ensure_resource_documents_table,
    list_docs_for_org,
    get_doc_for_org,
    search_resource_docs,
)
from app.services.resource_library import (
    ensure_resource_library_table,
    list_library_items,
    get_library_item,
)
from app.services.mcp_oauth_service import mcp_resource, verify_mcp_access_token
from app.services.mcp_search_fetch import fetch_for_mcp, search_for_mcp
from app.services.terminal_dashboard_bundle import build_terminal_dashboard_for_mcp
from app.mcp.safety import SERVER_INSTRUCTIONS

logger = logging.getLogger(__name__)

router = APIRouter()

SERVER_INFO = {
    "name": "sweepos",
    "version": "1.15.0",
    "protocolVersion": "2025-03-26",
}

# Claude.ai currently prefers 2025-11-25; ChatGPT sends 2025-06-18.
SUPPORTED_PROTOCOL_VERSIONS = ("2025-11-25", "2025-06-18", "2025-03-26")


TOOLS = [
    {
        "name": "search",
        "description": (
            "Search the connected SweepOS org for clients (name/email/phone), funnels (name), "
            "SOP / consulting docs, and org resource-library items. Returns ids to pass to fetch. "
            "Use the specific tools (get_pipeline_grid, get_funnel_dashboard, get_kpi_snapshot, ...) "
            "for metrics and filtered lists."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {"query": {"type": "string", "description": "Search text"}},
            "required": ["query"],
        },
    },
    {
        "name": "fetch",
        "description": (
            "Fetch the full record for an id returned by search: client:<uuid> (full profile with "
            "attribution and call analysis), funnel:<uuid> (steps, 30-day analytics, health), "
            "doc:<resource_id> (SOP markdown), or library:<uuid> (org resource)."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {"id": {"type": "string", "description": "Id from search results"}},
            "required": ["id"],
        },
    },
    {
        "name": "get_connection_context",
        "description": (
            "Return which SweepOS organization and user this Claude connector is authenticated as. "
            "Call this first if org data looks wrong — reconnect and pick the correct org when prompted."
        ),
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "list_clients",
        "description": (
            "List clients in the connected SweepOS organization with their channel tag "
            "(organic/paid), source funnel name, and UTM. Optionally filter by text query, "
            "lifecycle_state, source_channel, or funnel_id. For booking status and funnel "
            "answers use get_pipeline_grid."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "query": {"type": "string", "description": "Search name, email, or phone"},
                "lifecycle_state": {
                    "type": "string",
                    "description": "cold_lead | engaged | booked | no_show | no_close | active | offboarding | dead",
                },
                "source_channel": {"type": "string", "enum": ["organic", "paid"]},
                "funnel_id": {"type": "string", "description": "Funnel UUID (from list_funnels)"},
                "limit": {"type": "integer", "default": 50, "minimum": 1, "maximum": 100},
            },
        },
    },
    {
        "name": "get_client_profile",
        "description": (
            "Return a full client profile package: contact info, pipeline/program stage, "
            "financial investments, current offer/balance due, call analysis + ROI tags, workspace info, "
            "and attribution (channel tag, source funnel, UTM, funnel quiz/opt-in answers, latest "
            "sales-call booking status)."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "client_id": {"type": "string", "description": "Client UUID"},
            },
            "required": ["client_id"],
        },
    },
    {
        "name": "search_clients_by_email",
        "description": "Find clients in the org by email address (primary or additional emails).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "email": {"type": "string"},
            },
            "required": ["email"],
        },
    },
    {
        "name": "get_marketing_intel",
        "description": (
            "Primary Marketing Intel package for content ideation: newest sales signals (objection "
            "themes, struggles, wins, testimonial stories, prospect voice), operator knowledge, sales "
            "playbook, ICP/offer ladder, and the drafted TOF/MOF/BOF ideas as titles + hooks. Call first "
            "when drafting content from real sales data (with include_sop=true). Full lists: "
            "get_org_sales_signals, get_marketing_ideas; post performance: get_instagram_performance."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "include_sop": {
                    "type": "boolean",
                    "default": False,
                    "description": (
                        "Include the content ideation SOP / marketing guidance text (~3k tokens). "
                        "Set true when drafting content; leave off for analysis."
                    ),
                },
            },
        },
    },
    {
        "name": "get_marketing_ideas",
        "description": (
            "Latest drafted Marketing Intel ideas in full (TOF / MOF / BOF concepts: title, hook, "
            "bullets, why_for_icp, funnel path). get_marketing_intel carries only titles + hooks. "
            "Cross-check hooks against get_instagram_performance top_posts / underperformers."
        ),
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "get_org_sales_signals",
        "description": (
            "Raw org sales signals mined from calls: recurring objection themes, recent insights "
            "(objection quotes, struggles, wins, stories, resonated/avoid phrasing), active-client "
            "friction, and meeting summary excerpts. Newest first; page the insight lists with "
            "limit/offset."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "limit": {"type": "integer", "default": 8, "minimum": 1, "maximum": 40,
                          "description": "Insights per page (active-client insights and meeting summaries scale with it)"},
                "offset": {"type": "integer", "default": 0, "minimum": 0},
            },
        },
    },
    {
        "name": "list_org_sales_themes",
        "description": (
            "List recurring/validated sales content themes with sample prospect quotes — "
            "objections (reasons someone hesitated) by default, or client FAQs (genuine points "
            "of confusion, not objections) via kind=\"question\"."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "validated_only": {
                    "type": "boolean",
                    "default": False,
                    "description": "If true, only return themes that passed validation thresholds",
                },
                "limit": {"type": "integer", "default": 25, "minimum": 1, "maximum": 50},
                "kind": {
                    "type": "string",
                    "enum": ["objection", "question", "all"],
                    "default": "all",
                    "description": "objection = why someone hesitated; question = genuine confusion",
                },
                "source": {
                    "type": "string",
                    "enum": ["calls", "dm", "all"],
                    "default": "calls",
                    "description": "calls = mined from check-in calls; dm = from Instagram DM threads "
                                   "(counts are threads); all = both, each theme tagged with its source",
                },
            },
        },
    },
    {
        "name": "get_dm_stall_points",
        "description": (
            "Where this org's Instagram DM conversations go quiet: moments learned from its own "
            "threads (e.g. \"after we send the VSL link\"), each with how many threads reached it "
            "(we sent the last message and the lead was silent 24 h+), how many are still silent, "
            "how many came back and the median minutes until they replied. Each thread counts once, "
            "at its most recent stall. Worst first."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {"limit": {"type": "integer", "default": 20, "minimum": 1, "maximum": 50}},
        },
    },
    {
        "name": "get_org_intelligence_profile",
        "description": (
            "Org Intelligence bank: business context, ICP, USP, coaching style, sales approach, brand"
            " voice, pipeline priorities and the offer ladder with pricing, plus compact call-derived"
            " signals (full lists: get_org_sales_signals). Use before advising on positioning, "
            "pricing or strategy; if intelligence_profile is empty, use the signals instead of "
            "stopping."
        ),
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "search_sales_clips",
        "description": (
            "Search recent call-insight clips and win/story snippets across the org. "
            "Filter by kind=objection|win|testimonial|other and/or free-text query."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "kind": {
                    "type": "string",
                    "description": "objection | win | testimonial | other",
                },
                "query": {"type": "string", "description": "Substring match on quote/label"},
                "limit": {"type": "integer", "default": 40, "minimum": 1, "maximum": 100},
            },
        },
    },
    {
        "name": "get_client_call_insights",
        "description": (
            "Call-analysis package for one client (lighter than get_client_profile): summary, ROI, "
            "rollup wins/stories, and recent insights with clips, struggles, wins, and prospect voice."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "client_id": {"type": "string", "description": "Client UUID"},
                "limit": {"type": "integer", "default": 10, "minimum": 1, "maximum": 25},
            },
            "required": ["client_id"],
        },
    },
    {
        "name": "get_terminal_dashboard",
        "description": (
            "SweepOS Terminal dashboard. mode=overview (default, fast: summary, monthly trends, "
            "appointments, failed payments); mode=full or sections for "
            "finances/stripe/calendar/leads. If partial=true, re-fetch only incomplete_sections. For "
            "KPI funnel metrics use get_kpi_snapshot / get_kpi_monthly_rollups / get_kpi_trends."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "mode": {
                    "type": "string",
                    "enum": ["overview", "full"],
                    "default": "overview",
                    "description": "overview (default, fast) or full (all sections; slower)",
                },
                "sections": {
                    "type": "array",
                    "items": {
                        "type": "string",
                        "enum": [
                            "summary",
                            "monthly_trends",
                            "finances",
                            "stripe",
                            "calendar",
                            "appointments",
                            "failed_payments",
                            "leads",
                        ],
                    },
                    "description": "Optional subset of dashboard sections (overrides mode when set)",
                },
                "finances_range_days": {"type": "integer", "default": 30, "minimum": 1, "maximum": 365},
                "finances_scope": {
                    "type": "string",
                    "description": "Optional finances window scope: mtd | all",
                },
                "appointments_limit": {"type": "integer", "default": 20, "minimum": 1, "maximum": 100},
            },
        },
    },
    {
        "name": "get_kpi_snapshot",
        "description": (
            "KPI Command Center snapshot for the connected org: essential cards (outreach, bookings, "
            "show-up, close rate, cash), optional daily series, current-month totals, and bottleneck "
            "flags. Prefer this first for a KPI briefing. Not the Terminal cash/MRR dashboard."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "days": {
                    "type": "integer",
                    "default": 30,
                    "minimum": 1,
                    "maximum": 365,
                    "description": "Trailing window length in days (ignored when start+end set)",
                },
                "start": {"type": "string", "description": "YYYY-MM-DD inclusive"},
                "end": {"type": "string", "description": "YYYY-MM-DD inclusive"},
                "include_flags": {"type": "boolean", "default": True},
                "include_series": {"type": "boolean", "default": True},
                "sync": {
                    "type": "boolean",
                    "default": False,
                    "description": "Refresh live calendar/payment fields before building (slower)",
                },
            },
        },
    },
    {
        "name": "get_kpi_monthly_rollups",
        "description": (
            "Monthly KPI totals for the org (same as Command Center month footer): sums for volume/"
            "money and ratio-of-sums funnel rates, newest month first. Use for MoM comparisons."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "months": {
                    "type": "integer",
                    "default": 12,
                    "minimum": 1,
                    "maximum": 36,
                    "description": "How many calendar months of history to return",
                },
            },
        },
    },
    {
        "name": "get_kpi_trends",
        "description": (
            "KPI month-over-month trends: compact monthly series of funnel metrics plus multi-month "
            "decline flags (reply/booking/show-up/close rates and outreach/follow-up daily averages) "
            "and full bottleneck flags. Use after get_kpi_snapshot when advising on trajectory."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "months": {
                    "type": "integer",
                    "default": 6,
                    "minimum": 3,
                    "maximum": 24,
                    "description": "Months of history for the trend series",
                },
            },
        },
    },
    {
        "name": "get_kpi_flags",
        "description": (
            "KPI bottleneck and trend flags only (below-benchmark metrics, stage comparisons, "
            "multi-month declines). Lighter than get_kpi_trends when you only need alerts."
        ),
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "get_scale_readiness",
        "description": (
            "Scale Planner verdict for paid ads (last 8 complete weeks): break-even ROAS, gap above "
            "break-even, runway months from cash reserves, bulk / hold / cut verdict and a "
            "recommended daily spend. Owners/admins only. Cite its numbers; if configured=false, ask "
            "the owner to fill in Business economics."
        ),
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "get_pipeline_grid",
        "description": (
            "Pipeline Grid view: every client card with contact, lifecycle stage, channel tag "
            "(organic/paid), source funnel, UTM (source/medium/campaign/term/content), funnel quiz + "
            "opt-in answers, and latest sales-call booking status with booking_at. Filter to answer "
            "questions like 'which paid leads from funnel X haven't booked yet'."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "query": {"type": "string", "description": "Search name, email, or phone"},
                "lifecycle_state": {
                    "type": "string",
                    "description": "cold_lead | engaged | booked | no_show | no_close | active | offboarding | dead",
                },
                "source_channel": {"type": "string", "enum": ["organic", "paid"]},
                "funnel_id": {"type": "string", "description": "Funnel UUID (from list_funnels)"},
                "booking_status": {"type": "string", "enum": list(BOOKING_STATUSES)},
                "include_answers": {
                    "type": "boolean",
                    "default": True,
                    "description": "Include flattened funnel quiz/opt-in answers per client",
                },
                "limit": {"type": "integer", "default": 40, "minimum": 1, "maximum": 500},
            },
        },
    },
    {
        "name": "list_funnels",
        "description": (
            "List the org's funnels (id, name, slug, domain) with their steps. Use the ids with "
            "get_funnel_dashboard, get_funnel_analytics, list_funnel_leads, and the funnel_id "
            "filters on client/KPI tools. Organic (non-funnel) traffic is channel='organic', not a funnel."
        ),
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "get_funnel_dashboard",
        "description": (
            "Funnels dashboard in one call (same as the Funnels tab): weekly scorecard with "
            "benchmark week, opt-ins -> booked -> showed -> closed -> cash stages, ad spend, "
            "cost per result, and cash. channel='organic' is the Organic card, channel='paid' "
            "or a funnel_id scopes to paid funnels. Pass compare_start/compare_end to benchmark "
            "against another range (its average week). Defaults to the last 30 days."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "start": {"type": "string", "description": "YYYY-MM-DD inclusive"},
                "end": {"type": "string", "description": "YYYY-MM-DD inclusive"},
                "channel": {"type": "string", "enum": ["organic", "paid", "all"]},
                "funnel_id": {"type": "string", "description": "Funnel UUID; omit for all funnels"},
                "compare_start": {"type": "string", "description": "YYYY-MM-DD inclusive"},
                "compare_end": {"type": "string", "description": "YYYY-MM-DD inclusive"},
            },
        },
    },
    {
        "name": "get_funnel_analytics",
        "description": (
            "Deep analytics for one funnel: definition + steps, step counts and step-to-step "
            "conversion, bookings, revenue, top UTM sources and referrers, plus tracking health "
            "(last event, events/min, 24h errors). Defaults to the last 30 days."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "funnel_id": {"type": "string", "description": "Funnel UUID"},
                "range_days": {"type": "integer", "default": 30, "minimum": 1, "maximum": 365},
                "start": {"type": "string", "description": "YYYY-MM-DD inclusive; with end, overrides range_days"},
                "end": {"type": "string", "description": "YYYY-MM-DD inclusive"},
            },
            "required": ["funnel_id"],
        },
    },
    {
        "name": "list_funnel_leads",
        "description": (
            "Leads captured by one funnel (the funnel Leads tab): contact, lead source, step "
            "reached, live pipeline stage, new-vs-existing client, is_test (a test submission, left "
            "out of the numbers), captured_at, and quiz/opt-in answers. Newest first."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "funnel_id": {"type": "string", "description": "Funnel UUID"},
                "limit": {"type": "integer", "default": 200, "minimum": 1, "maximum": 1000},
            },
            "required": ["funnel_id"],
        },
    },
    {
        "name": "get_funnel_ad_spend",
        "description": (
            "Weekly ad spend entries per funnel (amount_usd, ads_deployed, angles_deployed per "
            "week_start) in a date range. Defaults to the last 90 days."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "start": {"type": "string", "description": "YYYY-MM-DD inclusive"},
                "end": {"type": "string", "description": "YYYY-MM-DD inclusive"},
                "funnel_id": {"type": "string", "description": "Funnel UUID; omit for all funnels"},
            },
        },
    },
    {
        "name": "update_funnel_ad_spend",
        "description": (
            "WRITE. Set one week's ad spend + creative-velocity counts for a funnel (same as the 'Log"
            " spend & ads' popover). amount_usd=0 with no counts clears the week. Gated: "
            "funnels:write scope + org write opt-in."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "funnel_id": {"type": "string", "description": "Funnel UUID; omit for the 'All funnels' view"},
                "week_start": {"type": "string", "description": "YYYY-MM-DD, any day in the week"},
                "amount_usd": {"type": "number", "minimum": 0, "maximum": 10000000},
                "ads_deployed": {"type": "integer", "minimum": 0, "maximum": 10000},
                "angles_deployed": {"type": "integer", "minimum": 0, "maximum": 10000},
            },
            "required": ["week_start", "amount_usd"],
        },
    },
    {
        "name": "set_funnel_scorecard_metric",
        "description": (
            "WRITE. Hand-edit one count row of the Funnels scorecard grid for one week (visitors, "
            "leads, booked_calls, calls_on_calendar, live_calls, deals_closed, or cash_collected). "
            "value=null reverts the cell to the computed number. For ad spend / ads / angles, use "
            "update_funnel_ad_spend instead. To fix several cells, pass edits: all are saved, or "
            "none if one is invalid. Gated: funnels:write scope + org write opt-in."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "funnel_id": {"type": "string", "description": "Funnel UUID; omit for the 'All funnels' view"},
                "channel": {"type": "string", "enum": ["all", "paid", "organic"]},
                "week_start": {"type": "string", "description": "YYYY-MM-DD, any day in the week"},
                "metric_key": {
                    "type": "string",
                    "enum": [
                        "visitors",
                        "leads",
                        "booked_calls",
                        "calls_on_calendar",
                        "live_calls",
                        "deals_closed",
                        "cash_collected",
                    ],
                },
                "value": {
                    "type": ["number", "null"],
                    "minimum": 0,
                    "maximum": 1000000000,
                    "description": "null reverts the cell to the computed value",
                },
                "edits": {
                    "type": "array",
                    "minItems": 1,
                    "maxItems": 100,
                    "description": "Several cells of this view; use instead of week_start/metric_key/value",
                    "items": {
                        "type": "object",
                        "properties": {
                            "week_start": {"type": "string"},
                            "metric_key": {"type": "string"},
                            "value": {"type": ["number", "null"]},
                        },
                        "required": ["week_start", "metric_key", "value"],
                    },
                },
            },
        },
    },
    {
        "name": "get_kpi_funnel_summary",
        "description": (
            "Opt-ins -> Booked -> Showed -> Closed -> Cash stage strip for a date range, split "
            "by channel (organic / paid / all) or one funnel. Lighter than get_funnel_dashboard "
            "when you only need stage totals and conversion. Defaults to the last 30 days."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "start": {"type": "string", "description": "YYYY-MM-DD inclusive"},
                "end": {"type": "string", "description": "YYYY-MM-DD inclusive"},
                "channel": {"type": "string", "enum": ["organic", "paid", "all"]},
                "funnel_id": {"type": "string", "description": "Funnel UUID (implicitly paid)"},
            },
        },
    },
    {
        "name": "get_team_members",
        "description": (
            "Sales/marketing team roster: each member's user_id, name, email, access role, "
            "team_role (sales | marketing | null) and whether they owe a daily EOD form, plus "
            "the org's EOD/reminder/digest settings. Use user_id as rep_user_id in other KPI tools."
        ),
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "get_team_overview",
        "description": (
            "Team KPI tracking (Organic tab team cards): per sales-team member EOD submission "
            "status by day, setter activity and notes, closer activity, and each metric vs the "
            "same span of the previous period plus best month, with 'needs attention' flags. "
            "Use period=week|month with an optional anchor date, or an explicit start/end range."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "period": {"type": "string", "enum": ["week", "month"], "default": "month"},
                "anchor": {"type": "string", "description": "Any YYYY-MM-DD inside the period; defaults to today"},
                "start": {"type": "string", "description": "YYYY-MM-DD inclusive (range mode; requires end)"},
                "end": {"type": "string", "description": "YYYY-MM-DD inclusive; switches to range mode"},
            },
        },
    },
    {
        "name": "get_kpi_rep_performance",
        "description": (
            "Per-rep (setter/closer) funnel and close/cash totals for a window, the equal-length "
            "previous period, and each metric's personal-best month. Defaults to the last 30 days."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "days": {"type": "integer", "default": 30, "minimum": 1, "maximum": 365},
                "start": {"type": "string", "description": "YYYY-MM-DD inclusive (overrides days)"},
                "end": {"type": "string", "description": "YYYY-MM-DD inclusive"},
            },
        },
    },
    {
        "name": "get_kpi_daily_entries",
        "description": (
            "Daily KPI ledger rows (the Organic KPI calendar/grid): outreach, replies, follow-ups, "
            "conversations, bookings, calls taken, no-shows, closes, cash, followers, content, "
            "computed rates, plus EOD text (best_content_type, setter_context). Org aggregate by "
            "default; pass rep_user_id (from get_team_members) for one rep's own EOD rows. "
            "Defaults to the last 30 days; max 366 days."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "start": {"type": "string", "description": "YYYY-MM-DD inclusive"},
                "end": {"type": "string", "description": "YYYY-MM-DD inclusive"},
                "rep_user_id": {"type": "string", "description": "Optional rep user UUID"},
            },
        },
    },
    {
        "name": "get_kpi_day_detail",
        "description": (
            "Drill into one KPI day: which clients' payments made up cash_collected (Stripe/Whop/"
            "manual) and which clients were booked that day."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {"entry_date": {"type": "string", "description": "YYYY-MM-DD"}},
            "required": ["entry_date"],
        },
    },
    {
        "name": "get_kpi_benchmarks",
        "description": (
            "Org KPI targets (Targets drawer): per-metric % bands used for bottleneck flags and "
            "scorecard coloring, plus content-type tags."
        ),
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "get_instagram_performance",
        "description": (
            "Marketing Intel Instagram read model: period KPIs with prior-window comparison "
            "(reach/views/saves/engagement deltas), weekly_trend pattern series, trend_flags, "
            "and top_posts + underperformers each with instagram_url (permalink) and numerical "
            "metrics (reach, views, saved, engagement_rate_pct, etc). Cite posts by URL + metrics. "
            "Requires Instagram connected in SweepOS Integrations."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "days": {
                    "type": "integer",
                    "default": 90,
                    "minimum": 7,
                    "maximum": 365,
                    "description": "Trailing window in days (also compared to the prior equal window)",
                },
                "start": {"type": "string", "description": "Inclusive org-local YYYY-MM-DD; needs end"},
                "end": {"type": "string", "description": "Inclusive org-local YYYY-MM-DD; overrides days"},
                "compare_start": {"type": "string", "description": "Prior-period start; default same length before start"},
                "compare_end": {"type": "string", "description": "Prior-period end (YYYY-MM-DD)"},
            },
        },
    },
    {
        "name": "get_instagram_top_posts",
        "description": (
            "Top Instagram posts by engagement rate, each with instagram_url and metrics, plus "
            "last_synced_at. Cite posts by instagram_url, not caption. Optional format_bucket "
            "(reel|carousel|image|video) or theme_key filter."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "days": {"type": "integer", "default": 90, "minimum": 7, "maximum": 365},
                "format_bucket": {"type": "string"},
                "theme_key": {"type": "string"},
                "limit": {"type": "integer", "default": 10, "minimum": 1, "maximum": 25},
            },
        },
    },
    {
        "name": "get_instagram_underperforming_posts",
        "description": (
            "Lowest-engagement Instagram posts in the window, each with instagram_url and metrics, "
            "plus last_synced_at. Cite posts by instagram_url, not caption. Contrast with "
            "get_instagram_top_posts."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "days": {"type": "integer", "default": 90, "minimum": 7, "maximum": 365},
                "format_bucket": {"type": "string"},
                "limit": {"type": "integer", "default": 5, "minimum": 1, "maximum": 10},
            },
        },
    },
    {
        "name": "search_resource_docs",
        "description": (
            "Search the Sweep consulting knowledge base: builtin SOP library + this org's custom/overridden "
            "docs (offer building, ICP, funnels, sales, fulfillment, etc). Use for strategic consulting "
            "questions alongside live Marketing Intel / Instagram / Terminal data. Returns ranked matches "
            "with excerpts (and optional full markdown)."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "query": {
                    "type": "string",
                    "description": "Natural-language topic, e.g. 'build an offer', 'objection handling', 'ICP'",
                },
                "category": {
                    "type": "string",
                    "description": "Optional filter: SOP | AI Skill | Template | Guide",
                },
                "sop_category": {
                    "type": "string",
                    "description": "Optional track: foundations | marketing | sales | operations | fulfillment",
                },
                "limit": {"type": "integer", "default": 8, "minimum": 1, "maximum": 25},
                "include_content": {
                    "type": "boolean",
                    "default": True,
                    "description": "Include markdown body (truncated) for each match",
                },
            },
            "required": ["query"],
        },
    },
    {
        "name": "list_resource_docs",
        "description": (
            "Catalog the org SOP library and custom resource docs (built-ins + overrides + customs). "
            "Prefer search_resource_docs for topical consulting questions; use this to browse by "
            "category / sop_category, then get_resource_doc for full content."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "category": {
                    "type": "string",
                    "description": "Optional category filter: SOP | AI Skill | Template | Guide",
                },
                "sop_category": {
                    "type": "string",
                    "description": "Optional track: foundations | marketing | sales | operations | fulfillment",
                },
                "include_content": {
                    "type": "boolean",
                    "default": False,
                    "description": "If true, include markdown content for each doc (can be large)",
                },
                "limit": {"type": "integer", "default": 200, "minimum": 1, "maximum": 500},
            },
        },
    },
    {
        "name": "get_resource_doc",
        "description": (
            "Get one SOP / resource doc by resource_id, including full markdown. "
            "Use after search_resource_docs or list_resource_docs when you need the complete framework."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "resource_id": {
                    "type": "string",
                    "description": "Document resource_id slug (e.g. building-an-offer-sop, defining-your-icp)",
                },
            },
            "required": ["resource_id"],
        },
    },
    {
        "name": "list_org_resource_library",
        "description": (
            "List org-specific resource-library items (text, markdown, image, video_url, url) uploaded "
            "in Resources — testimonials, case studies, custom SOPs, etc. Complementary to the "
            "platform SOP library (list_resource_docs / search_resource_docs)."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "kind": {"type": "string", "description": "Optional kind filter"},
                "tag": {"type": "string", "description": "Optional tag filter"},
                "limit": {"type": "integer", "default": 200, "minimum": 1, "maximum": 500},
            },
        },
    },
    {
        "name": "get_org_resource_library_item",
        "description": "Get one org-specific resource-library item by id (full text/markdown when present).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "item_id": {"type": "string", "description": "Library item UUID"},
            },
            "required": ["item_id"],
        },
    },
    {
        "name": "list_brevo_senders",
        "description": (
            "List verified Brevo sender email/name options for this org. "
            "ALWAYS call this before send_client_email and ask the user which sender_email "
            "and sender_name to use in the Claude UI."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "active_only": {
                    "type": "boolean",
                    "default": True,
                    "description": "If true, only return active/verified senders",
                },
            },
        },
    },
    {
        "name": "send_client_email",
        "description": (
            "Send a transactional email to one SweepOS client via the org Brevo integration. "
            "Required: client_id, sender_email, sender_name (from list_brevo_senders), subject, "
            "html_content and/or text_content, and confirm_send=true after the user approves. "
            "Ask the user to pick sender_email + sender_name from list_brevo_senders first."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "client_id": {"type": "string", "description": "Client UUID"},
                "sender_email": {
                    "type": "string",
                    "description": "From address chosen from list_brevo_senders",
                },
                "sender_name": {
                    "type": "string",
                    "description": "From display name (ask user; often the sender's listed name)",
                },
                "subject": {"type": "string"},
                "html_content": {"type": "string"},
                "text_content": {"type": "string"},
                "reply_to_email": {"type": "string"},
                "reply_to_name": {"type": "string"},
                "confirm_send": {
                    "type": "boolean",
                    "description": "Must be true after user confirms recipient, subject, body, and sender",
                },
            },
            "required": ["client_id", "sender_email", "sender_name", "subject", "confirm_send"],
        },
    },
    {
        "name": "owner_list_organizations",
        "description": (
            "Owner only. List every organization on the platform with headline stats: "
            "user/client/funnel counts, cash collected (last 30d, previous 30d, all-time), MRR, and "
            "activity (online now, active seconds last 7d/30d). Use to find which org_id to drill "
            "into with the other owner_* tools."
        ),
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "owner_get_organization_dashboard",
        "description": (
            "Owner only. One org's full dashboard: pipeline counts by stage, funnel conversion, "
            "Stripe MRR/ARR/subscriptions, cash collected, Terminal-style KPI summary for the range, "
            "30-day growth signals and LLM usage/cost."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "org_id": {
                    "type": "string",
                    "description": "Organization UUID (get from owner_list_organizations)",
                },
                "range_days": {
                    "type": "integer",
                    "default": 30,
                    "minimum": 1,
                    "maximum": 3660,
                    "description": "Rolling window for the Terminal-style KPI fields when scope is unset",
                },
                "scope": {
                    "type": "string",
                    "description": "'mtd' for month-to-date, 'all' for all-time, omit for rolling range_days",
                },
            },
            "required": ["org_id"],
        },
    },
    {
        "name": "owner_get_organization_kpi_snapshot",
        "description": (
            "Owner only. Detailed KPI Command Center snapshot for one organization: cards (outreach, "
            "calls booked/taken, closes, cash collected, rates), daily series, and bottleneck/decline"
            " flags, for a given date range."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "org_id": {"type": "string", "description": "Organization UUID"},
                "days": {"type": "integer", "default": 30, "minimum": 1, "maximum": 365},
                "start": {"type": "string", "description": "YYYY-MM-DD inclusive; overrides days"},
                "end": {"type": "string", "description": "YYYY-MM-DD inclusive; overrides days"},
                "include_flags": {"type": "boolean", "default": True},
                "include_series": {"type": "boolean", "default": True},
            },
            "required": ["org_id"],
        },
    },
    {
        "name": "owner_get_organization_shared_space",
        "description": (
            "Owner only. Read the consulting-portal shared-space pad(s) for one organization — the "
            "collaborative notes/doc shared between the coach and their client-facing portal. Returns"
            " all pads (title + content + revision) unless pad_id narrows to one."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "org_id": {"type": "string", "description": "Organization UUID"},
                "pad_id": {"type": "string", "description": "Optional: fetch one specific pad by UUID"},
            },
            "required": ["org_id"],
        },
    },
    {
        "name": "owner_get_llm_usage_timeseries",
        "description": (
            "Owner only. Daily estimated LLM API cost/usage over time — platform-wide (omit org_id) "
            "or for one organization (pass org_id): calls, tokens, and estimated cost in USD."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "org_id": {
                    "type": "string",
                    "description": "Optional: scope to one organization; omit for platform total",
                },
                "days": {"type": "integer", "default": 30, "minimum": 1, "maximum": 1095},
                "scope": {"type": "string", "description": "'mtd' or 'all'; overrides days"},
            },
        },
    },
    {
        "name": "get_messaging_matrix",
        "description": (
            "The org's Messaging Matrix: angles found in its transcribed Instagram posts and Meta "
            "ads, each scored 0-100 vs the org's own content, 50 = average: growth_score (did its "
            "posts grow the business: clients naming the post, follower jump, organic buyers after), "
            "organic_score (engagement), paid_score (cash per dollar, else cost per booked call or "
            "result) and overall_score (the three blended equally), with sample counts and reasoning. Use to answer 'what "
            "messaging works' and to pick angles to recreate. Consulting tier."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "channel": {"type": "string", "enum": ["growth", "organic", "paid"], "description": "Rank by one pillar's score"},
                "awareness_stage": {
                    "type": "string",
                    "enum": ["unaware", "problem_aware", "solution_aware", "product_aware", "most_aware"],
                },
                "min_samples": {"type": "integer", "default": 1, "minimum": 0, "maximum": 50},
                "limit": {"type": "integer", "default": 20, "minimum": 1, "maximum": 100},
            },
        },
    },
    {
        "name": "get_messaging_angle",
        "description": (
            "One Messaging Matrix angle with its evidence: every tagged post or ad, the verbatim "
            "quote that carries the angle, its item score, metrics, and Instagram URL. Also returns "
            "the latest Recreate draft if one exists. Get angle_id from get_messaging_matrix."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {"angle_id": {"type": "string", "description": "Angle UUID"}},
            "required": ["angle_id"],
        },
    },
    {
        "name": "recreate_messaging_angle",
        "description": (
            "Draft three new hooks, a script outline and a CTA that reuse a proven angle, built from "
            "the angle's two best transcripts. Saved on the angle as an unapproved draft "
            "(approved=false); nothing is posted or launched. Org admins/owners only."
        ),
        "inputSchema": {
            "type": "object",
            "properties": {
                "angle_id": {"type": "string", "description": "Angle UUID"},
                "channel": {"type": "string", "enum": ["organic", "paid"], "default": "organic"},
            },
            "required": ["angle_id"],
        },
    },
]

# Payments/MRR, Meta Ads, call transcripts, Instagram posts + transcripts, EOD write.
from app.mcp.extra_tools import (  # noqa: E402  (after TOOLS so extra_tools can import helpers lazily)
    EXTRA_TOOL_NAMES,
    EXTRA_TOOLS,
    EXTRA_WRITE_TOOLS,
    run_extra_tool,
)

TOOLS.extend(EXTRA_TOOLS)

# Sales Data (sales dashboard, call audits), Meta Ads drill-downs, Content Engine transcript analyses
# and funnel snapshots (read + model + gated save).
from app.mcp.growth_tools import (  # noqa: E402
    GROWTH_TOOL_NAMES,
    GROWTH_TOOLS,
    GROWTH_WRITE_TOOLS,
    run_growth_tool,
)

TOOLS.extend(GROWTH_TOOLS)

# Scaling roadmap and the Organic tab's ranked post gallery.
from app.mcp.scaling_tools import (  # noqa: E402
    ORGANIC_GALLERY_TOOLS,
    ROADMAP_TOOL_NAMES,
    SCALING_TOOL_NAMES,
    SCALING_TOOLS,
    run_scaling_tool,
)

TOOLS.extend(SCALING_TOOLS)

# Intelligence tab (profile, offer ladder, email templates: read + owner/admin writes) and
# the notification bell (read).
from app.mcp.intelligence_tools import (  # noqa: E402
    INTELLIGENCE_TOOL_NAMES,
    INTELLIGENCE_TOOLS,
    INTELLIGENCE_WRITE_TOOLS,
    run_intelligence_tool,
)

TOOLS.extend(INTELLIGENCE_TOOLS)

# Platform SOP library writes (owner_* so only system owners see or run them).
from app.mcp.sop_tools import (  # noqa: E402
    SOP_DESTRUCTIVE_TOOLS,
    SOP_TOOL_NAMES,
    SOP_TOOLS,
    SOP_WRITE_TOOLS,
    run_sop_tool,
)

TOOLS.extend(SOP_TOOLS)

# Brevo contacts: list lists, push clients into Brevo (gated open-world write), import status.
from app.mcp.brevo_tools import (  # noqa: E402
    BREVO_TOOL_NAMES,
    BREVO_TOOLS,
    BREVO_WRITE_TOOLS,
    run_brevo_tool,
)

TOOLS.extend(BREVO_TOOLS)

# System owners: run any read-only tool above against a client org they oversee.
from app.mcp.owner_proxy import OWNER_PROXY_TOOL, run_owner_query  # noqa: E402

from app.mcp.funnel_builder_tools import (  # noqa: E402
    FUNNEL_BUILDER_TOOL_NAMES,
    FUNNEL_BUILDER_TOOLS,
    FUNNEL_BUILDER_WRITE_TOOLS,
    run_funnel_builder_tool,
)

TOOLS.extend(FUNNEL_BUILDER_TOOLS)
TOOLS.append(OWNER_PROXY_TOOL)


# Tool annotations: ChatGPT (and Claude) skip the write-confirmation prompt for read-only
# tools. Everything is read-only except send_client_email (emails a real client), the
# two funnel-scorecard write tools and the EOD write tool (mutate numbers; gated by org
# opt-in + the funnels:write scope).
# recreate_messaging_angle only saves an unapproved draft inside SweepOS: a write (so
# clients confirm, and it spends LLM budget) but not open-world.
_WRITE_TOOLS = (
    {"send_client_email", "update_funnel_ad_spend", "set_funnel_scorecard_metric"}
    | EXTRA_WRITE_TOOLS
    | BREVO_WRITE_TOOLS
)
# save_funnel_snapshot stores a what-if model inside SweepOS (gated like the scorecard
# writes) but reaches nothing outside it, so it is a draft-style write too.
# The Intelligence writes change org settings inside SweepOS only, so they are draft-style
# writes too (the client confirms them; nothing leaves SweepOS).
# The SOP library writes change platform content inside SweepOS only, so they are
# draft-style writes too; deleting a SOP is the one destructive tool.
_DRAFT_WRITE_TOOLS = (
    {"recreate_messaging_angle"}
    | GROWTH_WRITE_TOOLS
    | INTELLIGENCE_WRITE_TOOLS
    | SOP_WRITE_TOOLS
    | FUNNEL_BUILDER_WRITE_TOOLS
)
for _tool in TOOLS:
    # No "title": it only repeated the name and cost ~1.5k tokens across the list.
    _tool["annotations"] = {
        "readOnlyHint": _tool["name"] not in _WRITE_TOOLS | _DRAFT_WRITE_TOOLS,
        "destructiveHint": _tool["name"] in SOP_DESTRUCTIVE_TOOLS,
        "openWorldHint": _tool["name"] in _WRITE_TOOLS,
    }


def _www_authenticate() -> str:
    from app.services.mcp_oauth_service import advertised_scopes, mcp_issuer, mcp_resource

    issuer = mcp_issuer()
    resource = mcp_resource()
    meta = f"{issuer}/.well-known/oauth-protected-resource"
    if resource.startswith(issuer + "/"):
        suffix = resource[len(issuer) + 1 :]
        if suffix:
            meta = f"{meta}/{suffix}"
    return (
        f'Bearer realm="SweepOS", resource_metadata="{meta}", '
        f'scope="{" ".join(advertised_scopes())}"'
    )


def _unauthorized(detail: str = "Authentication required") -> JSONResponse:
    return JSONResponse(
        status_code=401,
        content={"error": "unauthorized", "detail": detail},
        headers={"WWW-Authenticate": _www_authenticate()},
    )


def _extract_bearer(request: Request) -> Optional[str]:
    auth = request.headers.get("Authorization") or request.headers.get("authorization") or ""
    if auth.lower().startswith("bearer "):
        return auth.split(" ", 1)[1].strip()
    return None


def _auth_context(request: Request) -> Optional[dict]:
    token = _extract_bearer(request)
    if not token:
        return None
    return verify_mcp_access_token(token)


def _text_result(payload: Any) -> dict:
    """Wrap a payload as MCP text content. Compact JSON; the size budget is applied at
    tools/call (app.mcp.budget.fit_result), which shortens lists while keeping valid JSON."""
    from app.mcp.budget import dumps

    text = payload if isinstance(payload, str) else dumps(payload)
    if len(text) > 2_000_000:  # memory guard only; fit_result brings it under budget
        text = text[:2_000_000]
    return {"content": [{"type": "text", "text": text}]}


def _dump(value: Any) -> Any:
    """Serialize Pydantic model instances (and lists of them) to plain JSON-able data."""
    if isinstance(value, list):
        return [_dump(v) for v in value]
    if isinstance(value, dict):
        return {k: _dump(v) for k, v in value.items()}
    if hasattr(value, "model_dump"):
        return value.model_dump(mode="json")
    if hasattr(value, "dict"):
        return value.dict()
    return value


class _McpUser:
    """current_user stand-in for calling REST handlers directly; org comes from the MCP token."""

    def __init__(self, user_id: Optional[uuid.UUID], org_id: uuid.UUID):
        self.id = user_id
        self.org_id = org_id
        self.selected_org_id = org_id


def _call_api(db: Session, fn, **kwargs) -> Any:
    """Run a REST handler and return its JSON-able payload, or an {"error": ...} dict."""
    try:
        return _dump(fn(db=db, **kwargs))
    except HTTPException as exc:
        return {"error": exc.detail}
    except Exception:
        logger.exception("MCP tool handler %s failed", getattr(fn, "__name__", fn))
        db.rollback()
        return {"error": "internal error"}


def _uuid_arg(args: dict, key: str) -> Optional[uuid.UUID]:
    """Parse an optional UUID argument; raises ValueError on a malformed value."""
    raw = args.get(key)
    return uuid.UUID(str(raw)) if raw else None


def _date_window(args: dict, default_days: int, max_days: Optional[int] = None) -> tuple[str, str]:
    """start/end strings from args, defaulting to the trailing `default_days` ending today."""
    from datetime import date, timedelta

    end = args.get("end") or date.today().isoformat()
    start = args.get("start")
    if not start:
        try:
            start = (date.fromisoformat(end) - timedelta(days=default_days - 1)).isoformat()
        except ValueError:
            start = end  # let the handler report the bad date
    if max_days:
        try:
            floor = date.fromisoformat(end) - timedelta(days=max_days - 1)
            if date.fromisoformat(start) < floor:
                start = floor.isoformat()
        except ValueError:
            pass
    return start, end


def _require_system_owner(db: Session, user_id: Optional[uuid.UUID]):
    """
    Gate for owner_* tools (cross-org platform data). Returns (user, None) when the
    caller is a system owner (sudo admin, or OWNER/ADMIN in the main Sweep org);
    otherwise returns (None, error_result) to hand straight back to the caller.
    """
    from app.models.user import User
    from app.api.deps import user_is_system_owner

    user = db.query(User).filter(User.id == user_id).first() if user_id else None
    if not user or not user_is_system_owner(user, db):
        return None, _text_result(
            {
                "error": "forbidden",
                "detail": (
                    "System owner access required for this tool "
                    "(sudo admin, or OWNER/ADMIN in the main Sweep org)."
                ),
            }
        )
    return user, None


# Scope required for the funnel-scorecard write tools. Deliberately NOT part of the
# server's default mcp_scopes() list — it is advertised (advertised_scopes), and a client gets
# it only by requesting it, so connections made before that need to reconnect.
FUNNEL_WRITE_SCOPE = "funnels:write"


def _require_funnel_scope_and_switch(
    db: Session, org_id: uuid.UUID, auth_ctx: Optional[dict], switch: str, error: str, message: str
):
    """None when the token has FUNNEL_WRITE_SCOPE and the org turned `switch` on, else an error result."""
    from app.models.organization import Organization

    granted_scopes = ((auth_ctx or {}).get("scope") or "").split()
    if FUNNEL_WRITE_SCOPE not in granted_scopes:
        return _text_result(
            {
                "error": "insufficient_scope",
                "message": (
                    f"This tool requires the '{FUNNEL_WRITE_SCOPE}' MCP scope. "
                    "Reconnect with that scope granted."
                ),
            }
        )
    org = db.query(Organization).filter(Organization.id == org_id).first()
    if not org or not getattr(org, switch):
        return _text_result({"error": error, "message": message})
    return None


def _require_funnel_write_access(db: Session, org_id: uuid.UUID, auth_ctx: Optional[dict]):
    """
    Gate for the funnel-scorecard write tools: FUNNEL_WRITE_SCOPE on the token plus the
    org's opt-in (Organization.mcp_scorecard_write_enabled, off by default; a human flips
    it on in Integrations settings). Returns None when the write is allowed.
    """
    return _require_funnel_scope_and_switch(
        db, org_id, auth_ctx, "mcp_scorecard_write_enabled", "scorecard_writes_disabled",
        "Automated scorecard writes are off for this org. A human must enable "
        "them in Integrations settings before this tool can write.",
    )


def _require_funnel_build_access(db: Session, org_id: uuid.UUID, auth_ctx: Optional[dict]):
    """Same gate for the funnel-building tools, behind their own org switch."""
    return _require_funnel_scope_and_switch(
        db, org_id, auth_ctx, "mcp_funnel_build_enabled", "funnel_building_disabled",
        "Funnel building by AI agents is off for this org. A human must enable it in "
        "Integrations settings before this tool can change funnels.",
    )


def _page_sales_signals(signals: Any, args: dict) -> Any:
    """Page the three long lists of the sales-signals payload (newest first)."""
    if not isinstance(signals, dict):
        return signals
    try:
        limit = max(1, min(40, int(args.get("limit") or 8)))
        offset = max(0, int(args.get("offset") or 0))
    except (TypeError, ValueError):
        limit, offset = 8, 0
    sizes = {"insights": limit, "active_client_insights": max(1, (limit * 3) // 4), "meeting_summaries": max(1, limit // 2)}
    out = dict(signals)
    paging: dict = {}
    for key, size in sizes.items():
        rows = signals.get(key)
        if not isinstance(rows, list):
            continue
        start = (offset * size) // limit
        out[key] = rows[start:start + size]
        paging[key] = {"returned": len(out[key]), "total": len(rows), "offset": start}
    nxt = offset + limit
    out["paging"] = {**paging, "next_offset": nxt if any(p["offset"] + p["returned"] < p["total"] for p in paging.values()) else None}
    return out


def _is_owner_proxy(auth_ctx: Optional[dict]) -> bool:
    return bool((auth_ctx or {}).get("owner_proxy"))


_DM_NOT_SHARED = "Drawn from this org's Instagram DMs, which are not shared across organizations."


def _matrix_without_dm(result: dict) -> dict:
    """Owner proxy: DM gaps (lead quotes) stay inside their org. Demand counts are numbers only."""
    out = dict(result)
    out["gaps"] = [g for g in result.get("gaps") or [] if g.get("channel") != "dm"]
    return out


def _angle_without_dm(detail: dict) -> dict:
    out = dict(detail)
    out["prospect_themes"] = [t for t in detail.get("prospect_themes") or [] if t.get("channel") != "dm"]
    draft = detail.get("last_draft")
    if isinstance(draft, dict) and draft.get("uses_dm"):
        out["last_draft"] = None
        out["last_draft_note"] = _DM_NOT_SHARED
    return out


def _intel_without_dm(payload: dict) -> dict:
    bundle = payload.get("content_bundle")
    if isinstance(bundle, dict) and bundle.get("dm_grounded"):
        return {**payload, "content_bundle": None, "content_bundle_note": _DM_NOT_SHARED}
    return payload


def _dm_source_guard(source: str, auth_ctx: Optional[dict]) -> str:
    """DM-derived themes stay inside their own org: an owner proxy read gets call themes only."""
    return "calls" if (auth_ctx or {}).get("owner_proxy") else source


def _dm_data_allowed(db: Session, org_id: uuid.UUID) -> bool:
    """DM-derived data (themes with quotes, stall points) is served only while the org is
    still connected to Instagram: disconnecting stops every use of DM content by an AI."""
    from app.services.dm_sales_signal_service import still_connected

    return still_connected(db, org_id)


def _run_tool(
    name: str,
    arguments: dict,
    org_id: uuid.UUID,
    db: Session,
    *,
    user_id: Optional[uuid.UUID] = None,
    auth_ctx: Optional[dict] = None,
) -> dict:
    args = arguments or {}
    if name in EXTRA_TOOL_NAMES:
        return run_extra_tool(name, args, org_id, db, user_id=user_id, auth_ctx=auth_ctx)
    if name in GROWTH_TOOL_NAMES:
        return run_growth_tool(name, args, org_id, db, user_id=user_id, auth_ctx=auth_ctx)
    if name in SCALING_TOOL_NAMES:
        return run_scaling_tool(name, args, org_id, db, user_id=user_id, auth_ctx=auth_ctx)
    if name in INTELLIGENCE_TOOL_NAMES:
        return run_intelligence_tool(name, args, org_id, db, user_id=user_id, auth_ctx=auth_ctx)
    if name in SOP_TOOL_NAMES:
        return run_sop_tool(name, args, org_id, db, user_id=user_id, auth_ctx=auth_ctx)
    if name in FUNNEL_BUILDER_TOOL_NAMES:
        return run_funnel_builder_tool(name, args, org_id, db, user_id=user_id, auth_ctx=auth_ctx)
    if name in BREVO_TOOL_NAMES:
        return run_brevo_tool(name, args, org_id, db, user_id=user_id, auth_ctx=auth_ctx)
    if name == OWNER_PROXY_TOOL["name"]:
        return run_owner_query(args, org_id, db, user_id=user_id, auth_ctx=auth_ctx)
    if name == "get_connection_context":
        from app.models.organization import Organization
        from app.models.user import User

        org = db.query(Organization).filter(Organization.id == org_id).first()
        user = db.query(User).filter(User.id == user_id).first() if user_id else None
        return _text_result(
            {
                "org_id": str(org_id),
                "org_name": org.name if org else (auth_ctx or {}).get("org_name"),
                "user_id": str(user_id) if user_id else None,
                "user_email": (user.email if user else (auth_ctx or {}).get("sub")),
                "role": (auth_ctx or {}).get("role"),
                "scopes": (auth_ctx or {}).get("scope"),
                "hint": (
                    "If this org is wrong, disconnect the Claude connector and reconnect. "
                    "When your Google account belongs to multiple Sweep orgs, you will be asked to pick one."
                ),
            }
        )
    if name == "search":
        return _text_result(search_for_mcp(db, org_id, str(args.get("query") or "")))
    if name == "fetch":
        return _text_result(fetch_for_mcp(db, org_id, str(args.get("id") or ""), user_id=user_id))
    if name == "list_clients":
        try:
            funnel_id = _uuid_arg(args, "funnel_id")
        except ValueError:
            return _text_result({"error": "invalid funnel_id"})
        rows = list_clients_for_mcp(
            db,
            org_id,
            query=args.get("query"),
            lifecycle_state=args.get("lifecycle_state"),
            source_channel=args.get("source_channel"),
            funnel_id=funnel_id,
            limit=int(args.get("limit") or 50),
        )
        return _text_result({"clients": rows, "count": len(rows)})
    if name == "get_pipeline_grid":
        try:
            funnel_id = _uuid_arg(args, "funnel_id")
        except ValueError:
            return _text_result({"error": "invalid funnel_id"})
        include_answers = args.get("include_answers")
        return _text_result(
            list_pipeline_grid_for_mcp(
                db,
                org_id,
                query=args.get("query"),
                lifecycle_state=args.get("lifecycle_state"),
                source_channel=args.get("source_channel"),
                funnel_id=funnel_id,
                booking_status=args.get("booking_status"),
                include_answers=True if include_answers is None else bool(include_answers),
                limit=int(args.get("limit") or 40),
            )
        )
    if name in FUNNEL_TEAM_TOOLS:
        return _run_funnel_team_tool(name, args, org_id, db, user_id=user_id)
    if name in _FUNNEL_WRITE_TOOLS:
        denial = _require_funnel_write_access(db, org_id, auth_ctx)
        if denial:
            return denial
        return _run_funnel_write_tool(name, args, org_id, db, user_id=user_id)
    if name in MESSAGING_MATRIX_TOOLS:
        return _run_messaging_matrix_tool(name, args, org_id, db, user_id=user_id, auth_ctx=auth_ctx)
    if name == "get_client_profile":
        cid = args.get("client_id")
        if not cid:
            return _text_result({"error": "client_id required"})
        try:
            client_uuid = uuid.UUID(str(cid))
        except ValueError:
            return _text_result({"error": "invalid client_id"})
        bundle = build_client_profile_bundle(db, org_id, client_uuid)
        if not bundle:
            return _text_result({"error": "client not found"})
        return _text_result(bundle)
    if name == "search_clients_by_email":
        email = args.get("email") or ""
        rows = search_clients_by_email(db, org_id, email)
        return _text_result({"clients": rows, "count": len(rows)})
    if name == "get_marketing_intel":
        include_sop = args.get("include_sop")
        if include_sop is None:
            include_sop = False
        intel = get_marketing_intel_bootstrap_for_mcp(
            db,
            org_id,
            user_id=user_id,
            include_sop=bool(include_sop),
        )
        return _text_result(_intel_without_dm(intel) if _is_owner_proxy(auth_ctx) else intel)
    if name == "get_org_sales_signals":
        return _text_result(_page_sales_signals(get_org_sales_signals_for_mcp(db, org_id), args))
    if name == "list_org_sales_themes":
        source = _dm_source_guard(str(args.get("source") or "calls"), auth_ctx)
        if source != "calls" and not _dm_data_allowed(db, org_id):
            # Owner decision 2026-12-21: calls and DMs share one themes report, so a
            # disconnected org asking for DM themes gets its call themes instead of nothing.
            source = "calls"
        return _text_result(
            list_org_sales_themes_for_mcp(
                db,
                org_id,
                validated_only=bool(args.get("validated_only") or False),
                limit=int(args.get("limit") or 25),
                kind=str(args.get("kind") or "all"),
                source=source,
            )
        )
    if name == "get_dm_stall_points":
        from app.services.dm_stall_points import list_points_payload

        if not _dm_data_allowed(db, org_id):
            return _text_result({"stall_points": [], "note": "Instagram is disconnected."})
        return _text_result({"stall_points": list_points_payload(db, org_id, limit=int(args.get("limit") or 20))})
    if name == "get_org_intelligence_profile":
        from app.services.marketing_intel_bundle import compact_sales_signals

        intel = get_org_intelligence_for_mcp(db, org_id, user_id=user_id)
        if isinstance(intel.get("signals"), dict):
            intel["signals"] = compact_sales_signals(intel["signals"])
        return _text_result(intel)
    if name == "search_sales_clips":
        return _text_result(
            search_sales_clips_for_mcp(
                db,
                org_id,
                kind=args.get("kind"),
                query=args.get("query"),
                limit=int(args.get("limit") or 40),
            )
        )
    if name == "get_client_call_insights":
        cid = args.get("client_id")
        if not cid:
            return _text_result({"error": "client_id required"})
        try:
            client_uuid = uuid.UUID(str(cid))
        except ValueError:
            return _text_result({"error": "invalid client_id"})
        return _text_result(
            get_client_call_insights_for_mcp(
                db,
                org_id,
                client_uuid,
                limit=int(args.get("limit") or 10),
            )
        )
    if name == "get_terminal_dashboard":
        sections = args.get("sections")
        if sections is not None and not isinstance(sections, list):
            sections = None
        return _text_result(
            build_terminal_dashboard_for_mcp(
                db,
                org_id,
                user_id=user_id,
                sections=sections,
                mode=args.get("mode") or "overview",
                finances_range_days=int(args.get("finances_range_days") or 30),
                finances_scope=args.get("finances_scope"),
                appointments_limit=int(args.get("appointments_limit") or 20),
            )
        )
    if name == "get_kpi_snapshot":
        include_flags = args.get("include_flags")
        include_series = args.get("include_series")
        sync = args.get("sync")
        return _text_result(
            get_kpi_snapshot_for_mcp(
                db,
                org_id,
                days=int(args.get("days") or 30),
                start=args.get("start"),
                end=args.get("end"),
                include_flags=True if include_flags is None else bool(include_flags),
                include_series=True if include_series is None else bool(include_series),
                sync=bool(sync) if sync is not None else False,
            )
        )
    if name == "get_kpi_monthly_rollups":
        return _text_result(
            get_kpi_monthly_rollups_for_mcp(
                db,
                org_id,
                months=int(args.get("months") or 12),
            )
        )
    if name == "get_kpi_trends":
        return _text_result(
            get_kpi_trends_for_mcp(
                db,
                org_id,
                months=int(args.get("months") or 6),
            )
        )
    if name == "get_kpi_flags":
        return _text_result(get_kpi_flags_for_mcp(db, org_id))
    if name == "get_scale_readiness":
        role = str((auth_ctx or {}).get("role") or "").lower().rsplit(".", 1)[-1]
        if role not in ("owner", "admin"):
            return _text_result({"error": "Scale readiness includes cash reserves; owners and admins only."})
        from app.api.business_economics import compute_readiness

        return _text_result(compute_readiness(db, org_id))
    if name == "get_marketing_ideas":
        return _text_result(
            get_marketing_ideas_for_mcp(db, org_id, allow_dm_grounded=not _is_owner_proxy(auth_ctx))
        )
    if name == "get_instagram_performance":
        from app.services.date_window import explicit_window

        start, end = args.get("start") or None, args.get("end") or None
        try:
            window = explicit_window(db, org_id, start, end)
            compare = explicit_window(
                db, org_id, args.get("compare_start") or None, args.get("compare_end") or None, name="compare_"
            )
        except HTTPException as exc:
            return _text_result({"error": "invalid_input", "detail": exc.detail})
        payload = get_instagram_performance_for_mcp(
            db,
            org_id,
            days=max(7, min(365, int(args.get("days") or 90))),
            window=window,
            compare_window=compare,
        )
        if window is not None and payload.get("connected"):
            # Echo the org-local dates asked for; the service only sees UTC bounds.
            payload["range_end"] = end
            if start:
                payload["range_start"] = start
        return _text_result(payload)
    if name == "get_instagram_top_posts":
        return _text_result(
            get_instagram_top_posts_for_mcp(
                db,
                org_id,
                days=int(args.get("days") or 90),
                format_bucket=args.get("format_bucket"),
                theme_key=args.get("theme_key"),
                limit=int(args.get("limit") or 10),
            )
        )
    if name == "get_instagram_underperforming_posts":
        return _text_result(
            get_instagram_underperforming_posts_for_mcp(
                db,
                org_id,
                days=int(args.get("days") or 90),
                format_bucket=args.get("format_bucket"),
                limit=int(args.get("limit") or 5),
            )
        )
    if name == "search_resource_docs":
        ensure_resource_documents_table(db)
        include_content = args.get("include_content")
        return _text_result(
            search_resource_docs(
                db,
                org_id,
                query=str(args.get("query") or ""),
                category=args.get("category"),
                sop_category=args.get("sop_category"),
                limit=int(args.get("limit") or 8),
                include_content=True if include_content is None else bool(include_content),
            )
        )
    if name == "list_resource_docs":
        ensure_resource_documents_table(db)
        docs = list_docs_for_org(db, org_id)
        category = str(args.get("category") or "").strip().lower()
        sop_category = str(args.get("sop_category") or "").strip().lower()
        include_content = bool(args.get("include_content") or False)
        limit = int(args.get("limit") or 200)
        if category:
            docs = [d for d in docs if str(d.get("category") or "").strip().lower() == category]
        if sop_category:
            docs = [
                d for d in docs if str(d.get("sop_category") or "").strip().lower() == sop_category
            ]
        docs = docs[: max(1, min(limit, 500))]
        if include_content:
            docs = [ensure_doc_content(d) for d in docs]
            # Cap bodies for MCP size
            capped = []
            for d in docs:
                item = dict(d)
                content = str(item.get("content") or "")
                if len(content) > 18_000:
                    item["content"] = content[:18_000] + "\n\n…[truncated for MCP]"
                capped.append(item)
            docs = capped
        else:
            docs = [
                {
                    "resource_id": d.get("resource_id"),
                    "category": d.get("category"),
                    "sop_category": d.get("sop_category"),
                    "title": d.get("title"),
                    "description": d.get("description"),
                    "powered_by": d.get("powered_by"),
                    "video_url": d.get("video_url"),
                    "is_custom": d.get("is_custom"),
                    "is_builtin": d.get("is_builtin"),
                    "updated_at": d.get("updated_at"),
                    "sort_order": d.get("sort_order"),
                }
                for d in docs
            ]
        return _text_result(
            {
                "docs": docs,
                "count": len(docs),
                "usage": (
                    "SOP / resource catalog. For topical consulting questions prefer "
                    "search_resource_docs; then get_resource_doc for a full framework."
                ),
            }
        )
    if name == "get_resource_doc":
        rid = str(args.get("resource_id") or "").strip()
        if not rid:
            return _text_result({"error": "resource_id required"})
        ensure_resource_documents_table(db)
        doc = get_doc_for_org(db, org_id, rid)
        if not doc:
            return _text_result({"error": "resource doc not found"})
        return _text_result(ensure_doc_content(doc))
    if name == "list_org_resource_library":
        ensure_resource_library_table(db)
        items = list_library_items(db, org_id)
        kind = str(args.get("kind") or "").strip().lower()
        tag = str(args.get("tag") or "").strip()
        limit = int(args.get("limit") or 200)
        if kind:
            items = [i for i in items if str(i.get("kind") or "").strip().lower() == kind]
        if tag:
            items = [i for i in items if tag in (i.get("tags") or [])]
        items = items[: max(1, min(limit, 500))]
        return _text_result({"items": items, "count": len(items)})
    if name == "get_org_resource_library_item":
        raw = str(args.get("item_id") or "").strip()
        if not raw:
            return _text_result({"error": "item_id required"})
        ensure_resource_library_table(db)
        try:
            item = get_library_item(db, org_id, uuid.UUID(raw))
        except ValueError:
            return _text_result({"error": "invalid item_id"})
        if not item:
            return _text_result({"error": "resource library item not found"})
        return _text_result(item)
    if name == "list_brevo_senders":
        active_only = args.get("active_only")
        if active_only is None:
            active_only = True
        return _text_result(
            list_brevo_senders_for_mcp(
                db,
                org_id,
                user_id=user_id,
                active_only=bool(active_only),
            )
        )
    if name == "send_client_email":
        return _text_result(
            send_client_email_for_mcp(
                db,
                org_id,
                user_id=user_id,
                client_id=str(args.get("client_id") or ""),
                sender_email=str(args.get("sender_email") or ""),
                sender_name=str(args.get("sender_name") or ""),
                subject=str(args.get("subject") or ""),
                html_content=args.get("html_content"),
                text_content=args.get("text_content"),
                reply_to_email=args.get("reply_to_email"),
                reply_to_name=args.get("reply_to_name"),
                confirm_send=bool(args.get("confirm_send")),
            )
        )
    if name == "owner_list_organizations":
        admin_user, denial = _require_system_owner(db, user_id)
        if denial:
            return denial
        from app.api.admin import list_organizations as _admin_list_organizations

        rows = _admin_list_organizations(db=db, admin_user=admin_user)
        return _text_result({"organizations": _dump(rows)})
    if name == "owner_get_organization_dashboard":
        admin_user, denial = _require_system_owner(db, user_id)
        if denial:
            return denial
        oid = args.get("org_id")
        if not oid:
            return _text_result({"error": "org_id required"})
        try:
            target_org_id = uuid.UUID(str(oid))
        except ValueError:
            return _text_result({"error": "invalid org_id"})
        from app.api.admin import get_organization_dashboard as _admin_get_dashboard

        try:
            payload = _admin_get_dashboard(
                org_id=target_org_id,
                range_days=int(args.get("range_days") or 30),
                scope=args.get("scope"),
                db=db,
                admin_user=admin_user,
            )
        except Exception as exc:
            return _text_result({"error": getattr(exc, "detail", str(exc))})
        return _text_result(_dump(payload))
    if name == "owner_get_organization_kpi_snapshot":
        admin_user, denial = _require_system_owner(db, user_id)
        if denial:
            return denial
        oid = args.get("org_id")
        if not oid:
            return _text_result({"error": "org_id required"})
        try:
            target_org_id = uuid.UUID(str(oid))
        except ValueError:
            return _text_result({"error": "invalid org_id"})
        from app.api.admin import admin_get_kpi_snapshot as _admin_kpi_snapshot

        try:
            payload = _admin_kpi_snapshot(
                org_id=target_org_id,
                days=int(args.get("days") or 30),
                start=args.get("start"),
                end=args.get("end"),
                include_flags=bool(args.get("include_flags", True)),
                include_series=bool(args.get("include_series", True)),
                db=db,
                admin_user=admin_user,
            )
        except Exception as exc:
            return _text_result({"error": getattr(exc, "detail", str(exc))})
        return _text_result(_dump(payload))
    if name == "owner_get_organization_shared_space":
        admin_user, denial = _require_system_owner(db, user_id)
        if denial:
            return denial
        oid = args.get("org_id")
        if not oid:
            return _text_result({"error": "org_id required"})
        try:
            target_org_id = uuid.UUID(str(oid))
        except ValueError:
            return _text_result({"error": "invalid org_id"})
        from app.api.admin import (
            admin_list_portal_shared_pads as _admin_list_pads,
            admin_get_portal_shared_pad_by_id as _admin_get_pad,
        )

        pad_id = args.get("pad_id")
        try:
            if pad_id:
                payload = _admin_get_pad(
                    org_id=target_org_id,
                    pad_id=uuid.UUID(str(pad_id)),
                    since_revision=None,
                    db=db,
                    admin_user=admin_user,
                )
                return _text_result(_dump(payload))
            payload = _admin_list_pads(org_id=target_org_id, db=db, admin_user=admin_user)
        except Exception as exc:
            return _text_result({"error": getattr(exc, "detail", str(exc))})
        return _text_result({"pads": _dump(payload)})
    if name == "owner_get_llm_usage_timeseries":
        admin_user, denial = _require_system_owner(db, user_id)
        if denial:
            return denial
        raw_org_id = args.get("org_id")
        try:
            target_org_id = uuid.UUID(str(raw_org_id)) if raw_org_id else None
        except ValueError:
            return _text_result({"error": "invalid org_id"})
        from app.api.admin import get_llm_usage_timeseries as _admin_llm_usage

        try:
            payload = _admin_llm_usage(
                days=int(args.get("days") or 30),
                scope=args.get("scope"),
                org_id=target_org_id,
                db=db,
                admin_user=admin_user,
            )
        except Exception as exc:
            return _text_result({"error": getattr(exc, "detail", str(exc))})
        return _text_result(_dump(payload))
    return _text_result({"error": f"Unknown tool: {name}"})


FUNNEL_TEAM_TOOLS = {
    "list_funnels",
    "get_funnel_dashboard",
    "get_funnel_analytics",
    "list_funnel_leads",
    "get_funnel_ad_spend",
    "get_kpi_funnel_summary",
    "get_team_members",
    "get_team_overview",
    "get_kpi_rep_performance",
    "get_kpi_daily_entries",
    "get_kpi_day_detail",
    "get_kpi_benchmarks",
}


def _run_funnel_team_tool(
    name: str,
    args: dict,
    org_id: uuid.UUID,
    db: Session,
    *,
    user_id: Optional[uuid.UUID] = None,
) -> dict:
    """Funnels / team KPI tools — thin wrappers over the same REST handlers the app uses."""
    from app.api import funnels as funnels_api
    from app.api import kpi as kpi_api
    from app.api import team as team_api

    user = _McpUser(user_id, org_id)
    try:
        funnel_id = _uuid_arg(args, "funnel_id")
    except ValueError:
        return _text_result({"error": "invalid funnel_id"})

    if name == "list_funnels":
        from sqlalchemy import asc
        from app.models.funnel import Funnel, FunnelStep
        from app.schemas.funnel import FunnelStep as FunnelStepSchema

        funnels = db.query(Funnel).filter(Funnel.org_id == org_id).order_by(Funnel.created_at.desc()).all()
        steps_by_funnel: dict = {}
        for step in (
            db.query(FunnelStep).filter(FunnelStep.org_id == org_id).order_by(asc(FunnelStep.step_order)).all()
        ):
            steps_by_funnel.setdefault(step.funnel_id, []).append(
                FunnelStepSchema.model_validate(step, from_attributes=True).model_dump(mode="json")
            )
        rows = [
            {
                "funnel_id": str(f.id),
                "name": f.name,
                "slug": f.slug,
                "domain": f.domain,
                "env": f.env,
                "steps_changed_at": f.steps_changed_at.isoformat() if f.steps_changed_at else None,
                "client_id": str(f.client_id) if f.client_id else None,
                "created_at": f.created_at.isoformat() if f.created_at else None,
                "steps": steps_by_funnel.get(f.id, []),
            }
            for f in funnels
        ]
        return _text_result({"funnels": rows, "count": len(rows)})

    if name == "get_funnel_dashboard":
        start, end = _date_window(args, 30)
        channel = args.get("channel")
        return _text_result(
            _call_api(
                db,
                funnels_api.get_funnel_dashboard,
                start=start,
                end=end,
                channel=None if channel == "all" else channel,
                funnel_id=funnel_id,
                compare_start=args.get("compare_start"),
                compare_end=args.get("compare_end"),
                current_user=user,
            )
        )

    if name == "get_funnel_analytics":
        if not funnel_id:
            return _text_result({"error": "funnel_id required"})
        funnel = _call_api(db, funnels_api.get_funnel, funnel_id=funnel_id, current_user=user)
        if isinstance(funnel, dict) and "error" in funnel:
            return _text_result(funnel)
        return _text_result(
            {
                "funnel": funnel,
                "analytics": _call_api(
                    db,
                    funnels_api.get_funnel_analytics,
                    funnel_id=funnel_id,
                    range_days=int(args.get("range_days") or 30),
                    start=args.get("start"),
                    end=args.get("end"),
                    current_user=user,
                ),
                "health": _call_api(db, funnels_api.get_funnel_health, funnel_id=funnel_id, current_user=user),
            }
        )

    if name == "list_funnel_leads":
        if not funnel_id:
            return _text_result({"error": "funnel_id required"})
        return _text_result(
            _call_api(
                db,
                funnels_api.list_funnel_leads,
                funnel_id=funnel_id,
                limit=max(1, min(int(args.get("limit") or 200), 1000)),
                current_user=user,
            )
        )

    if name == "get_funnel_ad_spend":
        start, end = _date_window(args, 90)
        payload = _call_api(
            db,
            funnels_api.list_funnel_ad_spend,
            start=start,
            end=end,
            funnel_id=funnel_id,
            current_user=user,
        )
        if isinstance(payload, list):
            payload = {"start": start, "end": end, "weeks": payload}
        return _text_result(payload)

    if name == "get_kpi_funnel_summary":
        start, end = _date_window(args, 30)
        return _text_result(
            _call_api(
                db,
                kpi_api.get_kpi_funnel_summary,
                start=start,
                end=end,
                channel=args.get("channel"),
                funnel_id=funnel_id,
                current_user=user,
            )
        )

    if name == "get_team_members":
        members = _call_api(db, team_api.get_team_members, current_user=user)
        if isinstance(members, dict):
            return _text_result(members)
        return _text_result(
            {
                "members": members,
                "count": len(members),
                "settings": _call_api(db, team_api.get_team_kpi_settings, current_user=user),
            }
        )

    if name == "get_team_overview":
        period = args.get("period") or "month"
        return _text_result(
            _call_api(
                db,
                team_api.get_team_overview,
                period=period,
                anchor=args.get("anchor"),
                start=args.get("start"),
                end=args.get("end"),
                current_user=user,
            )
        )

    if name == "get_kpi_rep_performance":
        return _text_result(
            _call_api(
                db,
                kpi_api.get_kpi_rep_performance,
                days=max(1, min(int(args.get("days") or 30), 365)),
                start=args.get("start"),
                end=args.get("end"),
                current_user=user,
            )
        )

    if name == "get_kpi_daily_entries":
        start, end = _date_window(args, 30, max_days=366)
        payload = _call_api(
            db,
            kpi_api.list_kpi_entries,
            start=start,
            end=end,
            sync=False,
            rep_user_id=args.get("rep_user_id"),
            current_user=user,
        )
        if isinstance(payload, list):
            payload = {"start": start, "end": end, "entries": payload, "count": len(payload)}
        return _text_result(payload)

    if name == "get_kpi_day_detail":
        entry_date = str(args.get("entry_date") or "").strip()
        if not entry_date:
            return _text_result({"error": "entry_date required"})
        return _text_result(
            {
                "revenue": _call_api(
                    db, kpi_api.get_kpi_revenue_contributors, entry_date=entry_date, current_user=user
                ),
                "booked_clients": _call_api(
                    db, kpi_api.get_kpi_bookable_clients, entry_date=entry_date, current_user=user
                ),
            }
        )

    if name == "get_kpi_benchmarks":
        return _text_result(_call_api(db, kpi_api.get_kpi_benchmarks, current_user=user))

    return _text_result({"error": f"Unknown tool: {name}"})


MESSAGING_MATRIX_TOOLS = {"get_messaging_matrix", "get_messaging_angle", "recreate_messaging_angle"}


def _run_messaging_matrix_tool(
    name: str,
    args: dict,
    org_id: uuid.UUID,
    db: Session,
    *,
    user_id: Optional[uuid.UUID] = None,
    auth_ctx: Optional[dict] = None,
) -> dict:
    """Messaging Matrix tools. Org comes from the MCP token, never from arguments."""
    from app.services import messaging_matrix_service as mm
    if not mm.org_has_matrix_access(db, org_id):
        return _text_result(
            {"error": "consulting_tier_required", "message": "The Messaging Matrix is available on consulting tiers."}
        )
    if name == "get_messaging_matrix":
        channel = args.get("channel") if args.get("channel") in ("growth", "organic", "paid") else None
        matrix = mm.list_matrix(
            db,
            org_id,
            channel=channel,
            awareness_stage=args.get("awareness_stage") or None,
            min_samples=max(0, min(int(args.get("min_samples") or 1), 50)),
            limit=max(1, min(int(args.get("limit") or 20), 100)),
        )
        return _text_result(_matrix_without_dm(matrix) if _is_owner_proxy(auth_ctx) else matrix)
    try:
        angle_id = _uuid_arg(args, "angle_id")
    except ValueError:
        angle_id = None
    if angle_id is None:
        return _text_result({"error": "invalid angle_id"})
    if name == "get_messaging_angle":
        try:
            detail = mm.angle_detail(db, org_id, angle_id)
            return _text_result(_angle_without_dm(detail) if _is_owner_proxy(auth_ctx) else detail)
        except LookupError:
            return _text_result({"error": "angle_not_found"})
    role = str((auth_ctx or {}).get("role") or "").lower()
    if role not in ("admin", "owner"):
        return _text_result(
            {"error": "forbidden", "message": "Only org admins or owners can create Recreate drafts."}
        )
    channel = args.get("channel") if args.get("channel") in ("organic", "paid") else "organic"
    try:
        return _text_result(mm.recreate_angle(db, org_id, angle_id, channel=channel, user_id=user_id))
    except LookupError:
        return _text_result({"error": "angle_not_found"})
    except (ValueError, RuntimeError) as exc:
        return _text_result({"error": "draft_failed", "message": str(exc)})


_FUNNEL_WRITE_TOOLS = {"update_funnel_ad_spend", "set_funnel_scorecard_metric"}

# metric_keys that belong to the dedicated ad-spend table, not the generic override
# table. set_funnel_scorecard_metric rejects these so there is exactly one write path
# per metric; use update_funnel_ad_spend for them instead.
_AD_SPEND_METRIC_KEYS = {"new_ads", "new_angles", "ad_spend"}


def _run_funnel_write_tool(
    name: str,
    args: dict,
    org_id: uuid.UUID,
    db: Session,
    *,
    user_id: Optional[uuid.UUID] = None,
) -> dict:
    """
    The two funnel-scorecard write tools. Calls _require_org_funnel (the same 404
    check the human-edit REST endpoints run) and the same service functions those
    endpoints call (upsert_ad_spend / set_override), tagged source="mcp_agent" so
    an automated write is distinguishable from a human's edit. Caller must have
    already passed _require_funnel_write_access.
    """
    from pydantic import ValidationError

    from app.api.funnels import _parse_channel, _require_org_funnel
    from app.schemas.funnel import FunnelAdSpendIn, FunnelScorecardOverrideIn
    from app.mcp.intelligence_tools import _note_before
    from app.services.funnel_dashboard import upsert_ad_spend, week_start_for
    from app.services.funnel_scorecard import EDITABLE_FIELDS, set_override

    if name == "update_funnel_ad_spend":
        try:
            body = FunnelAdSpendIn(**{k: v for k, v in args.items() if k in FunnelAdSpendIn.model_fields})
        except ValidationError as exc:
            return _text_result({"error": "invalid_input", "detail": str(exc)})
        try:
            _require_org_funnel(db, org_id, body.funnel_id)
        except HTTPException as exc:
            return _text_result({"error": exc.detail})
        row = upsert_ad_spend(
            db,
            org_id,
            body.funnel_id,
            body.week_start,
            int(round(body.amount_usd * 100)),
            user_id,
            ads_deployed=body.ads_deployed,
            angles_deployed=body.angles_deployed,
            source="mcp_agent",
        )
        logger.info(
            "mcp scorecard write tool=update_funnel_ad_spend org=%s user=%s funnel=%s week=%s amount_usd=%s",
            org_id, user_id, body.funnel_id, body.week_start, body.amount_usd,
        )
        if row is None:
            return _text_result({"cleared": True, "funnel_id": str(body.funnel_id) if body.funnel_id else None})
        return _text_result(
            {
                "funnel_id": str(row.funnel_id) if row.funnel_id else None,
                "week_start": row.week_start.isoformat(),
                "amount_usd": row.amount_cents / 100.0,
                "ads_deployed": row.ads_deployed,
                "angles_deployed": row.angles_deployed,
                "source": row.source,
            }
        )

    if name == "set_funnel_scorecard_metric":
        many = args.get("edits") is not None
        if many and any(k in args for k in ("week_start", "metric_key", "value")):
            return _text_result(
                {"error": "invalid_input", "detail": "Pass either edits or a single week_start/metric_key/value"}
            )
        cells = args["edits"] if many else [args]
        if not isinstance(cells, list) or not 1 <= len(cells) <= 100:
            return _text_result({"error": "invalid_input", "detail": "edits must be a list of 1 to 100 cells"})

        # Check every cell before saving any.
        bodies = []
        seen = set()
        for i, cell in enumerate(cells):
            where = {"edit": i + 1} if many else {}
            if not isinstance(cell, dict) or (many and "value" not in cell):
                return _text_result({"error": "invalid_input", "detail": "each edit needs week_start, metric_key and value", **where})
            fields = {k: v for k, v in cell.items() if k in FunnelScorecardOverrideIn.model_fields}
            if many:
                fields.update(funnel_id=args.get("funnel_id"), channel=args.get("channel"))
            try:
                body = FunnelScorecardOverrideIn(**fields)
            except ValidationError as exc:
                return _text_result({"error": "invalid_input", "detail": str(exc), **where})
            if body.metric_key in _AD_SPEND_METRIC_KEYS:
                return _text_result(
                    {
                        "error": "wrong_tool",
                        "message": f"'{body.metric_key}' is set via update_funnel_ad_spend, not this tool.",
                        **where,
                    }
                )
            if many and body.metric_key not in EDITABLE_FIELDS:
                return _text_result(
                    {"error": f"'{body.metric_key}' is calculated from other rows and can't be edited", **where}
                )
            cell_key = (week_start_for(body.week_start), body.metric_key)
            if cell_key in seen:
                return _text_result({"error": "invalid_input", "detail": "the same week and metric is listed twice", **where})
            seen.add(cell_key)
            bodies.append(body)

        first = bodies[0]
        try:
            _require_org_funnel(db, org_id, first.funnel_id)
            channel = _parse_channel(first.channel)
        except HTTPException as exc:
            return _text_result({"error": exc.detail})
        replaced = []
        try:
            for body in bodies:
                previous = set_override(
                    db, org_id, body.funnel_id, channel, body.week_start, body.metric_key, body.value,
                    user_id, source="mcp_agent", commit=not many,
                )
                replaced.append(
                    {"week_start": body.week_start.isoformat(), "metric_key": body.metric_key, "value": previous}
                )
            if many:
                db.commit()
        except ValueError as exc:
            if many:
                db.rollback()
            return _text_result({"error": str(exc)})
        except Exception:
            if many:
                db.rollback()
            raise
        view = {"funnel_id": str(first.funnel_id) if first.funnel_id else None, "channel": channel or "all"}
        # value null = the cell had no hand edit before.
        _note_before({**view, "edits": replaced})
        for body in bodies:
            logger.info(
                "mcp scorecard write tool=set_funnel_scorecard_metric org=%s user=%s funnel=%s week=%s metric=%s value=%s",
                org_id, user_id, body.funnel_id, body.week_start, body.metric_key, body.value,
            )
        saved = [
            {
                "week_start": body.week_start.isoformat(),
                "metric_key": body.metric_key,
                "value": body.value,
                "editable": body.metric_key in EDITABLE_FIELDS,
            }
            for body in bodies
        ]
        return _text_result({**view, "saved": len(saved), "edits": saved} if many else {**view, **saved[0]})

    return _text_result({"error": f"Unknown tool: {name}"})


# Tools whose handlers already refuse when the org (or user) lacks a tab / tier. Hiding
# them from tools/list keeps the per-conversation tool list small; calling one anyway still
# returns the same "not enabled" error, so the gate itself never depends on this list.
_TAB_GATED_TOOLS = {
    "content_studio": {
        "get_meta_ads_dashboard", "list_meta_ad_sets", "list_meta_ads", "get_meta_ads_alerts",
        "get_meta_ads_campaign_breakdown", "get_funnel_creative_grid",
        "get_meta_ads_funnel_mappings", "get_meta_ads_status",
        "list_instagram_posts", "get_instagram_post", "get_instagram_account_history",
        "transcribe_instagram_post", "list_content_transcript_analyses",
        "get_content_to_client", "list_organic_posts_ranked",
    },
    "call_library": {"get_sales_dashboard", "list_sales_call_audits", "get_sales_call_audit"},
}


def _resource_json(payload: Any) -> str:
    """Resource JSON with raw (unescaped) Unicode, so clean_text sees hidden characters."""
    from app.mcp.budget import dumps

    return dumps(payload)


def _fit_resource_text(text: str) -> str:
    """resources/read text under the same context budget as tool results (valid JSON)."""
    from app.mcp.budget import fit_result

    return fit_result(None, {"content": [{"type": "text", "text": text}]})["content"][0]["text"]


def _visible_tools(db: Session, org_id: uuid.UUID, user_id: Optional[uuid.UUID]) -> list:
    """TOOLS minus the ones this caller can't run: owner_* for non-owners, tools of a
    locked tab, and Messaging Matrix tools without a consulting tier. Any lookup failure
    shows the tool (the handler still enforces its own gate)."""
    hidden: set = set()
    try:
        from app.api.deps import user_is_system_owner
        from app.models.user import User

        user = db.query(User).filter(User.id == user_id).first() if user_id else None
        if not user or not user_is_system_owner(user, db):
            hidden |= {t["name"] for t in TOOLS if t["name"].startswith("owner_")}
    except Exception:
        logger.warning("tools/list owner check failed; listing owner tools", exc_info=True)
        db.rollback()
    try:
        from app.api.deps import check_tab_access

        caller = _McpUser(user_id, org_id)
        for tab, names in _TAB_GATED_TOOLS.items():
            if not check_tab_access(tab, caller, db):
                hidden |= names
    except Exception:
        logger.warning("tools/list tab check failed; listing all tab tools", exc_info=True)
        db.rollback()
    try:
        from app.services import messaging_matrix_service as mm

        if not mm.org_has_matrix_access(db, org_id):
            # The roadmap uses the same consulting-tier rule.
            hidden |= MESSAGING_MATRIX_TOOLS | ROADMAP_TOOL_NAMES
    except Exception:
        logger.warning("tools/list matrix check failed; listing matrix tools", exc_info=True)
        db.rollback()
    return [t for t in TOOLS if t["name"] not in hidden]


# Every tool that is not readOnlyHint: rate limited per connection and audited.
_AUDITED_WRITE_TOOLS = frozenset(_WRITE_TOOLS | _DRAFT_WRITE_TOOLS)


def _run_write_tool(
    name: str,
    arguments: dict,
    org_id: uuid.UUID,
    db: Session,
    *,
    user_id: Optional[uuid.UUID],
    auth_ctx: Optional[dict],
    request_meta: Optional[dict],
) -> dict:
    """Run a write tool under the per-connection write limit, and record it in audit_logs."""
    from app.mcp.audit import outcome_of, record_write
    from app.mcp.intelligence_tools import pop_audit_before
    from app.mcp.limits import check_write

    ctx = auth_ctx or {}
    retry_after = check_write(ctx, org_id, name)
    if retry_after is not None:
        record_write(
            tool=name, org_id=org_id, user_id=user_id, auth_ctx=ctx, arguments=arguments,
            outcome={"outcome": "rate_limited", "retry_after_seconds": retry_after},
            request_meta=request_meta,
        )
        result = _text_result(
            {
                "error": "rate_limited",
                "message": (
                    f"Too many changes from this connection. Nothing was saved. Wait up to "
                    f"{retry_after} seconds, then retry only if the user still wants this change."
                ),
                "retry_after_seconds": retry_after,
            }
        )
        result["isError"] = True
        return result

    pop_audit_before()  # clear anything left on this context by an earlier call
    try:
        result = _run_tool(name, arguments, org_id, db, user_id=user_id, auth_ctx=ctx)
    except Exception as exc:
        record_write(
            tool=name, org_id=org_id, user_id=user_id, auth_ctx=ctx, arguments=arguments,
            outcome={"outcome": "error", "error": type(exc).__name__}, before=pop_audit_before(),
            request_meta=request_meta,
        )
        raise
    record_write(
        tool=name, org_id=org_id, user_id=user_id, auth_ctx=ctx, arguments=arguments,
        outcome=outcome_of(result), before=pop_audit_before(), request_meta=request_meta,
    )
    return result


def _handle_jsonrpc(
    body: dict,
    org_id: uuid.UUID,
    db: Session,
    *,
    user_id: Optional[uuid.UUID] = None,
    auth_ctx: Optional[dict] = None,
    request_meta: Optional[dict] = None,
) -> dict:
    req_id = body.get("id")
    method = body.get("method") or ""
    params = body.get("params") or {}

    if method == "initialize":
        requested = params.get("protocolVersion") or SERVER_INFO["protocolVersion"]
        negotiated = requested if requested in SUPPORTED_PROTOCOL_VERSIONS else SERVER_INFO["protocolVersion"]
        org_name = (auth_ctx or {}).get("org_name")
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "protocolVersion": negotiated,
                # Empty object advertises tools capability so Claude requests tools/list
                "capabilities": {"tools": {}, "resources": {}},
                # Read once by the client: tool content is data, writes need the user's ask.
                "instructions": SERVER_INSTRUCTIONS,
                "serverInfo": {
                    "name": SERVER_INFO["name"],
                    "version": SERVER_INFO["version"],
                    "title": f"SweepOS ({org_name})" if org_name else "SweepOS",
                },
            },
        }
    if method in ("notifications/initialized", "initialized"):
        return {"jsonrpc": "2.0", "id": req_id, "result": {}}
    if method == "tools/list":
        return {"jsonrpc": "2.0", "id": req_id, "result": {"tools": _visible_tools(db, org_id, user_id)}}
    if method == "tools/call":
        name = params.get("name")
        arguments = params.get("arguments") or {}
        if name in _AUDITED_WRITE_TOOLS:
            result = _run_write_tool(
                name, arguments, org_id, db, user_id=user_id, auth_ctx=auth_ctx, request_meta=request_meta
            )
        else:
            result = _run_tool(name, arguments, org_id, db, user_id=user_id, auth_ctx=auth_ctx)
        from app.mcp.budget import fit_result

        # The owner proxy gets the size budget of the tool it ran.
        budget_name = name
        if name == OWNER_PROXY_TOOL["name"] and isinstance(arguments, dict):
            budget_name = str(arguments.get("tool") or name)
        return {"jsonrpc": "2.0", "id": req_id, "result": fit_result(budget_name, result)}
    if method == "resources/list":
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "result": {
                "resources": [
                    {
                        "uri": "sweep://clients",
                        "name": "Clients",
                        "description": "List of clients in the connected org",
                        "mimeType": "application/json",
                    },
                    {
                        "uri": "sweep://marketing/intel",
                        "name": "Marketing Intel",
                        "description": (
                            "Org marketing intel: sales signals, themes, knowledge, playbook, "
                            "ICP, and drafted content bundle"
                        ),
                        "mimeType": "application/json",
                    },
                    {
                        "uri": "sweep://marketing/ideas",
                        "name": "Marketing ideas",
                        "description": "Latest drafted TOF/MOF/BOF Marketing Intel concepts",
                        "mimeType": "application/json",
                    },
                    {
                        "uri": "sweep://marketing/signals",
                        "name": "Sales signals",
                        "description": "Objections, struggles, wins, stories, and themes from calls",
                        "mimeType": "application/json",
                    },
                    {
                        "uri": "sweep://org/intelligence",
                        "name": "Org Intelligence profile",
                        "description": (
                            "Business context, ICP, unique selling proposition, sales approach, "
                            "brand voice, and offer ladder for the connected org"
                        ),
                        "mimeType": "application/json",
                    },
                    {
                        "uri": "sweep://terminal/dashboard",
                        "name": "Terminal dashboard",
                        "description": "Cash, MRR, trends, calendar, appointments, failed payments, leads",
                        "mimeType": "application/json",
                    },
                    {
                        "uri": "sweep://kpi/snapshot",
                        "name": "KPI snapshot",
                        "description": (
                            "KPI Command Center snapshot: cards, daily series, current-month totals, flags"
                        ),
                        "mimeType": "application/json",
                    },
                    {
                        "uri": "sweep://kpi/rollups",
                        "name": "KPI monthly totals",
                        "description": "Calendar-month KPI rollups (volume sums + funnel rates)",
                        "mimeType": "application/json",
                    },
                    {
                        "uri": "sweep://kpi/trends",
                        "name": "KPI trends",
                        "description": "Month-over-month KPI series plus decline/bottleneck flags",
                        "mimeType": "application/json",
                    },
                    {
                        "uri": "sweep://instagram/performance",
                        "name": "Instagram performance",
                        "description": (
                            "Period comparison, weekly trends, top and underperforming posts "
                            "with Instagram URLs and metrics"
                        ),
                        "mimeType": "application/json",
                    },
                    {
                        "uri": "sweep://instagram/top-posts",
                        "name": "Instagram top posts",
                        "description": "Top posts by engagement with permalinks and numerical metrics",
                        "mimeType": "application/json",
                    },
                    {
                        "uri": "sweep://instagram/underperformers",
                        "name": "Instagram underperformers",
                        "description": (
                            "Lowest-engagement posts with permalinks and numerical metrics"
                        ),
                        "mimeType": "application/json",
                    },
                    {
                        "uri": "sweep://resources/docs",
                        "name": "SOP / consulting knowledge base",
                        "description": (
                            "Catalog of builtin SOP library + org custom/overridden docs "
                            "(strategic consulting frameworks)"
                        ),
                        "mimeType": "application/json",
                    },
                    {
                        "uri": "sweep://resources/library",
                        "name": "Org resource library",
                        "description": (
                            "Per-org uploaded/linked resources (testimonials, case studies, "
                            "custom notes — text, markdown, image, video_url, url)"
                        ),
                        "mimeType": "application/json",
                    },
                    {
                        "uri": "sweep://brevo/senders",
                        "name": "Brevo senders",
                        "description": "Verified sender email/name options for outbound email",
                        "mimeType": "application/json",
                    },
                ]
            },
        }
    if method == "resources/read":
        uri = (params.get("uri") or "").strip()
        if uri.startswith("sweep://client/"):
            cid = uri.split("sweep://client/", 1)[1]
            try:
                bundle = build_client_profile_bundle(db, org_id, uuid.UUID(cid))
            except ValueError:
                bundle = None
            text = _resource_json(bundle or {"error": "not found"})
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "contents": [
                        {"uri": uri, "mimeType": "application/json", "text": _fit_resource_text(text)}
                    ]
                },
            }
        if uri == "sweep://clients":
            rows = list_clients_for_mcp(db, org_id, limit=100)
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "contents": [
                        {
                            "uri": uri,
                            "mimeType": "application/json",
                            "text": _fit_resource_text(_resource_json(rows)),
                        }
                    ]
                },
            }
        if uri == "sweep://marketing/intel":
            payload = get_marketing_intel_bootstrap_for_mcp(
                db, org_id, user_id=user_id, include_sop=True
            )
            text = _resource_json(payload)
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "contents": [
                        {"uri": uri, "mimeType": "application/json", "text": _fit_resource_text(text)}
                    ]
                },
            }
        if uri == "sweep://marketing/ideas":
            payload = get_marketing_ideas_for_mcp(db, org_id)
            text = _resource_json(payload)
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "contents": [
                        {"uri": uri, "mimeType": "application/json", "text": _fit_resource_text(text)}
                    ]
                },
            }
        if uri == "sweep://marketing/signals":
            payload = get_org_sales_signals_for_mcp(db, org_id)
            text = _resource_json(payload)
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "contents": [
                        {"uri": uri, "mimeType": "application/json", "text": _fit_resource_text(text)}
                    ]
                },
            }
        if uri == "sweep://org/intelligence":
            payload = get_org_intelligence_for_mcp(db, org_id, user_id=user_id)
            text = _resource_json(payload)
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "contents": [
                        {"uri": uri, "mimeType": "application/json", "text": _fit_resource_text(text)}
                    ]
                },
            }
        if uri == "sweep://terminal/dashboard":
            payload = build_terminal_dashboard_for_mcp(
                db, org_id, user_id=user_id, mode="overview"
            )
            text = _resource_json(payload)
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "contents": [
                        {"uri": uri, "mimeType": "application/json", "text": _fit_resource_text(text)}
                    ]
                },
            }
        if uri == "sweep://kpi/snapshot":
            payload = get_kpi_snapshot_for_mcp(db, org_id)
            text = _resource_json(payload)
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "contents": [
                        {"uri": uri, "mimeType": "application/json", "text": _fit_resource_text(text)}
                    ]
                },
            }
        if uri == "sweep://kpi/rollups":
            payload = get_kpi_monthly_rollups_for_mcp(db, org_id, months=12)
            text = _resource_json(payload)
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "contents": [
                        {"uri": uri, "mimeType": "application/json", "text": _fit_resource_text(text)}
                    ]
                },
            }
        if uri == "sweep://kpi/trends":
            payload = get_kpi_trends_for_mcp(db, org_id, months=6)
            text = _resource_json(payload)
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "contents": [
                        {"uri": uri, "mimeType": "application/json", "text": _fit_resource_text(text)}
                    ]
                },
            }
        if uri == "sweep://instagram/performance":
            payload = get_instagram_performance_for_mcp(db, org_id, days=90)
            text = _resource_json(payload)
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "contents": [
                        {"uri": uri, "mimeType": "application/json", "text": _fit_resource_text(text)}
                    ]
                },
            }
        if uri == "sweep://instagram/top-posts":
            payload = get_instagram_top_posts_for_mcp(db, org_id, days=90, limit=10)
            text = _resource_json(payload)
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "contents": [
                        {"uri": uri, "mimeType": "application/json", "text": _fit_resource_text(text)}
                    ]
                },
            }
        if uri == "sweep://instagram/underperformers":
            payload = get_instagram_underperforming_posts_for_mcp(db, org_id, days=90, limit=5)
            text = _resource_json(payload)
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "contents": [
                        {"uri": uri, "mimeType": "application/json", "text": _fit_resource_text(text)}
                    ]
                },
            }
        if uri == "sweep://brevo/senders":
            payload = list_brevo_senders_for_mcp(db, org_id, user_id=user_id, active_only=True)
            text = _resource_json(payload)
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "contents": [
                        {"uri": uri, "mimeType": "application/json", "text": _fit_resource_text(text)}
                    ]
                },
            }
        if uri == "sweep://resources/docs":
            ensure_resource_documents_table(db)
            payload = {"docs": list_docs_for_org(db, org_id)}
            text = _resource_json(payload)
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "contents": [
                        {"uri": uri, "mimeType": "application/json", "text": _fit_resource_text(text)}
                    ]
                },
            }
        if uri.startswith("sweep://resources/docs/"):
            rid = uri.split("sweep://resources/docs/", 1)[1]
            ensure_resource_documents_table(db)
            payload = get_doc_for_org(db, org_id, rid) or {"error": "resource doc not found"}
            text = _resource_json(payload)
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "contents": [
                        {"uri": uri, "mimeType": "application/json", "text": _fit_resource_text(text)}
                    ]
                },
            }
        if uri == "sweep://resources/library":
            ensure_resource_library_table(db)
            payload = {"items": list_library_items(db, org_id)}
            text = _resource_json(payload)
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "contents": [
                        {"uri": uri, "mimeType": "application/json", "text": _fit_resource_text(text)}
                    ]
                },
            }
        if uri.startswith("sweep://resources/library/"):
            raw = uri.split("sweep://resources/library/", 1)[1]
            ensure_resource_library_table(db)
            try:
                payload = get_library_item(db, org_id, uuid.UUID(raw)) or {"error": "resource library item not found"}
            except ValueError:
                payload = {"error": "invalid resource library item id"}
            text = _resource_json(payload)
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "contents": [
                        {"uri": uri, "mimeType": "application/json", "text": _fit_resource_text(text)}
                    ]
                },
            }
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "error": {"code": -32002, "message": f"Unknown resource: {uri}"},
        }
    if method == "ping":
        return {"jsonrpc": "2.0", "id": req_id, "result": {}}
    # We advertise the resources capability, so clients (ChatGPT's connector sync) may
    # list templates; and some clients probe prompts. Answer empty instead of -32601,
    # which some clients treat as a broken server and drop the connector's tools.
    if method == "resources/templates/list":
        return {"jsonrpc": "2.0", "id": req_id, "result": {"resourceTemplates": []}}
    if method == "prompts/list":
        return {"jsonrpc": "2.0", "id": req_id, "result": {"prompts": []}}

    return {
        "jsonrpc": "2.0",
        "id": req_id,
        "error": {"code": -32601, "message": f"Method not found: {method}"},
    }


def _serve_post(
    body: Any,
    ctx: dict,
    org_id: uuid.UUID,
    user_id: Optional[uuid.UUID],
    meta: dict,
    _mcp_headers,
) -> Response:
    """The blocking half of POST /mcp: rate-limit counters (Redis), then the JSON-RPC
    messages and their tools (database, provider APIs, LLM calls). mcp_endpoint runs it
    on the thread pool so a slow tool never holds the event loop, which every other
    request on this worker (web app included) shares."""
    from app.mcp.limits import check_requests

    messages = len(body) if isinstance(body, list) else 1
    if messages > MAX_BATCH_MESSAGES:
        return JSONResponse(
            status_code=400,
            content={
                "jsonrpc": "2.0",
                "error": {"code": -32600, "message": f"Batch too large (max {MAX_BATCH_MESSAGES} messages)"},
            },
            headers=_mcp_headers(),
        )
    retry_after = check_requests(ctx, org_id, messages)
    if retry_after is not None:
        req_id = body.get("id") if isinstance(body, dict) else None
        return JSONResponse(
            status_code=429,
            content={
                "jsonrpc": "2.0",
                "id": req_id,
                "error": {
                    "code": -32000,
                    "message": f"Rate limit exceeded for this connection. Retry in {retry_after} seconds.",
                    "data": {"retry_after_seconds": retry_after},
                },
            },
            headers=_mcp_headers({"Retry-After": str(retry_after)}),
        )
    db = SessionLocal()
    try:
        if isinstance(body, list):
            results = [
                _handle_jsonrpc(item, org_id, db, user_id=user_id, auth_ctx=ctx, request_meta=meta)
                for item in body
                if isinstance(item, dict)
            ]
            return JSONResponse(results, headers=_mcp_headers())
        if not isinstance(body, dict):
            return JSONResponse(
                status_code=400,
                content={"jsonrpc": "2.0", "error": {"code": -32600, "message": "Invalid Request"}},
                headers=_mcp_headers(),
            )
        # Notifications may omit id
        if body.get("method") and body.get("id") is None and str(body.get("method", "")).startswith("notifications/"):
            _handle_jsonrpc(body, org_id, db, user_id=user_id, auth_ctx=ctx, request_meta=meta)
            return Response(status_code=202, headers=_mcp_headers())
        return JSONResponse(
            _handle_jsonrpc(body, org_id, db, user_id=user_id, auth_ctx=ctx, request_meta=meta),
            headers=_mcp_headers(),
        )
    finally:
        db.close()


# JSON-RPC batch cap: each message counts against the rate limit, and one HTTP request
# should not carry an unbounded amount of work.
MAX_BATCH_MESSAGES = 20
# Requests per IP per minute that carry a bearer token which fails to verify. Generous:
# every user of one AI client shares its egress IPs, and expired tokens are routine.
BAD_TOKEN_PER_MINUTE = 600


@router.api_route("/mcp", methods=["GET", "POST", "DELETE", "OPTIONS"])
@router.api_route("/mcp/", methods=["GET", "POST", "DELETE", "OPTIONS"])
async def mcp_endpoint(request: Request):
    if request.method == "OPTIONS":
        return Response(status_code=204)

    # Unauthenticated GET is used by Claude for discovery handshake → 401
    ctx = _auth_context(request)
    if ctx is None:
        if _extract_bearer(request):
            # A bad or expired token skips the per-IP global throttle (see
            # app/middleware/global_rate_limit.py), so failed attempts get their own cap.
            from app.core.rate_limit import sliding_window_try_acquire
            from app.core.request_ip import get_client_ip

            allowed = await run_in_threadpool(
                sliding_window_try_acquire, f"mcp:badtoken:{get_client_ip(request)}", BAD_TOKEN_PER_MINUTE, 60
            )
            if not allowed:
                return JSONResponse(
                    status_code=429,
                    content={"detail": "Too many requests with an invalid token."},
                    headers={"Retry-After": "60"},
                )
        return _unauthorized()

    try:
        org_id = uuid.UUID(str(ctx["org_id"]))
    except (KeyError, ValueError):
        return _unauthorized("Invalid token claims")

    user_id: Optional[uuid.UUID] = None
    try:
        if ctx.get("user_id"):
            user_id = uuid.UUID(str(ctx["user_id"]))
    except ValueError:
        user_id = None

    session_id = request.headers.get("mcp-session-id") or request.headers.get("Mcp-Session-Id") or str(uuid.uuid4())

    def _mcp_headers(extra: Optional[dict] = None) -> dict:
        headers = {
            "Mcp-Session-Id": session_id,
            "MCP-Protocol-Version": request.headers.get("mcp-protocol-version")
            or request.headers.get("MCP-Protocol-Version")
            or SERVER_INFO["protocolVersion"],
        }
        if extra:
            headers.update(extra)
        return headers

    if request.method == "GET":
        accept = (request.headers.get("accept") or "").lower()
        # Streamable HTTP: GET opens a server→client SSE stream. Claude/Cowork expect
        # a held-open stream (not a one-shot body). Spec also allows 405; Claude.ai
        # often fails if GET is not a real SSE stream.
        wants_sse = (not accept) or ("text/event-stream" in accept) or ("*/*" in accept)
        if wants_sse:

            async def _sse_gen():
                # Prime stream (MCP resumability guidance)
                yield f"id: {uuid.uuid4().hex}\ndata:\n\n"
                yield (
                    "event: message\n"
                    f"data: {json.dumps({'jsonrpc': '2.0', 'method': 'notifications/message', 'params': {'level': 'info', 'data': 'connected'}})}\n\n"
                )
                # Keep connection open with comment heartbeats until client disconnects
                while True:
                    if await request.is_disconnected():
                        break
                    yield ": keepalive\n\n"
                    await asyncio.sleep(15)

            return StreamingResponse(
                _sse_gen(),
                status_code=200,
                media_type="text/event-stream",
                headers=_mcp_headers(
                    {
                        "Cache-Control": "no-cache, no-transform",
                        "Connection": "keep-alive",
                        # Some Claude clients reject charset suffix on SSE
                        "Content-Type": "text/event-stream",
                        "X-Accel-Buffering": "no",
                    }
                ),
            )
        return JSONResponse(
            {
                "status": "ok",
                "server": SERVER_INFO,
                "org_id": str(org_id),
                "tools": [t["name"] for t in TOOLS],
            },
            headers=_mcp_headers(),
        )

    if request.method == "DELETE":
        return JSONResponse({"status": "closed"}, headers=_mcp_headers())

    try:
        body = await request.json()
    except Exception:
        return JSONResponse(
            status_code=400,
            content={"jsonrpc": "2.0", "error": {"code": -32700, "message": "Parse error"}},
            headers=_mcp_headers(),
        )

    from app.core.request_ip import get_client_ip

    meta = {"ip": get_client_ip(request), "user_agent": request.headers.get("user-agent")}
    return await run_in_threadpool(_serve_post, body, ctx, org_id, user_id, meta, _mcp_headers)
