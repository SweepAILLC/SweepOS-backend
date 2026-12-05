"""Roadmap templates — the Sweep Scaling Flow, as code.

Derived from Sweep onboarding / consultation calls (Aug–Dec 2026): month 1 sets the
goal maths, offer and tracking; later months work down the funnel — content, conversion
assets, a second acquisition channel, then the sales process + first setter to handle the
volume, then optimise and expand the offer.

A template month has 4 week plans. Months with a 5th week get ``REVIEW_WEEK``.
Task ``sop`` values are ``resource_documents.resource_id`` slugs of platform SOPs.
"""
from __future__ import annotations

import uuid
from datetime import timedelta
from typing import Any, Dict, List

from sqlalchemy.orm import Session

from app.models.client_roadmap import (
    TASK_SOURCE_COACH,
    ClientRoadmap,
    ClientRoadmapMonth,
    ClientRoadmapTask,
    ClientRoadmapWeek,
)
from app.services.client_roadmap import build_weeks, ramp_month_goals

SWEEP_SCALING_FLOW = "sweep_scaling_flow_v1"


def _t(title: str, description: str, due: int, sop: str | None = None) -> Dict[str, Any]:
    """``due`` = days after the week's Monday (0 = Mon, 6 = Sun)."""
    return {"title": title, "description": description, "due": due, "sop": sop}


REVIEW_WEEK: Dict[str, Any] = {
    "focus": "Review the month: what moved the numbers, what didn't, and set up next month.",
    "pro_tip": "Bring your KPI sheet to the call — decisions come from numbers, not feelings.",
    "tasks": [
        _t("Review this month's KPIs", "Compare actuals with targets and name the biggest bottleneck.", 2, "understanding-the-business-model"),
        _t("Close out open tasks", "Finish or move anything still open from this month.", 4),
        _t("Prep next month with your coach", "Agree next month's focus and first-week tasks.", 6),
    ],
}

_MONTHS: List[Dict[str, Any]] = [
    {
        "phase_name": "Foundation",
        "focus": "Set the goal maths, nail the core offer and start tracking every day.",
        "intangible_goals": [
            "Offer and USP written down",
            "ICP doc finished",
            "Daily KPI logging habit in place",
            "Integrations connected (calendar, Stripe, Fathom)",
        ],
        "weeks": [
            {
                "focus": "Get set up and lock in the numbers: what you need each day to hit this month's goal.",
                "pro_tip": "Log your KPIs every day this week, even the zeros — they set your baseline.",
                "tasks": [
                    _t("Understand the business model", "Read the SOP before your next call.", 1, "understanding-the-business-model"),
                    _t("Connect your integrations", "Calendar, Stripe and Fathom so tracking runs itself.", 2, "5-critical-sales-automations"),
                    _t("Log KPIs daily", "Conversations, booked calls, shows, closes and cash every day.", 6, "sales-basics"),
                ],
            },
            {
                "focus": "Define exactly who you serve so every message speaks to them.",
                "pro_tip": "Use your best three past clients as the template for your ICP.",
                "tasks": [
                    _t("Define your ICP", "Fill in the ICP doc using the SOP.", 2, "defining-your-icp"),
                    _t("Run market research", "Interview 3–5 people who match your ICP.", 5, "market-research"),
                ],
            },
            {
                "focus": "Build an offer your ICP can't ignore, with clear tiers and pricing.",
                "pro_tip": "One core offer done well beats three half-built ones.",
                "tasks": [
                    _t("Build your offer", "Core offer, USP, and 3/6/12-month tiers.", 3, "building-an-offer-sop"),
                    _t("Map your fulfillment roadmap", "Intake to contract to delivery to re-sign.", 5, "fulfillment-systems"),
                ],
            },
            {
                "focus": "Find the bottleneck: compare your first weeks of data with the targets.",
                "pro_tip": "The lowest conversion rate in your funnel is where the next month starts.",
                "tasks": [
                    _t("Review your funnel rates", "Lead→book, show, qualified and close rates vs target.", 2, "understanding-the-business-model"),
                    _t("Learn the setting framework", "How conversations turn into booked calls.", 4, "setting-framework"),
                ],
            },
        ],
    },
    {
        "phase_name": "Demand",
        "focus": "Build a content engine that brings qualified conversations every day.",
        "intangible_goals": [
            "Content funnel mapped (ToF / MoF / BoF)",
            "Posting cadence of 1–2 pieces a day",
            "Profile and bio optimised for the ICP",
        ],
        "weeks": [
            {
                "focus": "Map your content funnel so every post has a job.",
                "pro_tip": "Aim for roughly 40% top, 40% middle and 20% bottom of funnel.",
                "tasks": [
                    _t("Map your content funnel", "Plan top, middle and bottom of funnel posts.", 2, "your-content-funnel"),
                    _t("Optimise your profile", "Bio, highlights and pinned posts speak to the ICP.", 4, "building-your-personal-branding"),
                ],
            },
            {
                "focus": "Generate hooks and concepts in batches so you never run dry.",
                "pro_tip": "Batch ideation once a week; never ideate on the day you post.",
                "tasks": [
                    _t("Batch 20 hooks and concepts", "Use the ideation SOP.", 2, "content-ideation-sop"),
                    _t("Learn short-form strategy", "What to post and how often.", 4, "short-form-content-strategy"),
                ],
            },
            {
                "focus": "Ship consistently: 1–2 pieces a day, every day.",
                "pro_tip": "Consistency beats production value at this stage.",
                "tasks": [
                    _t("Post daily", "Hit the posting cadence all week.", 6, "content-execution"),
                    _t("Start DM conversations from content", "Reply to every engaged follower.", 6, "setting-framework"),
                ],
            },
            {
                "focus": "Sharpen the message with stories and results.",
                "pro_tip": "Every result you post is proof for the next prospect.",
                "tasks": [
                    _t("Write 3 story-driven posts", "Use messaging and storytelling frameworks.", 3, "messaging-and-storytelling"),
                    _t("Post one client result", "Results-based content for bottom of funnel.", 5, "results-based-marketing"),
                ],
            },
        ],
    },
    {
        "phase_name": "Conversion",
        "focus": "Turn attention into booked, qualified calls with the right assets.",
        "intangible_goals": [
            "Post-booking VSL live",
            "Bottom-of-funnel story sequence running",
            "Booking form qualifies leads",
        ],
        "weeks": [
            {
                "focus": "Script and record your post-booking VSL.",
                "pro_tip": "A good VSL lifts show rate before you change anything else.",
                "tasks": [
                    _t("Script your VSL", "Follow the VSL SOP.", 2, "how-to-create-a-vsl"),
                    _t("Record and publish the VSL", "Send it to every booked call.", 5, "content-execution"),
                ],
            },
            {
                "focus": "Pre-sell before the call so prospects arrive ready.",
                "pro_tip": "Every touch between booking and the call should build belief.",
                "tasks": [
                    _t("Set up the pre-selling funnel", "Confirmation, VSL and reminders.", 3, "the-pre-selling-funnel"),
                    _t("Add qualification to your booking form", "Filter out poor-fit calls.", 5, "defining-your-icp"),
                ],
            },
            {
                "focus": "Run bottom-of-funnel story sequences that drive DMs.",
                "pro_tip": "Run a story sequence on days you need more conversations.",
                "tasks": [
                    _t("Build a BoF story sequence", "Problem, proof, call to action.", 3, "building-brand-associations"),
                    _t("Run the sequence twice", "Track conversations it creates.", 6, "messaging-and-storytelling"),
                ],
            },
            {
                "focus": "Automate the follow-up so no booked call slips.",
                "pro_tip": "No-shows are usually a follow-up problem, not a lead problem.",
                "tasks": [
                    _t("Set up the 5 critical sales automations", "Reminders, no-show follow-up and more.", 4, "5-critical-sales-automations"),
                    _t("Review show rate vs target", "Adjust reminders if it's below target.", 6, "the-pre-selling-funnel"),
                ],
            },
        ],
    },
    {
        "phase_name": "Scale",
        "focus": "Add volume: more conversations, more channels, more calls.",
        "intangible_goals": [
            "Second acquisition channel live",
            "Cost per booked call tracked weekly",
            "Testimonials and case studies collected",
        ],
        "weeks": [
            {
                "focus": "Pick your next acquisition channel.",
                "pro_tip": "Only add a channel once the current one is predictable.",
                "tasks": [
                    _t("Choose your next channel", "Paid VSL funnel, outbound, or YouTube.", 2, "understanding-the-business-model"),
                    _t("Set the channel budget and targets", "Leads, bookings and cost per call.", 4, "market-research"),
                ],
            },
            {
                "focus": "Launch the new channel.",
                "pro_tip": "Start small and read the numbers before scaling spend.",
                "tasks": [
                    _t("Launch the channel", "Go live with tracking in place.", 3, "how-to-create-a-vsl"),
                    _t("Collect 3 testimonials", "Ask your best current clients.", 6, "results-based-marketing"),
                ],
            },
            {
                "focus": "Run the new channel on numbers.",
                "pro_tip": "One weekly KPI review beats checking the numbers every hour.",
                "tasks": [
                    _t("Hold a weekly channel KPI review", "Leads, bookings and cost per call vs target.", 4, "your-content-funnel"),
                    _t("Write one case study", "Turn your best result into content.", 6, "results-based-marketing"),
                ],
            },
            {
                "focus": "Double down on what's working.",
                "pro_tip": "Cut the bottom 20% of effort and give it to the top 20%.",
                "tasks": [
                    _t("Review channel performance", "Keep, fix or cut.", 3, "short-form-content-strategy"),
                    _t("Increase volume on the best channel", "Raise output or spend in steps.", 6, "content-ideation-sop"),
                ],
            },
        ],
    },
    {
        "phase_name": "Sales & Team",
        "focus": "With volume coming in, tighten the sales process and hand setting to your first setter.",
        "intangible_goals": [
            "Sales process documented",
            "First setter hired",
            "Objection-handling script in use",
            "Weekly team KPI review in place",
        ],
        "weeks": [
            {
                "focus": "Make every call follow the same structure.",
                "pro_tip": "Record every call; review one a day.",
                "tasks": [
                    _t("Run the discovery framework on every call", "Use the discovery SOP.", 3, "discovery-audit-sop"),
                    _t("Refresh sales basics", "Read the SOP and note one change.", 5, "sales-basics"),
                ],
            },
            {
                "focus": "Pitch with confidence and handle objections before they come up.",
                "pro_tip": "Most objections are a gap you left earlier in the call.",
                "tasks": [
                    _t("Learn the pitching SOP", "Practise the pitch on two calls.", 3, "pitching-sop"),
                    _t("Build your objection script", "Top 5 objections and answers.", 5, "objection-handling-sop"),
                ],
            },
            {
                "focus": "Hire your first setter.",
                "pro_tip": "Hire for coachability; the framework does the rest.",
                "tasks": [
                    _t("Post the setter role", "Use the setting framework as the job spec.", 2, "setting-framework"),
                    _t("Interview and pick a setter", "Trial with real conversations.", 6, "discovery-audit-sop"),
                ],
            },
            {
                "focus": "Onboard the setter and set their daily KPIs.",
                "pro_tip": "Start your setter on one booked call a day as the bar.",
                "tasks": [
                    _t("Onboard your setter", "Scripts, tracking and daily check-in.", 2, "objection-handling-sop"),
                    _t("Set setter KPIs", "Conversations, pitches and bookings per day.", 4, "setting-framework"),
                    _t("Hold a weekly team KPI review", "Setter and closer numbers vs target.", 6, "sales-basics"),
                ],
            },
        ],
    },
    {
        "phase_name": "Optimise",
        "focus": "Hit the goal and set up the next stage: pricing, offer expansion and retention.",
        "intangible_goals": [
            "Price reviewed against close rate",
            "Continuation or second offer defined",
            "Next 6-month goal agreed",
        ],
        "weeks": [
            {
                "focus": "Review pricing against your close rate.",
                "pro_tip": "A close rate well above target usually means your price is too low.",
                "tasks": [
                    _t("Review your pricing", "Compare close rate and demand with your price.", 3, "sales-basics"),
                    _t("Test a price increase", "Apply it to new calls this week.", 6, "pitching-sop"),
                ],
            },
            {
                "focus": "Design a continuation or second offer.",
                "pro_tip": "The easiest sale is to a client who already got results.",
                "tasks": [
                    _t("Define your continuation offer", "What clients buy after the core program.", 3, "building-an-offer-sop"),
                    _t("Pitch it to two finishing clients", "Get real feedback.", 6, "pitching-sop"),
                ],
            },
            {
                "focus": "Tighten retention and fulfillment.",
                "pro_tip": "Retention is the cheapest growth you'll find.",
                "tasks": [
                    _t("Audit your fulfillment", "Where do clients get stuck or drop?", 3, "fulfillment-systems"),
                    _t("Fix one retention leak", "Ship one improvement this week.", 6, "5-critical-sales-automations"),
                ],
            },
            {
                "focus": "Lock in the result and plan the next 6 months.",
                "pro_tip": "Write down what got you here before you change it.",
                "tasks": [
                    _t("Document what worked", "Your playbook for the next stage.", 3, "building-your-personal-branding"),
                    _t("Set your next 6-month goal", "Agree it with your coach.", 6, "building-an-offer-sop"),
                ],
            },
        ],
    },
]

TEMPLATES: Dict[str, Dict[str, Any]] = {
    SWEEP_SCALING_FLOW: {"name": "Sweep Scaling Flow", "months": _MONTHS},
}


def template_month(template: Dict[str, Any], month_index: int) -> Dict[str, Any]:
    """Months beyond the template repeat its last month; shorter programs truncate."""
    months = template["months"]
    return months[min(month_index, len(months)) - 1]


def apply_template(
    db: Session,
    roadmap: ClientRoadmap,
    template_key: str = SWEEP_SCALING_FLOW,
    *,
    user_id=None,
) -> None:
    """Replace the roadmap's months, week content and coach tasks with the template.

    Client-created tasks are kept. Caller commits.
    """
    template = TEMPLATES.get(template_key)
    if template is None:
        raise ValueError(f"Unknown roadmap template: {template_key}")

    org_id = roadmap.org_id
    # Sessions run with autoflush off: write any queued rows first so the bulk deletes
    # below remove them instead of colliding with the template's rows.
    db.flush()
    db.query(ClientRoadmapMonth).filter(
        ClientRoadmapMonth.roadmap_id == roadmap.id, ClientRoadmapMonth.org_id == org_id
    ).delete(synchronize_session=False)
    db.query(ClientRoadmapWeek).filter(
        ClientRoadmapWeek.roadmap_id == roadmap.id, ClientRoadmapWeek.org_id == org_id
    ).delete(synchronize_session=False)
    db.query(ClientRoadmapTask).filter(
        ClientRoadmapTask.roadmap_id == roadmap.id,
        ClientRoadmapTask.org_id == org_id,
        ClientRoadmapTask.source == TASK_SOURCE_COACH,
    ).delete(synchronize_session=False)

    goals = ramp_month_goals(
        roadmap.baseline_monthly_revenue_cents or 0,
        roadmap.target_monthly_revenue_cents or 0,
        roadmap.duration_months,
    )
    for i in range(1, roadmap.duration_months + 1):
        tm = template_month(template, i)
        db.add(
            ClientRoadmapMonth(
                roadmap_id=roadmap.id,
                org_id=org_id,
                month_index=i,
                phase_name=tm["phase_name"],
                focus=tm["focus"],
                revenue_goal_cents=goals[i - 1],
                rate_overrides={},
                intangible_goals=[
                    {"id": uuid.uuid4().hex[:12], "text": text, "done": False} for text in tm["intangible_goals"]
                ],
            )
        )

    from app.services.client_roadmap_view import roadmap_span

    start, end, n = roadmap_span(db, roadmap)
    for wk in build_weeks(start, n, end):
        tm = template_month(template, wk["month_index"])
        n = wk["week_in_month"]
        plan = tm["weeks"][n - 1] if n <= len(tm["weeks"]) else REVIEW_WEEK
        db.add(
            ClientRoadmapWeek(
                roadmap_id=roadmap.id,
                org_id=org_id,
                week_start=wk["week_start"],
                focus=plan["focus"],
                pro_tip=plan["pro_tip"],
                coach_note="",
                client_note="",
                target_overrides={},
            )
        )
        for order, task in enumerate(plan["tasks"]):
            db.add(
                ClientRoadmapTask(
                    roadmap_id=roadmap.id,
                    org_id=org_id,
                    week_start=wk["week_start"],
                    title=task["title"],
                    description=task["description"],
                    due_date=wk["week_start"] + timedelta(days=task["due"]),
                    resource_doc_id=task["sop"],
                    sort_order=order,
                    source=TASK_SOURCE_COACH,
                    created_by_user_id=user_id,
                )
            )
    roadmap.template_key = template_key
