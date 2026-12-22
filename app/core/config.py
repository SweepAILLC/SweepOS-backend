from pydantic_settings import BaseSettings
from typing import Optional, List


def _parse_allowed_origins(v: str) -> List[str]:
    """Parse comma-separated origins string; strip whitespace; keep non-empty."""
    if not v or not v.strip():
        return []
    return [o.strip() for o in v.split(",") if o.strip()]


_DEFAULT_CORS_ORIGINS = [
    "http://localhost:3000",
    "http://localhost:3001",
    "http://localhost:3002",
    "http://localhost:3003",
    "http://127.0.0.1:3000",
    "http://127.0.0.1:3001",
    "http://127.0.0.1:3002",
    "http://127.0.0.1:3003",
    # VS Code / Cursor “Live Server” / Go Live default
    "http://localhost:5500",
    "http://127.0.0.1:5500",
    # Claude.ai custom connector OAuth (browser DCR / token exchange)
    "https://claude.ai",
    "https://www.claude.ai",
    # ChatGPT custom connector OAuth (browser DCR / token exchange)
    "https://chatgpt.com",
    "https://chat.openai.com",
]


class Settings(BaseSettings):
    # Database
    DATABASE_URL: str = "postgresql://postgres:postgres@db:5432/sweep"
    # SQLAlchemy pool (tune for concurrent users; defaults suit small/medium traffic)
    # Defaults sized so bursts (terminal + calendar + webhooks) are less likely to hit QueuePool timeout.
    DATABASE_POOL_SIZE: int = 15
    DATABASE_MAX_OVERFLOW: int = 30
    DATABASE_POOL_TIMEOUT: int = 30
    DATABASE_POOL_RECYCLE: int = 1800
    # Worker processes hold fewer connections so RQ_WORKER_COUNT * pool stays under Postgres max.
    WORKER_DATABASE_POOL_SIZE: int = 4
    WORKER_DATABASE_MAX_OVERFLOW: int = 6

    # Reverse proxy: set True when the API sits behind a load balancer that sets X-Forwarded-For
    TRUST_PROXY_HEADERS: bool = False

    # Optional Redis for shared rate limits across multiple workers / instances
    REDIS_URL: Optional[str] = None
    # When True with REDIS_URL, heavy jobs (Fathom follow-ups, bundle regen, etc.) use RQ
    # instead of FastAPI BackgroundTasks / in-process threads. Run `python -m app.worker`.
    USE_RQ_LONG_JOBS: bool = False
    # Extra RQ processes inside `python -m app.worker` (parent also runs one + dispatcher).
    RQ_WORKER_COUNT: int = 2
    # Starlette/anyio threadpool for sync FastAPI routes (50 concurrent browsers).
    API_THREADPOOL_SIZE: int = 64

    # Global API throttle (per client IP, sliding 60s window). 0 = disabled.
    # 50 concurrent users on one office NAT × ~40 req/min ≈ 2000. Too low looks like "network errors".
    GLOBAL_API_RATE_LIMIT_PER_MINUTE: int = 2400

    # Brute-force protection on POST /auth/login (per IP)
    LOGIN_RATE_LIMIT_MAX: int = 30
    LOGIN_RATE_LIMIT_WINDOW_SEC: int = 300
    
    # CORS: comma-separated extra origins for production (e.g. https://app.sweepai.site)
    # Default localhost origins are always included. Set this for Render/Vercel beta.
    ALLOWED_ORIGINS_EXTRA: str = ""
    
    def get_allowed_origins(self) -> List[str]:
        """Return CORS allowed origins: default localhost + ALLOWED_ORIGINS_EXTRA."""
        return _DEFAULT_CORS_ORIGINS + _parse_allowed_origins(self.ALLOWED_ORIGINS_EXTRA)
    
    # Auth
    SECRET_KEY: str = "supersecret_jwt_key_change_in_production"
    ACCESS_TOKEN_EXPIRE_MINUTES: int = 1440  # 24 hours; reduce logout frequency

    # Sentry (optional — leave blank to disable)
    SENTRY_DSN: Optional[str] = None
    SENTRY_TRACES_SAMPLE_RATE: float = 0.0
    SENTRY_SEND_DEFAULT_PII: bool = True
    ENVIRONMENT: str = "development"

    # Google OAuth (user sign-in / invite signup / account linking)
    GOOGLE_OAUTH_CLIENT_ID: Optional[str] = None
    GOOGLE_OAUTH_CLIENT_SECRET: Optional[str] = None
    # Must match Google Cloud Console authorized redirect URI exactly
    GOOGLE_OAUTH_REDIRECT_URI: Optional[str] = None  # e.g. http://localhost:8000/auth/google/callback
    # Aliases accepted from older .env naming (GOOGLE_CLIENT_ID / GOOGLE_CLIENT_SECRET)
    GOOGLE_CLIENT_ID: Optional[str] = None
    GOOGLE_CLIENT_SECRET: Optional[str] = None

    def resolved_google_oauth_client_id(self) -> Optional[str]:
        return (self.GOOGLE_OAUTH_CLIENT_ID or self.GOOGLE_CLIENT_ID or "").strip() or None

    def resolved_google_oauth_client_secret(self) -> Optional[str]:
        return (self.GOOGLE_OAUTH_CLIENT_SECRET or self.GOOGLE_CLIENT_SECRET or "").strip() or None

    def google_oauth_is_configured(self) -> bool:
        return bool(
            self.resolved_google_oauth_client_id()
            and self.resolved_google_oauth_client_secret()
            and (self.GOOGLE_OAUTH_REDIRECT_URI or "").strip()
        )

    # Claude MCP connector (SweepOS acts as OAuth AS + resource server)
    # Issuer is the public API origin (no trailing slash). Resource is the MCP URL Claude enters.
    MCP_ISSUER_URL: Optional[str] = None  # e.g. https://api.sweepai.site
    MCP_RESOURCE_URL: Optional[str] = None  # e.g. https://api.sweepai.site/mcp
    MCP_ACCESS_TOKEN_EXPIRE_MINUTES: int = 60
    MCP_REFRESH_TOKEN_EXPIRE_DAYS: int = 30
    MCP_SCOPES: str = "clients:read marketing:read terminal:read kpi:read instagram:read email:send"

    # Instagram Performance Intel (Composio API key is per-org via Integrations)
    INSTAGRAM_SYNC_INTERVAL_SEC: int = 86400  # orgs older than this are due for sync
    # How often the worker checks Instagram orgs (independent of interval). Each pass also
    # reads live stories and syncs an org at once when it has published a new post.
    INSTAGRAM_SYNC_CHECK_INTERVAL_SEC: int = 900
    # Messaging Matrix: the worker refreshes each org with matrix access and content once per
    # this many seconds (0 = off; refresh is then manual only). Unchanged content costs no LLM calls.
    MESSAGING_MATRIX_REFRESH_INTERVAL_SEC: int = 86400
    # At most this many orgs queued per hourly check, so a deploy (every org due at once)
    # doesn't flood the sweep_long queue Fathom jobs share. The rest go in later hours.
    MESSAGING_MATRIX_REFRESH_MAX_PER_CHECK: int = 10
    INSTAGRAM_MAX_POSTS_PER_SYNC: int = 100
    # Soft wall-clock budget per org so Composio round-trips cannot hang forever.
    INSTAGRAM_SYNC_BUDGET_SEC: int = 90
    # Cap insight refreshes for already-known posts (settling / recent).
    INSTAGRAM_INSIGHTS_REFRESH_LIMIT: int = 25
    # Manual Sync button cooldown per org (seconds).
    INSTAGRAM_MANUAL_SYNC_COOLDOWN_SEC: int = 900
    # Manual Sync sliding-window rate limit.
    INSTAGRAM_MANUAL_SYNC_MAX_PER_HOUR: int = 3
    # Cap on top-performing posts that get auto-transcribed (Whisper $) after each sync
    # AND passed into the content-ideation prompt (LLM tokens) — same number for both,
    # since "transcribe this many" and "ground ideation in this many" are the same cost
    # lever. Independent of PerformanceTab's own display count (always top 5, free to show).
    INSTAGRAM_TOP_POSTS_TRANSCRIBE_LIMIT: int = 5
    # MCP transcribe_instagram_post (on-demand Whisper): per-org cap on transcription attempts
    # per UTC day (counts every attempt, auto-sync ones included) and max posts per tool call.
    MCP_IG_TRANSCRIBE_DAILY_LIMIT: int = 10
    MCP_IG_TRANSCRIBE_MAX_PER_CALL: int = 2
    # MCP rate limits (app/mcp/limits.py), per connection (user + org) and per org, sliding
    # windows. AI clients call from shared egress IPs, so /mcp with a bearer token is keyed
    # on the token's user and org instead of the per-IP global throttle. 0 = disabled.
    MCP_REQUESTS_PER_MINUTE: int = 120
    MCP_ORG_REQUESTS_PER_MINUTE: int = 600
    # Write tools (anything not readOnlyHint) per connection.
    MCP_WRITES_PER_MINUTE: int = 10
    MCP_WRITES_PER_HOUR: int = 120

    # Shared Meta Business app id/secret (currently doubles as the Instagram
    # Login app too — see META_ADS_APP_ID below for the Ads-specific override).
    META_APP_ID: Optional[str] = None
    META_APP_SECRET: Optional[str] = None
    # Instagram DMs through the same Sweep Meta app (docs/integrations/INSTAGRAM_DM_SETUP.md).
    # Any string you choose; Meta echoes it on the webhook GET handshake.
    META_WEBHOOK_VERIFY_TOKEN: Optional[str] = None
    # Facebook Login for Business configuration for the Instagram inbox (App Dashboard ->
    # Facebook Login for Business -> Configurations, "Instagram API (Unified Login)").
    # This product rejects a login dialog without a config_id.
    META_IG_LOGIN_CONFIG_ID: Optional[str] = None
    META_GRAPH_API_VERSION: str = "v26.0"
    # Read once by POST /instagram-dm/bootstrap-from-env to seed the encrypted row; never in the request path.
    INSTAGRAM_ACCESS_TOKEN: Optional[str] = None
    # Self-imposed per-org ceiling on Graph calls, below Meta's own limits.
    INSTAGRAM_DM_GRAPH_RATE_LIMIT_PER_MINUTE: int = 30
    INSTAGRAM_DM_GRAPH_MAX_RETRIES: int = 2
    # Instagram Login (graph.instagram.com) has its own app id/secret; falls back to META_APP_ID/SECRET.
    INSTAGRAM_APP_ID: Optional[str] = None
    INSTAGRAM_APP_SECRET: Optional[str] = None

    # Meta Ads Performance Intel — direct Graph/Marketing API (no Composio).
    # Falls back to META_APP_ID/SECRET above if unset — same app for now;
    # split with its own values here once Ads gets a dedicated Meta app. See
    # docs/features/META_ADS_PERFORMANCE_PRD.md "Core constraint".
    META_ADS_APP_ID: Optional[str] = None
    META_ADS_APP_SECRET: Optional[str] = None
    META_ADS_API_VERSION: str = "v26.0"
    # Required because this app uses "Facebook Login for Business" (not classic
    # Facebook Login) — find under App Dashboard -> Facebook Login for Business
    # -> Configurations. Without it the OAuth dialog rejects redirect_uri even
    # when it's correctly whitelisted.
    META_ADS_LOGIN_CONFIG_ID: Optional[str] = None
    # Lead capture (leads_retrieval/pages_*) was removed — only performance +
    # create/manage ads scopes remain.
    META_ADS_OAUTH_SCOPES: str = "ads_management,ads_read,business_management"
    META_ADS_SYNC_INTERVAL_SEC: int = 86400  # orgs older than this are due for sync
    META_ADS_SYNC_CHECK_INTERVAL_SEC: int = 3600
    # Soft wall-clock budget per org so Graph API round-trips cannot hang forever.
    META_ADS_SYNC_BUDGET_SEC: int = 120
    # Always re-pull this many trailing days — Meta revises insights for up to
    # 28 days after the report date (attribution settling); a pure incremental
    # sync would silently miss those revisions.
    META_ADS_INSIGHTS_LOOKBACK_DAYS: int = 28
    # Manual Sync button cooldown per org (seconds).
    META_ADS_MANUAL_SYNC_COOLDOWN_SEC: int = 900
    # Manual Sync sliding-window rate limit.
    META_ADS_MANUAL_SYNC_MAX_PER_HOUR: int = 3

    # Stripe
    STRIPE_CLIENT_ID: Optional[str] = None
    STRIPE_SECRET_KEY: Optional[str] = None
    STRIPE_OAUTH_CLIENT_ID: Optional[str] = None
    STRIPE_REDIRECT_URI: str = "https://sweepai.site/api/oauth/stripe/callback"
    STRIPE_TEST_OAUTH_URL: Optional[str] = None  # For development: use test OAuth URL from External test tab
    STRIPE_WEBHOOK_SECRET: Optional[str] = None  # Webhook signing secret for signature verification
    # On deploy, ensure Stripe-connected orgs have a live per-org webhook at BACKEND_PUBLIC_URL.
    STRIPE_RECONCILE_WEBHOOKS_ON_STARTUP: bool = True
    # Worker safety-net: incremental Stripe (+ recent Treasury) catch-up when webhooks miss.
    STRIPE_CATCHUP_INTERVAL_SEC: int = 600
    # Worker safety-net: pull Cal.com/Calendly bookings + Whop payments so new-booking /
    # new-transaction notifications fire without anyone having the app open. 0 disables.
    CALENDAR_CATCHUP_INTERVAL_SEC: int = 300
    WHOP_CATCHUP_INTERVAL_SEC: int = 300
    # GHL lead reconcile pull per org without a live opt-in webhook (daily when one is live).
    GHL_LEAD_SYNC_INTERVAL_SEC: int = 900
    # Closeloop → KPI sync (app.services.closeloop_sync). The worker checks every
    # CHECK interval; an org is due once its last sync is older than SYNC interval.
    # A due run re-pulls the last few days, and the trailing 45 days once per FULL interval.
    CLOSELOOP_SYNC_CHECK_INTERVAL_SEC: int = 900
    CLOSELOOP_SYNC_INTERVAL_SEC: int = 3600
    CLOSELOOP_FULL_REFRESH_SEC: int = 21600
    # SWEEP Setter (white-labelled Closeloop partner API). Platform-level secrets, never per org.
    CLOSELOOP_PARTNER_API_KEY: Optional[str] = None
    CLOSELOOP_PARTNER_BASE_URL: str = "https://partners.closeloopdm.com/api/v1"
    # Signing secret of the Stripe webhook endpoint (on Sweep's own Stripe account) that
    # points at /webhooks/sweep-setter/stripe. Required: unsigned events are rejected.
    SWEEP_SETTER_STRIPE_WEBHOOK_SECRET: Optional[str] = None
    # Required before a checkout can provision. plink_... of the SWEEP Setter buy button.
    # Unset, or any other payment link: the event is ignored.
    SWEEP_SETTER_PAYMENT_LINK_ID: Optional[str] = None
    # Worker: pipeline follow-up expiry sweep (no_show → engaged, engaged → cold_lead). Also runs on boot.
    FOLLOW_UP_SWEEP_INTERVAL_SEC: int = 900
    
    # Brevo
    BREVO_CLIENT_ID: Optional[str] = None
    BREVO_CLIENT_SECRET: Optional[str] = None
    BREVO_REDIRECT_URI: str = "http://localhost:3003/oauth/brevo/callback"
    BREVO_LOGIN_URL: Optional[str] = None  # Optional custom login URL, defaults to standard Brevo auth URL
    BREVO_API_KEY: Optional[str] = None  # Global API key for onboarding emails (invitations); does not affect per-org Brevo OAuth/API
    # Default fixed window for batched funnel-lead digest emails (overridable per org).
    FUNNEL_LEAD_DIGEST_WINDOW_MINUTES: int = 15

    # Discord (per-org OAuth to install one shared bot into an org's own server,
    # plus a single bot token owned by this app used to actually send messages).
    DISCORD_CLIENT_ID: Optional[str] = None
    DISCORD_CLIENT_SECRET: Optional[str] = None
    DISCORD_BOT_TOKEN: Optional[str] = None  # From the Bot tab of your Discord application
    DISCORD_REDIRECT_URI: str = "http://localhost:3003/api/oauth/discord/callback"
    # Incoming webhook URL for Sweep ops (Kai/CSM) — VSL click alerts. Optional; no-op if unset.
    DISCORD_SWEEP_OPS_WEBHOOK: Optional[str] = None

    # Native fulfillment VSL delivery (consulting→DFY / DFY→retainer). Empty URL = safe no-op.
    VSL_FULFILLMENT_CONSULTING_TO_DFY_URL: Optional[str] = None
    VSL_FULFILLMENT_DFY_TO_RETAINER_URL: Optional[str] = None
    # Worker cadence for T-30/T-14 offboarding + MTD pacing + ROI milestone scans.
    VSL_FULFILLMENT_SWEEP_INTERVAL_SEC: int = 3600
    VSL_FULFILLMENT_COOLDOWN_DAYS: int = 30
    VSL_FULFILLMENT_PACING_MIN_USD: float = 5000.0
    VSL_FULFILLMENT_PACING_RATIO: float = 1.3
    VSL_FULFILLMENT_PACING_MIN_DAY: int = 10
    VSL_FULFILLMENT_ROI_CASH_USD: float = 10000.0
    VSL_FULFILLMENT_ROI_WIN_MIN_DAY: int = 45

    # Frontend
    FRONTEND_URL: str = "http://localhost:3003"  # Frontend URL for OAuth redirects

    # Backend public URL for webhook endpoints (required for per-org Stripe webhooks)
    # e.g. https://api.sweepai.site or http://localhost:8000 for local dev
    BACKEND_PUBLIC_URL: Optional[str] = None

    # Custom funnel webhooks (POST /webhooks/funnels/{token}); see app.services.funnel_webhooks.
    # Per-funnel ceiling; bursts above it get 429 + Retry-After so senders back off and retry.
    FUNNEL_WEBHOOK_RATE_LIMIT_PER_MINUTE: int = 600
    # False (default): web acks only; worker drainer threads process (~1s to the Client Board).
    # True: the web process upserts the lead right after the 202 (no worker needed, more web load).
    FUNNEL_WEBHOOK_INLINE_PROCESSING: bool = False
    # Drainer threads per worker process (SKIP LOCKED, so more threads/instances = more throughput).
    FUNNEL_WEBHOOK_DRAIN_THREADS: int = 2
    FUNNEL_WEBHOOK_MAX_BODY_BYTES: int = 262144
    # Done funnel-webhook inbox rows older than this are pruned by the worker (failed rows kept).
    FUNNEL_WEBHOOK_RETENTION_DAYS: int = 30
    # Rows per worker tick for the inbound webhook retry/drain loop (all providers).
    INBOUND_WEBHOOK_FLUSH_LIMIT: int = 50

    # Fathom (optional — omit for logic-only health score; sync/webhook no-op).
    # AI health score overlay is skipped until FATHOM_API_KEY is set; scoring stays logic-based.
    FATHOM_API_KEY: Optional[str] = None
    # Secret from Fathom webhook create response; if unset, signature verification is skipped
    FATHOM_WEBHOOK_SECRET: Optional[str] = None

    # Calendly + Cal.com booking webhooks (optional — when set, we verify
    # HMAC-SHA256 of the raw body against the provider's signature header before
    # firing the pre_sale_post_booking automation. Leaving these unset matches the
    # Fathom posture: warn-and-accept, fine for local dev, lock down in prod).
    CALENDLY_WEBHOOK_SECRET: Optional[str] = None
    CALCOM_WEBHOOK_SECRET: Optional[str] = None
    # GHL Workflow "Webhook" actions can't HMAC-sign the body, only send a static
    # custom header — the org pastes a shared secret into that header and Sweep
    # compares it directly. Per-org secret (oauth_tokens.webhook_secret) wins over
    # this env fallback; see app.services.ghl_client.resolve_ghl_webhook_secret.
    GHL_WEBHOOK_SECRET: Optional[str] = None
    # Brevo webhook config lets you set a static custom header (no built-in HMAC
    # signing) — the org pastes a shared secret into "X-Brevo-Signature" and Sweep
    # compares it directly. Per-org secret (oauth_tokens.webhook_secret) wins over
    # this env fallback; see app.api.email_ingestion._resolve_brevo_webhook_secret.
    BREVO_WEBHOOK_SECRET: Optional[str] = None
    CALENDAR_RECONCILE_WEBHOOKS_ON_STARTUP: bool = True
    # Optional Cal.com platform API key for **local dev testing only** (ENVIRONMENT=development).
    # Production uses OAuth tokens stored via Integrations.
    CALCOM_API_KEY: Optional[str] = None

    # LLM for Fathom sentiment + AI health score (optional — falls back to logic score)
    # Use Gemini: set GOOGLE_API_KEY (or LLM_API_KEY) and HEALTH_SCORE_LLM_MODEL e.g. gemini-2.0-flash
    # Or OpenAI: set OPENAI_API_KEY and model e.g. gpt-4o-mini
    LLM_API_KEY: Optional[str] = None
    GOOGLE_API_KEY: Optional[str] = None
    OPENAI_API_KEY: Optional[str] = None
    HEALTH_SCORE_LLM_MODEL: str = "gemini-2.0-flash"
    LLM_PROVIDER: str = "auto"  # auto | gemini | openai
    AI_HEALTH_SCORE_ENABLED: bool = True  # If False, never call LLM for health score (sentiment still uses LLM when Fathom ingests)

    # LLM cost & safety (per-org in-memory budget; tune for your traffic)
    LLM_BUDGET_ENABLED: bool = True
    LLM_MAX_CALLS_PER_MINUTE_PER_ORG: int = 45
    # Shared across web + worker when REDIS_URL is set. Caps provider + DB pressure.
    LLM_MAX_INFLIGHT: int = 6
    LLM_SLOT_WAIT_SEC: float = 45.0
    LLM_MAX_INPUT_CHARS_TOTAL: int = 48000  # Hard cap on system+user prompt size sent to providers

    # Jev (TypeSafe) decision model: typed Choice/Score/Noul questions, no text generation.
    # Own in-flight cap so judgments never take one of the LLM_MAX_INFLIGHT generation slots.
    # Per-feature modes are off | shadow | on; nothing calls Jev while every mode is off.
    JEV_API_KEY: Optional[str] = None
    JEV_BASE_URL: str = "https://api.typesafe.ai/v1"
    JEV_MODEL: str = "jev-1.13.0"  # pinned, not jev-latest, so answers stay reproducible
    JEV_TIMEOUT_SEC: float = 15.0
    JEV_MAX_RETRIES: int = 2  # on 429 / 529 / 5xx / network errors
    JEV_MAX_INFLIGHT: int = 8
    JEV_SLOT_WAIT_SEC: float = 20.0
    JEV_MAX_STATE_CHARS: int = 110000  # ~28k tokens; model limit is 32k state + longest question
    JEV_SENTIMENT_MODE: str = "off"
    JEV_CALL_INSIGHT_MODE: str = "off"
    JEV_TAG_ON: float = 0.7  # call insight: a Jev tag/signal is set at p >= this
    JEV_TAG_OFF: float = 0.3  # ... cleared below this; in between cleared and recorded as uncertain
    JEV_SUBSTANTIVE_MIN: float = 0.2  # below this the call is low-signal and the LLM is skipped
    JEV_CALL_LIBRARY_MODE: str = "off"
    JEV_PICKER_MODE: str = "off"
    JEV_LEAD_SCORE_MODE: str = "off"  # buying-intent read added to the pipeline lead score
    JEV_TESTIMONIAL_MODE: str = "off"  # Jev decides the testimonial chip (testimonial_jev.py)
    JEV_ACCOUNT_SIGNALS_MODE: str = "off"  # Jev decides upsell/referral chips (account_signal_jev.py)
    JEV_CONTENT_GROWTH_MODE: str = "off"  # Jev decides if an Instagram post drove growth (content_growth_jev.py)
    JEV_OBJECTIONS_MODE: str = "off"  # Jev category keys for sales call objection themes (objection_jev.py)
    JEV_SHADOW_SAMPLE_RATE: float = 1.0
    # Compliance gate (Jev PRD issue 1): no data goes to TypeSafe until the vendor and legal
    # checklist is signed off and this is set true. Applies to every JEV_*_MODE, shadow included.
    JEV_PROCESSING_APPROVED: bool = False
    JEV_ORG_OPT_OUT: str = ""  # comma-separated org ids that never send data to Jev
    JEV_SHADOW_RETENTION_DAYS: int = 90  # jev_shadow_results rows older than this are purged; 0 keeps

    # Fathom sentiment: skip LLM when combined input is too small (saves calls; default neutral locally)
    FATHOM_SENTIMENT_MIN_INPUT_CHARS: int = 80

    # GET /clients/{id}/health-score rate limits (sliding window, per user+org)
    HEALTH_SCORE_RATE_LIMIT_WINDOW_SEC: int = 300
    HEALTH_SCORE_RATE_LIMIT_MAX: int = 120  # logic-only path
    HEALTH_SCORE_AI_RATE_LIMIT_MAX: int = 25  # use_ai=true (more expensive)

    # Gap between /recordings/summary and /recordings/transcript (heavy rate limit)
    FATHOM_RECORDINGS_CALL_GAP_SEC: float = 2.5

    # Webhook path: recording often arrives before Fathom exposes full transcript/summary.
    # Re-pull API with backoff, then enqueue insight + library jobs (bounded; avoids noisy bulk rescans).
    FATHOM_WEBHOOK_ENRICH_MAX_ATTEMPTS: int = 8
    FATHOM_WEBHOOK_ENRICH_DELAY_SEC: int = 90
    # On deploy, ensure orgs with saved Fathom API keys have a webhook pointed at this backend.
    FATHOM_RECONCILE_WEBHOOKS_ON_STARTUP: bool = True
    # Local/tunnel escape hatch for Stripe webhook create/replace (mirrors ALLOW_FATHOM_WEBHOOK_REGISTER).
    # ALLOW_STRIPE_WEBHOOK_REGISTER is read from os.environ in stripe_webhook_onboard.

    # Call insights (LLM per matched Fathom recording; safeguards for cost)
    CALL_INSIGHT_MIN_INPUT_CHARS: int = 400
    CALL_INSIGHT_MIN_TRANSCRIPT_LINES: int = 3
    CALL_INSIGHT_CHECKIN_WINDOW_MINUTES: int = 105
    CALL_INSIGHT_COOLDOWN_HOURS: int = 24
    CALL_INSIGHT_ORG_MAX_PER_HOUR: int = 40
    CALL_INSIGHT_HEALTH_SCORE_DELTA_OVERRIDE: float = 15.0

    # Call Library LLM (sales coaching reports — separate tuning for speed/cost)
    CALL_LIBRARY_LLM_MODEL: Optional[str] = None  # defaults to HEALTH_SCORE_LLM_MODEL
    # DM copilot (Conversations inbox): the per-thread call wants a stronger model for voice
    # matching; the rare playbook build can run on the cheap default. Both default to
    # HEALTH_SCORE_LLM_MODEL and must name a model of the configured provider.
    DM_COPILOT_LLM_MODEL: Optional[str] = None
    DM_COPILOT_PLAYBOOK_MODEL: Optional[str] = None
    # Thread reads + "More like this" calls per org per rolling 24 h (0 = no cap).
    DM_COPILOT_MAX_CALLS_PER_DAY_PER_ORG: int = 800
    # DM sales signals: mine settled threads for questions, objections and stall points.
    # Off until the privacy policy names LLM processing of DM text (see the DM sales signals PRD).
    DM_SIGNALS_ENABLED: bool = False
    # Threads mined per org per rolling 24 h. 0 stops mining (it is never "no cap").
    DM_SIGNALS_MAX_THREADS_PER_DAY_PER_ORG: int = 300
    # All orgs together per hour, shared fairly, so one big inbox cannot starve the rest.
    # 0 stops mining (it is never "no cap").
    DM_SIGNALS_MAX_THREADS_PER_HOUR: int = 120
    # A thread is mined once no message has arrived for this long.
    DM_SIGNALS_SETTLE_HOURS: int = 6
    DM_SIGNALS_LOOKBACK_DAYS: int = 120
    DM_SIGNALS_LLM_MODEL: Optional[str] = None  # defaults to DM_COPILOT_PLAYBOOK_MODEL, then HEALTH_SCORE_LLM_MODEL
    # Stalled: we sent the last message and the lead has not replied for this long.
    DM_STALL_HOURS: int = 24
    # Raised for schema v2 (combined narrative+score sections, intentionality/emotional
    # critique, weaknesses root-cause) — deeper analysis needs more transcript in and
    # more room to write out, vs. the old compact per-dimension mini-verdicts.
    # 30k covers the whole stored transcript (Fathom ingest keeps 24k), so questions and
    # objections late in a call reach the audit. About 7.5k input tokens at most.
    CALL_LIBRARY_MAX_TRANSCRIPT_CHARS: int = 30000
    CALL_LIBRARY_MAX_SUMMARY_CHARS: int = 6000
    CALL_LIBRARY_LLM_TIMEOUT_SEC: float = 120.0
    CALL_LIBRARY_MAX_OUTPUT_TOKENS: int = 3500
    CALL_LIBRARY_MAX_INPUT_CHARS_TOTAL: int = 64000  # room for org SOPs + 6k summary + 30k transcript
    CALL_LIBRARY_MIN_USER_INPUT_CHARS: int = 10000
    CALL_LIBRARY_MAX_ANALYSIS_ATTEMPTS: int = 3  # permanent failure after this many LLM misses
    CALL_LIBRARY_STAGGER_SEC: float = 1.5  # gap between queued library jobs (≈40/min)
    CALL_LIBRARY_STUCK_PENDING_MINUTES: int = 15  # only requeue pending older than this
    CALL_LIBRARY_READY_PENDING_SEC: int = 45
    CALL_LIBRARY_STUCK_REQUEUE_BATCH: int = 25
    CALL_LIBRARY_BUDGET_RETRY_SEC: float = 65.0
    # Reports per RQ batch job; additional batches are chained with delays.
    CALL_LIBRARY_MAX_BATCH_SIZE: int = 8
    CALL_LIBRARY_MAX_REQUEUE_PER_REFRESH: int = 10
    # Worker-only: how often to scan for stuck pending library rows (seconds).
    CALL_LIBRARY_WORKER_DRAIN_INTERVAL_SEC: int = 180
    # When sweep_long is flooded by Fathom sync, process this many reports inline per drain.
    CALL_LIBRARY_INLINE_BATCH_SIZE: int = 4
    # GET /call-library auto-drain disabled by default (polling + drain caused requeue loops).
    CALL_LIBRARY_AUTO_DRAIN_ON_READ: bool = False
    # Skip runtime ALTER TABLE in prod when migrations are managed separately.
    DISABLE_RUNTIME_SCHEMA_ENSURE: bool = False

    # Org sales content themes (objections / patterns must recur across clients before content use)
    ORG_SALES_THEME_MIN_DISTINCT_CLIENTS: int = 3
    ORG_SALES_THEME_MIN_OCCURRENCES: int = 3
    ORG_SALES_THEME_LOOKBACK_DAYS: int = 120
    ORG_SALES_THEME_MAX_CONTRIBUTING_CLIENTS: int = 500
    ORG_SALES_THEME_MAX_SAMPLE_QUOTES: int = 8
    
    # Admin
    SUDO_ADMIN_EMAIL: str = "admin@sweepos.local"
    SUDO_ADMIN_PASSWORD: str = "changeme"
    
    # Encryption
    ENCRYPTION_KEY: Optional[str] = None
    
    class Config:
        # Prefer repo-root .env when running uvicorn from backend/; also allow backend/.env
        env_file = (".env", "../.env")
        env_file_encoding = "utf-8"
        case_sensitive = True
        extra = "ignore"
        # Pydantic will read from environment variables first (set by Docker Compose),
        # then fall back to .env file if not found in environment


settings = Settings()

