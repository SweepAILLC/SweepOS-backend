from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Query, status, Request, Body
from sqlalchemy.orm import Session
from sqlalchemy import func, case, and_, exists, or_
from app.db.session import get_db
from app.schemas.integration import (
    BrevoStatus, CalComStatus, CalComBooking, CalComEventType,
    CalComBookingsResponse, CalComEventTypesResponse,
    CalendlyStatus, CalendlyScheduledEvent, CalendlyEventType,
    CalendlyScheduledEventsResponse, CalendlyEventTypesResponse,
    CalendarNotificationsSummary, CalendarUpcomingAppointment
)
from app.schemas.brevo import (
    BrevoContactCreate, BrevoContactUpdate, BrevoContactResponse, BrevoContactList,
    BrevoListCreate, BrevoListResponse, BrevoListList,
    BrevoMoveContactsRequest, BrevoAddContactsToListRequest, BrevoRemoveContactsFromListRequest, BrevoBulkDeleteContactsRequest, BrevoCreateClientsFromContactsRequest, BrevoListContactsRequest,
    BrevoSendEmailRequest, BrevoSendEmailResponse, BrevoEmailRecipient,
    BrevoAnalyticsResponse, BrevoAccountStatistics, BrevoTransactionalStatistics, BrevoCampaignStatistics
)
from app.models.client import Client, LifecycleState, find_client_by_email
from app.models.calendar_booking_sales import CalendarBookingSales, EventTypeSalesCall
from app.models.client_checkin import ClientCheckIn
from app.models.stripe_payment import StripePayment
from app.api.deps import get_current_user, require_admin_or_owner
from app.models.user import User
from app.models.oauth_token import OAuthToken, OAuthProvider
from app.core.encryption import decrypt_token
from app.core.config import settings
from datetime import datetime, timedelta, timezone
from typing import Optional, List, Tuple, Dict, Any
import json
import logging
import uuid
import httpx
from sqlalchemy.exc import SQLAlchemyError

logger = logging.getLogger(__name__)

router = APIRouter()


def _proxy_upstream_status(upstream_status: int) -> int:
    """Map third-party 401/403 to 502 so the frontend does not treat them as session expiry."""
    if upstream_status in (401, 403):
        return status.HTTP_502_BAD_GATEWAY
    return upstream_status


def get_calendar_booking_sales_metadata(
    db: Session,
    org_id: uuid.UUID,
    provider: str,
    booking_keys: List[Tuple[str, str]],
) -> Dict[str, Dict[str, Any]]:
    """
    For each (event_id, event_type_id), return is_sales_call and sale_closed.
    booking_keys: list of (event_id, event_type_identifier).
    Returns empty dict if tables don't exist (migration 029 not applied).
    """
    if not booking_keys:
        return {}
    try:
        event_ids = [k[0] for k in booking_keys]
        # Per-booking metadata
        rows = db.query(CalendarBookingSales).filter(
            CalendarBookingSales.org_id == org_id,
            CalendarBookingSales.provider == provider,
            CalendarBookingSales.event_id.in_(event_ids),
        ).all()
        by_event = {r.event_id: {"is_sales_call": r.is_sales_call, "sale_closed": r.sale_closed} for r in rows}
        # Event types marked as sales call
        type_ids = list({k[1] for k in booking_keys if k[1]})
        sales_event_types = set()
        if type_ids:
            type_rows = db.query(EventTypeSalesCall.event_type_id).filter(
                EventTypeSalesCall.org_id == org_id,
                EventTypeSalesCall.provider == provider,
                EventTypeSalesCall.event_type_id.in_(type_ids),
            ).all()
            sales_event_types = {r[0] for r in type_rows}
        result = {}
        for event_id, event_type_id in booking_keys:
            if event_id in by_event:
                result[event_id] = by_event[event_id]
            elif event_type_id and event_type_id in sales_event_types:
                result[event_id] = {"is_sales_call": True, "sale_closed": None}
            else:
                result[event_id] = {"is_sales_call": False, "sale_closed": None}
        return result
    except Exception as e:
        # Tables calendar_booking_sales / event_type_sales_calls may not exist yet (migration 029)
        print(f"[CALENDAR SALES] Could not load sales metadata: {e}")
        return {}


def get_brevo_auth_headers(
    db: Session,
    org_id: uuid.UUID,
    user_id: uuid.UUID
) -> dict:
    """
    Helper function to get Brevo authentication headers.
    Returns headers dict with appropriate auth (API key or OAuth token).
    """
    import uuid
    
    brevo_token = db.query(OAuthToken).filter(
        OAuthToken.provider == OAuthProvider.BREVO,
        OAuthToken.org_id == org_id
    ).first()
    
    if not brevo_token:
        raise HTTPException(
            status_code=401,
            detail="Brevo not connected. Please connect your Brevo account first."
        )
    
    # Check if token is expired (only for OAuth tokens, not API keys)
    is_expired = brevo_token.expires_at and brevo_token.expires_at < datetime.utcnow()
    if is_expired:
        raise HTTPException(
            status_code=401,
            detail="Brevo token has expired. Please reconnect your account."
        )
    
    # Decrypt the access token
    access_token = decrypt_token(
        brevo_token.access_token,
        audit_context={
            "db": db,
            "org_id": org_id,
            "user_id": user_id,
            "resource_type": "brevo_token",
            "resource_id": str(brevo_token.id)
        }
    )
    
    # Determine authentication method
    is_api_key = brevo_token.scope == "api_key"
    
    headers = {
        "accept": "application/json",
        "content-type": "application/json"
    }
    
    if is_api_key:
        headers["api-key"] = access_token
    else:
        headers["Authorization"] = f"Bearer {access_token}"
    
    return headers


# NOTE: Stripe summary endpoint has been moved to backend/app/api/stripe.py
# This endpoint is kept for backward compatibility but should not be used
# The new endpoint at /integrations/stripe/summary uses real database data from webhooks


# Status endpoints verify the stored credential against the provider's API. Terminal
# loads several of them at once, so the verified result is kept per (org, token) for a
# short time: OK results 5 min, errors 1 min. The key includes the stored (encrypted)
# token, so reconnecting or rotating a key misses the cache immediately. A 401 that
# deletes the token row is never cached.
import hashlib as _hashlib
import threading as _threading
import time as _time

_STATUS_TTL_OK = 300.0
_STATUS_TTL_ERR = 60.0
_STATUS_HTTP_TIMEOUT = httpx.Timeout(6.0, connect=3.0)
_status_cache: Dict[tuple, Tuple[float, Any]] = {}
_status_cache_lock = _threading.Lock()


def _status_cache_key(provider: str, org_id: Any, token: Any) -> tuple:
    raw = str(getattr(token, "access_token", "") or "").encode()
    return (provider, str(org_id), str(getattr(token, "id", "")), _hashlib.sha256(raw).hexdigest()[:16])


def _status_cache_get(key: tuple) -> Any:
    with _status_cache_lock:
        hit = _status_cache.get(key)
        if hit and hit[0] > _time.monotonic():
            return hit[1]
        _status_cache.pop(key, None)
    return None


def _status_cache_put(key: tuple, value: Any, ttl: float) -> Any:
    with _status_cache_lock:
        _status_cache[key] = (_time.monotonic() + ttl, value)
    return value


@router.get("/brevo/status", response_model=BrevoStatus)
def get_brevo_status(
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """
    Get Brevo connection status and account information.
    Fetches real account data from Brevo API if connected.
    """
    # Get selected org_id from user object (set by get_current_user)
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    
    brevo_token = db.query(OAuthToken).filter(
        OAuthToken.provider == OAuthProvider.BREVO,
        OAuthToken.org_id == org_id
    ).first()
    
    if not brevo_token:
        return BrevoStatus(
            connected=False,
            message="Brevo not connected. Click 'Install Brevo' to connect."
        )
    
    # Check if token is expired (only for OAuth tokens, not API keys)
    is_expired = brevo_token.expires_at and brevo_token.expires_at < datetime.utcnow()
    if is_expired:
        return BrevoStatus(
            connected=False,
            message="Brevo token has expired. Please reconnect your account."
        )
    
    cache_key = _status_cache_key("brevo", org_id, brevo_token)
    cached = _status_cache_get(cache_key)
    if cached is not None:
        return cached

    # Fetch real account info from Brevo API
    try:
        # Decrypt the access token (could be OAuth token or API key)
        access_token = decrypt_token(
            brevo_token.access_token,
            audit_context={
                "db": db,
                "org_id": org_id,
                "user_id": current_user.id,
                "resource_type": "brevo_token",
                "resource_id": str(brevo_token.id)
            }
        )
        
        # Determine authentication method: API key uses 'api-key' header, OAuth uses 'Authorization: Bearer'
        is_api_key = brevo_token.scope == "api_key"
        
        # Call Brevo API to get account information
        # According to Brevo docs: GET https://api.brevo.com/v3/account
        # API keys use 'api-key' header, OAuth tokens use 'Authorization: Bearer'
        headers = {
            "accept": "application/json"
        }
        
        if is_api_key:
            # API key authentication
            headers["api-key"] = access_token
        else:
            # OAuth token authentication
            headers["Authorization"] = f"Bearer {access_token}"
        
        # End the DB transaction before the network call so no pooled connection or
        # row lock is held while Brevo answers.
        db.commit()
        response = httpx.get(
            "https://api.brevo.com/v3/account",
            headers=headers,
            timeout=_STATUS_HTTP_TIMEOUT,
        )
        
        if response.status_code == 200:
            account_data = response.json()
            account_email = account_data.get("email")
            account_name = account_data.get("firstName") or account_data.get("companyName")
            if account_name and account_data.get("lastName"):
                account_name = f"{account_name} {account_data.get('lastName')}"
            
            return _status_cache_put(cache_key, BrevoStatus(
                connected=True,
                account_email=account_email,
                account_name=account_name or "Connected Account",
                message="Brevo is connected and ready to use."
            ), _STATUS_TTL_OK)
        elif response.status_code == 401:
            # Token is invalid or expired
            return _status_cache_put(cache_key, BrevoStatus(
                connected=False,
                message="Brevo token is invalid. Please reconnect your account."
            ), _STATUS_TTL_ERR)
        else:
            # API error but token exists
            return _status_cache_put(cache_key, BrevoStatus(
                connected=True,
                message=f"Brevo is connected but unable to fetch account details (API error: {response.status_code})."
            ), _STATUS_TTL_ERR)
            
    except httpx.HTTPError as e:
        # Network error - token exists but can't verify
        return _status_cache_put(cache_key, BrevoStatus(
            connected=True,
            message="Brevo is connected but unable to verify account details (network error)."
        ), _STATUS_TTL_ERR)
    except Exception as e:
        # Other error - return basic status
        print(f"[BREVO] Error fetching account info: {str(e)}")
        return BrevoStatus(
            connected=True,
            message="Brevo is connected and ready to use."
        )


# Test route to verify routing works - can be removed later
@router.get("/calcom/test-route")
def test_calcom_route():
    return {"message": "Cal.com routes are working", "route": "/integrations/calcom/test-route"}


def _delete_calendar_oauth_token_row(db: Session, token_id: Any, log_prefix: str, reason: str) -> None:
    """Drop a token row so GET status and POST connect-* agree (no 'ghost' Cal.com blocking Calendly)."""
    from sqlalchemy import text
    try:
        db.execute(text("DELETE FROM oauth_tokens WHERE id = :id"), {"id": token_id})
        db.commit()
        print(f"{log_prefix} Deleted oauth_tokens.id={token_id} ({reason})")
    except Exception as e:
        db.rollback()
        print(f"{log_prefix} Failed to delete stale token {token_id}: {e}")


@router.get("/calcom/status", response_model=CalComStatus)
def get_calcom_status(
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """
    Get Cal.com connection status and account information.
    Fetches real account data from Cal.com API if connected.
    """
    # Get selected org_id from user object (set by get_current_user)
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    
    try:
        # Use raw SQL to bypass SQLAlchemy's enum name conversion
        # SQLAlchemy converts enum values to names (CALCOM) but database has lowercase (calcom)
        # Don't load the OAuthToken object - it will trigger enum validation
        from sqlalchemy import text
        result = db.execute(
            text("""
                SELECT id, access_token, expires_at FROM oauth_tokens 
                WHERE provider = CAST('calcom' AS oauthprovider)
                AND org_id = :org_id 
                LIMIT 1
            """),
            {"org_id": org_id}
        ).first()
        
        # Create a minimal object-like structure without loading the full OAuthToken
        # This avoids SQLAlchemy enum validation
        calcom_token = None
        if result:
            # Create a simple object with just the fields we need
            class TokenProxy:
                def __init__(self, token_id, access_token, expires_at):
                    self.id = token_id
                    self.access_token = access_token
                    self.expires_at = expires_at
            calcom_token = TokenProxy(result[0], result[1], result[2])
    except Exception as db_error:
        # Catch database errors (e.g., enum mismatch)
        error_msg = str(db_error)
        print(f"[CALCOM STATUS] Database query error: {error_msg}")
        import traceback
        traceback.print_exc()
        # Return a safe response instead of raising
        return CalComStatus(
            connected=False,
            message=f"Database error checking Cal.com status. Please ensure migration 013 has been applied and backend has been restarted. Error: {error_msg[:100]}"
        )
    
    if not calcom_token:
        return CalComStatus(
            connected=False,
            message="Cal.com not connected. Click 'Connect Cal.com' to connect."
        )
    
    # Check if token is expired (only for OAuth tokens, not API keys)
    is_expired = calcom_token.expires_at and calcom_token.expires_at < datetime.utcnow()
    if is_expired:
        _delete_calendar_oauth_token_row(
            db, calcom_token.id, "[CALCOM STATUS]", "expired OAuth token",
        )
        return CalComStatus(
            connected=False,
            message="Cal.com token has expired. Please reconnect your account."
        )
    
    cache_key = _status_cache_key("calcom", org_id, calcom_token)
    cached = _status_cache_get(cache_key)
    if cached is not None:
        return cached

    # Fetch real account info from Cal.com API
    try:
        # Decrypt the access token (could be OAuth token or API key)
        try:
            access_token = decrypt_token(
                calcom_token.access_token,
                audit_context={
                    "db": db,
                    "org_id": org_id,
                    "user_id": current_user.id,
                    "resource_type": "calcom_token",
                    "resource_id": str(calcom_token.id)
                }
            )
        except Exception as dec_err:
            print(f"[CALCOM STATUS] decrypt failed: {dec_err}")
            _delete_calendar_oauth_token_row(
                db, calcom_token.id, "[CALCOM STATUS]", "stored token could not be decrypted",
            )
            return CalComStatus(
                connected=False,
                message="Cal.com connection data was invalid and was cleared. Connect Cal.com again or use Calendly.",
            )

        # Call Cal.com API v2 to get user info
        # According to Cal.com API v2 docs: https://cal.com/docs/api-reference/v2/introduction
        # Authentication: Authorization: Bearer {API_KEY}
        # Endpoint: GET /me (under v2)
        # End the DB transaction before the network call (no connection held while
        # Cal.com answers); a 401 below opens a fresh one to delete the row.
        db.commit()
        response = httpx.get(
            "https://api.cal.com/v2/me",
            headers={
                "Authorization": f"Bearer {access_token}",
                "Content-Type": "application/json"
            },
            timeout=_STATUS_HTTP_TIMEOUT,
        )
        
        if response.status_code == 200:
            account_data = response.json()
            # Cal.com v2 API returns user data in different structure
            # Check for email and name in various possible locations
            account_email = account_data.get("email") or account_data.get("username")
            account_name = account_data.get("name") or account_data.get("username")
            
            return _status_cache_put(cache_key, CalComStatus(
                connected=True,
                account_email=account_email,
                account_name=account_name,
                message="Cal.com connected successfully."
            ), _STATUS_TTL_OK)
        elif response.status_code == 401:
            # Invalid / revoked credential — remove row or UI shows "not connected" but Calendly connect still blocks
            _delete_calendar_oauth_token_row(
                db, calcom_token.id, "[CALCOM STATUS]", "Cal.com API returned 401",
            )
            return CalComStatus(
                connected=False,
                message="Cal.com API key is invalid or was revoked. Connect again, or use Calendly below."
            )
        else:
            # Transient or unexpected API error — token is stored for this org; keep UI "connected"
            error_text = response.text[:200] if response.text else "Unknown error"
            print(f"[CALCOM STATUS] API error {response.status_code}: {error_text}")
            return _status_cache_put(cache_key, CalComStatus(
                connected=True,
                message=(
                    f"Cal.com is connected, but account details could not be refreshed right now "
                    f"(HTTP {response.status_code}). Try again later."
                ),
            ), _STATUS_TTL_ERR)
            
    except httpx.HTTPError as e:
        # Network error - token exists but can't verify
        print(f"[CALCOM STATUS] Network error: {str(e)}")
        return _status_cache_put(cache_key, CalComStatus(
            connected=True,  # Token exists, so consider it connected
            message="Cal.com is connected but unable to verify account details (network error)."
        ), _STATUS_TTL_ERR)
    except Exception as e:
        # Other error - return basic status
        print(f"[CALCOM STATUS] Error fetching account info: {str(e)}")
        import traceback
        traceback.print_exc()
        return CalComStatus(
            connected=True,  # Token exists, so consider it connected
            message="Cal.com is connected and ready to use."
        )


@router.post("/calcom/webhook/setup")
def setup_calcom_webhook(
    force: bool = Query(True),
    scope: str = Query("auto", pattern="^(auto|teams|organization)$"),
    db: Session = Depends(get_db),
    current_user: User = Depends(require_admin_or_owner),
):
    """Register or repair the live Cal.com booking webhook for this org.

    Also registers team-event webhooks. ``scope`` picks the Cal.com plan shape:
    ``auto`` detects it, ``teams`` registers one webhook per team event type,
    ``organization`` registers a single org-level webhook.
    """
    org_id = getattr(current_user, "selected_org_id", current_user.org_id)
    from app.services.calendar_webhook_onboard import ensure_calendar_webhook_for_org

    result = ensure_calendar_webhook_for_org(org_id, "calcom", db=db, force=force, calcom_scope=scope)
    if not result.get("success"):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=result.get("error") or "Cal.com webhook registration failed",
        )
    return result


def get_calcom_auth_headers(
    db: Session,
    org_id: uuid.UUID,
    user_id: uuid.UUID,
    api_version: str = "2026-05-01"  # Bookings list cursor pagination (Cal.com docs)
) -> dict:
    """Bearer headers for Cal.com v2 (org Integrations token, else dev CALCOM_API_KEY fallback)."""
    from app.services.calcom_auth import get_calcom_access_token

    access_token = get_calcom_access_token(db, org_id, user_id)
    headers = {
        "Authorization": f"Bearer {access_token}",
        "Content-Type": "application/json",
        "cal-api-version": api_version,
    }
    print(f"[CALCOM AUTH] Headers prepared with API version: {api_version}")
    return headers


# IMPORTANT: Using singular "booking" to avoid route conflicts with plural "bookings"
# This route MUST be defined before /calcom/bookings to ensure proper matching
# Cal.com API v2: GET /v2/bookings/{bookingUid} (bookingUid is string UUID, not numeric id)
# Docs: cal-api-version header 2026-02-25 for Get a booking
@router.get("/calcom/booking/{booking_uid:path}")
def get_calcom_booking_details(
    booking_uid: str,
    request: Request,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """
    Get detailed information for a specific Cal.com booking by UID, including form responses.
    Uses Cal.com API GET /v2/bookings/{bookingUid} with cal-api-version: 2026-02-25.
    Fetches full booking (including bookingFieldsResponses) and routing form responses.
    """
    print(f"[CALCOM BOOKING DETAILS] ===== ENDPOINT CALLED =====")
    print(f"[CALCOM BOOKING DETAILS] booking_uid: {booking_uid}")
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    # API version required by Cal.com for Get a booking (2026-02-25)
    headers = get_calcom_auth_headers(db, org_id, current_user.id, api_version="2026-02-25")

    try:
        response = httpx.get(
            f"https://api.cal.com/v2/bookings/{booking_uid}",
            headers=headers,
            timeout=30.0
        )
        
        print(f"[CALCOM BOOKING DETAILS] Cal.com API response status: {response.status_code}")
        
        if response.status_code == 200:
            api_response = response.json()
            print(f"[CALCOM BOOKING DETAILS] API response keys: {list(api_response.keys())}")
            
            if api_response.get("status") != "success":
                error_msg = api_response.get("message", "Cal.com API returned error status")
                print(f"[CALCOM BOOKING DETAILS] API error: {error_msg}")
                raise HTTPException(
                    status_code=500,
                    detail=f"Cal.com API error: {error_msg}"
                )
            
            raw_data = api_response.get("data")
            # API can return a single booking object or an array (recurring)
            if isinstance(raw_data, list):
                booking_data = raw_data[0] if raw_data else {}
            elif isinstance(raw_data, dict):
                booking_data = raw_data
            else:
                booking_data = {}
            if not booking_data:
                print(f"[CALCOM BOOKING DETAILS] WARNING: No booking data in response")
                raise HTTPException(
                    status_code=404,
                    detail="Booking not found or no data returned"
                )
            print(f"[CALCOM BOOKING DETAILS] Booking data keys: {list(booking_data.keys())}")
            booking_uid = booking_data.get("uid")
            booking_email = None
            
            # Extract email from attendees
            attendees = booking_data.get("attendees", [])
            if attendees and len(attendees) > 0:
                booking_email = attendees[0].get("email")
            
            print(f"[CALCOM BOOKING DETAILS] Booking UID: {booking_uid}, Email: {booking_email}")
            
            # Fetch routing form responses if booking UID is available
            # Also try matching by email as fallback
            routing_form_responses = []
            if booking_uid or booking_email:
                try:
                    # First, get the user's organization info to get orgId
                    # Cal.com API: GET /me to get organization info
                    user_response = httpx.get(
                        "https://api.cal.com/v2/me",
                        headers=headers,
                        timeout=10.0
                    )
                    
                    if user_response.status_code == 200:
                        user_data = user_response.json()
                        if user_data.get("status") == "success":
                            user_info = user_data.get("data", {})
                            # Get organization ID - might be in different places
                            org_id = user_info.get("organizationId") or user_info.get("orgId") or user_info.get("organization", {}).get("id")
                            
                            if org_id:
                                print(f"[CALCOM BOOKING DETAILS] Found org ID: {org_id}, fetching routing form responses...")
                                
                                # Get all routing forms for the organization
                                # Cal.com API: GET /v2/organizations/{orgId}/routing-forms
                                routing_forms_response = httpx.get(
                                    f"https://api.cal.com/v2/organizations/{org_id}/routing-forms",
                                    headers=headers,
                                    timeout=10.0
                                )
                                
                                if routing_forms_response.status_code == 200:
                                    routing_forms_data = routing_forms_response.json()
                                    if routing_forms_data.get("status") == "success":
                                        routing_forms = routing_forms_data.get("data", [])
                                        
                                        # For each routing form, get responses filtered by booking UID or email
                                        for routing_form in routing_forms:
                                            routing_form_id = routing_form.get("id")
                                            if routing_form_id:
                                                try:
                                                    # Build query params - try UID first, then email
                                                    query_params = {}
                                                    if booking_uid:
                                                        query_params["routedToBookingUid"] = booking_uid
                                                    
                                                    form_responses_response = httpx.get(
                                                        f"https://api.cal.com/v2/organizations/{org_id}/routing-forms/{routing_form_id}/responses",
                                                        headers=headers,
                                                        params=query_params,
                                                        timeout=10.0
                                                    )
                                                    
                                                    if form_responses_response.status_code == 200:
                                                        form_responses_data = form_responses_response.json()
                                                        if form_responses_data.get("status") == "success":
                                                            # Cal.com API returns data in different structures
                                                            # Try both possible structures
                                                            data_obj = form_responses_data.get("data", {})
                                                            if isinstance(data_obj, list):
                                                                responses = data_obj
                                                            elif isinstance(data_obj, dict):
                                                                # Could be {"data": [...]} or direct array
                                                                responses = data_obj.get("data", []) if "data" in data_obj else []
                                                            else:
                                                                responses = []
                                                            
                                                            # Filter responses to only include those matching this booking UID or email
                                                            matching_responses = []
                                                            for r in responses:
                                                                # Match by booking UID (primary)
                                                                if booking_uid and r.get("routedToBookingUid") == booking_uid:
                                                                    matching_responses.append(r)
                                                                # Fallback: match by email if UID doesn't match
                                                                elif booking_email:
                                                                    # Check if response has email field that matches
                                                                    response_email = r.get("email") or r.get("submitterEmail") or r.get("formFillerEmail")
                                                                    if response_email and response_email.lower() == booking_email.lower():
                                                                        matching_responses.append(r)
                                                            
                                                            routing_form_responses.extend(matching_responses)
                                                            print(f"[CALCOM BOOKING DETAILS] Found {len(matching_responses)} matching routing form responses from form {routing_form_id} (out of {len(responses)} total)")
                                                            if matching_responses:
                                                                print(f"[CALCOM BOOKING DETAILS] Matched by: UID={booking_uid}, Email={booking_email}")
                                                except Exception as e:
                                                    print(f"[CALCOM BOOKING DETAILS] Error fetching responses for form {routing_form_id}: {e}")
                                                    continue
                            else:
                                print(f"[CALCOM BOOKING DETAILS] Could not find organization ID from user data")
                    else:
                        print(f"[CALCOM BOOKING DETAILS] Failed to get user info: {user_response.status_code}")
                except Exception as e:
                    print(f"[CALCOM BOOKING DETAILS] Error fetching routing form responses: {e}")
                    import traceback
                    traceback.print_exc()
            
            # Sales call metadata
            event_id = booking_data.get("uid") or str(booking_data.get("id", ""))
            et = booking_data.get("eventType") or {}
            event_type_id = str(et.get("id") or booking_data.get("eventTypeId") or "")
            sales_meta = get_calendar_booking_sales_metadata(db, org_id, "calcom", [(event_id, event_type_id)])
            meta = sales_meta.get(event_id, {"is_sales_call": False, "sale_closed": None})

            # Form response data: prefer "bookingFieldsResponses" from Cal.com JSON (slug -> value).
            # API may return camelCase or snake_case; fallback to "responses" if present.
            booking_fields_responses = (
                booking_data.get("bookingFieldsResponses")
                or booking_data.get("booking_fields_responses")
            )
            if not isinstance(booking_fields_responses, dict):
                booking_fields_responses = {}
            api_responses = booking_data.get("responses")
            if isinstance(api_responses, dict) and not booking_fields_responses:
                booking_fields_responses = api_responses
            form_responses = dict(booking_fields_responses)
            print(f"[CALCOM BOOKING DETAILS] Form responses keys: {list(form_responses.keys())}")

            # Transform to our schema format
            transformed_booking = {
                **booking_data,
                "startTime": booking_data.get("start"),
                "endTime": booking_data.get("end"),
                "user": booking_data.get("hosts", [{}])[0] if booking_data.get("hosts") else None,
                "eventType": booking_data.get("eventType", {}),
                "responses": form_responses,
                "bookingFieldsResponses": booking_fields_responses,
                "routingFormResponses": routing_form_responses,
                "is_sales_call": meta["is_sales_call"],
                "sale_closed": meta["sale_closed"],
            }
            
            try:
                result = CalComBooking(**transformed_booking)
                print(f"[CALCOM BOOKING DETAILS] Successfully fetched booking: {result.id} with {len(routing_form_responses)} routing form responses, {len(form_responses)} form field(s)")
                out = result.model_dump() if hasattr(result, 'model_dump') else result.dict()
                # Ensure form data is always present (Pydantic may omit None or extra)
                if "responses" not in out or out.get("responses") is None:
                    out["responses"] = form_responses
                if "bookingFieldsResponses" not in out or out.get("bookingFieldsResponses") is None:
                    out["bookingFieldsResponses"] = booking_fields_responses
                return out
            except Exception as e:
                print(f"[CALCOM BOOKING DETAILS] Error creating CalComBooking object: {e}")
                print(f"[CALCOM BOOKING DETAILS] Transformed booking keys: {list(transformed_booking.keys())}")
                import traceback
                traceback.print_exc()
                return transformed_booking
        elif response.status_code == 404:
            print(f"[CALCOM BOOKING DETAILS] Booking {booking_uid} not found in Cal.com API")
            raise HTTPException(
                status_code=404,
                detail=f"Booking not found"
            )
        else:
            error_text = response.text[:500] if hasattr(response, 'text') else "Unknown error"
            print(f"[CALCOM BOOKING DETAILS] Cal.com API error {response.status_code}: {error_text}")
            raise HTTPException(
                status_code=response.status_code,
                detail=f"Failed to fetch Cal.com booking details: {error_text}"
            )
    except HTTPException:
        raise
    except Exception as e:
        print(f"[CALCOM BOOKING DETAILS] Error: {str(e)}")
        import traceback
        traceback.print_exc()
        raise HTTPException(
            status_code=500,
            detail=f"Error fetching Cal.com booking details: {str(e)}"
        )


@router.post("/calcom/booking/{booking_uid:path}/cancel")
def cancel_calcom_booking(
    booking_uid: str,
    reason: Optional[str] = Body(None, embed=True),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Cancel a Cal.com booking by UID."""
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    headers = get_calcom_auth_headers(db, org_id, current_user.id, api_version="2026-02-25")
    payload = {}
    if reason and str(reason).strip():
        payload = {"reason": str(reason).strip(), "cancellationReason": str(reason).strip()}
    try:
        resp = httpx.post(
            f"https://api.cal.com/v2/bookings/{booking_uid}/cancel",
            headers=headers,
            json=payload,
            timeout=30.0,
        )
        if resp.status_code not in (200, 201):
            detail = resp.text[:500] if hasattr(resp, "text") else "Unknown error"
            raise HTTPException(status_code=resp.status_code, detail=f"Failed to cancel booking: {detail}")
        return {"success": True, "provider": "calcom", "booking_uid": booking_uid}
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error cancelling Cal.com booking: {str(e)}")


@router.get("/calcom/bookings", response_model=CalComBookingsResponse)
def get_calcom_bookings(
    take: int = Query(50, ge=1, le=100, alias="limit"),
    skip: int = Query(0, ge=0, alias="offset"),
    status: Optional[str] = Query(
        None,
        description="Cal.com v2 status filter: upcoming, past, cancelled, unconfirmed, or recurring (one only)",
    ),
    cursor: Optional[str] = Query(None, description="Cal.com cursor from previous page nextCursor"),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """
    Get Cal.com bookings for the connected account.

    For ``status=upcoming`` and ``status=past`` we classify by effective end time
    (same as GET /calendar/synced-bookings), not Cal.com's internal status labels.
    """
    from datetime import timezone

    from app.services.calcom_bookings_client import (
        _fetch_calcom_status_pages,
        _parse_bookings_payload,
        fetch_all_calcom_bookings,
    )
    from app.services.calcom_auth import get_calcom_access_token
    from app.services.calendar_booking_time import classify_booking_window

    org_id = getattr(current_user, "selected_org_id", current_user.org_id)
    access_token = get_calcom_access_token(db, org_id, current_user.id)
    headers = get_calcom_auth_headers(db, org_id, current_user.id, api_version="2026-05-01")

    try:
        cal_status = status.strip().lower() if status else None
        if cal_status and cal_status not in ("upcoming", "past", "cancelled", "unconfirmed", "recurring"):
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="status must be upcoming, past, cancelled, unconfirmed, or recurring",
            )

        now = datetime.now(timezone.utc)
        next_cursor: Optional[str] = None

        if cal_status in ("upcoming", "past") and not cursor:
            all_rows = fetch_all_calcom_bookings(access_token)
            filtered: List[dict] = []
            for booking in all_rows:
                bucket = classify_booking_window(
                    booking.get("start") or booking.get("startTime"),
                    booking.get("end") or booking.get("endTime"),
                    now=now,
                )
                if bucket == cal_status:
                    filtered.append(booking)
            filtered.sort(
                key=lambda b: b.get("start") or b.get("startTime") or "",
                reverse=(cal_status == "past"),
            )
            total_items = len(filtered)
            bookings_data = filtered[skip : skip + take]
        elif cursor or cal_status:
            with httpx.Client(timeout=30.0) as http_client:
                params: Dict[str, Any] = {"take": take}
                if cal_status:
                    params["status"] = cal_status
                if cursor:
                    params["cursor"] = cursor
                elif skip:
                    params["skip"] = skip
                response = http_client.get(
                    "https://api.cal.com/v2/bookings",
                    headers=headers,
                    params=params,
                )
                if response.status_code != 200:
                    raise HTTPException(status_code=response.status_code, detail=response.text[:300])
                payload = response.json()
                bookings_data, _ = _parse_bookings_payload(payload)
                pagination = payload.get("pagination") or {}
                next_cursor = pagination.get("nextCursor")
                total_items = pagination.get("totalItems", len(bookings_data))
        else:
            with httpx.Client(timeout=30.0) as http_client:
                bookings_data = _fetch_calcom_status_pages(
                    http_client,
                    headers,
                    status=None,
                    max_pages=3,
                )
            total_items = len(bookings_data)

        booking_keys = []
        for booking in bookings_data:
            event_id = booking.get("uid") or str(booking.get("id", ""))
            et = booking.get("eventType") or {}
            event_type_id = str(et.get("id") or booking.get("eventTypeId") or "")
            booking_keys.append((event_id, event_type_id))
        sales_meta = get_calendar_booking_sales_metadata(db, org_id, "calcom", booking_keys)

        bookings = []
        for booking in bookings_data:
            try:
                event_id = booking.get("uid") or str(booking.get("id", ""))
                meta = sales_meta.get(event_id, {"is_sales_call": False, "sale_closed": None})
                transformed_booking = {
                    **booking,
                    "startTime": booking.get("start"),
                    "endTime": booking.get("end"),
                    "user": booking.get("hosts", [{}])[0] if booking.get("hosts") else None,
                    "eventType": booking.get("eventType", {}),
                    "is_sales_call": meta["is_sales_call"],
                    "sale_closed": meta["sale_closed"],
                }
                bookings.append(CalComBooking(**transformed_booking))
            except Exception as e:
                print(f"[CALCOM BOOKINGS] Warning: Failed to parse booking: {e}")

        return CalComBookingsResponse(
            bookings=bookings,
            total=total_items,
            nextCursor=next_cursor,
        )
    except HTTPException:
        raise
    except httpx.TimeoutException:
        raise HTTPException(status_code=504, detail="Cal.com API request timed out")
    except Exception as e:
        print(f"[CALCOM BOOKINGS] Error: {e}")
        raise HTTPException(status_code=500, detail=f"Error fetching Cal.com bookings: {str(e)}")


@router.get("/calcom/event-types", response_model=CalComEventTypesResponse)
def get_calcom_event_types(
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """
    Get Cal.com event types for the connected account.
    According to Cal.com API v2: GET /event-types
    Docs: https://cal.com/docs/api-reference/v2/event-types/get-all-event-types
    Note: Event types endpoint uses cal-api-version: 2024-06-14 (different from bookings)
    """
    # Get selected org_id from user object (set by get_current_user)
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    
    # Event types endpoint requires cal-api-version: 2024-06-14 (not 2024-08-13)
    headers = get_calcom_auth_headers(db, org_id, current_user.id, api_version="2024-06-14")
    
    try:
        # First, get the username from /me endpoint to use as query parameter
        # According to Cal.com docs, passing username gets all event types for that user
        username = None
        try:
            me_headers = get_calcom_auth_headers(db, org_id, current_user.id, api_version="2024-08-13")
            me_response = httpx.get(
                "https://api.cal.com/v2/me",
                headers=me_headers,
                timeout=10.0
            )
            if me_response.status_code == 200:
                me_data = me_response.json()
                username = me_data.get("username") or me_data.get("email")
                print(f"[CALCOM EVENT TYPES] Got username from /me: {username}")
        except Exception as e:
            print(f"[CALCOM EVENT TYPES] Warning: Could not get username from /me endpoint: {e}")
            # Continue without username - API should still work
        
        # Cal.com API v2: GET /event-types
        # According to docs, if username is provided, it gets all event types for that user
        url = "https://api.cal.com/v2/event-types"
        params = {}
        if username:
            params["username"] = username
            print(f"[CALCOM EVENT TYPES] Adding username parameter: {username}")
        
        print(f"[CALCOM EVENT TYPES] Making request to Cal.com API")
        print(f"[CALCOM EVENT TYPES] Request URL: {url}")
        print(f"[CALCOM EVENT TYPES] Request params: {params}")
        print(f"[CALCOM EVENT TYPES] Request headers: {headers}")
        print(f"[CALCOM EVENT TYPES] API version header value: {headers.get('cal-api-version')}")
        print(f"[CALCOM EVENT TYPES] Authorization header present: {'Authorization' in headers}")
        
        response = httpx.get(
            url,
            headers=headers,
            params=params if params else None,
            timeout=30.0
        )
        
        print(f"[CALCOM EVENT TYPES] Response status: {response.status_code}")
        print(f"[CALCOM EVENT TYPES] Response headers: {dict(response.headers)}")
        print(f"[CALCOM EVENT TYPES] Response text (first 500 chars): {response.text[:500]}")
        
        if response.status_code == 200:
            api_response = response.json()
            print(f"[CALCOM EVENT TYPES] Raw API response: {api_response}")
            print(f"[CALCOM EVENT TYPES] Response type: {type(api_response)}")
            
            # Cal.com API v2 returns: { "status": "success", "data": [...], "error": {} }
            # According to docs: https://cal.com/docs/api-reference/v2/event-types/get-all-event-types
            if not isinstance(api_response, dict):
                raise HTTPException(
                    status_code=500,
                    detail="Unexpected response format from Cal.com API"
                )
            
            # Check status
            if api_response.get("status") != "success":
                error_msg = api_response.get("error", {}).get("message", "Unknown error from Cal.com API")
                raise HTTPException(
                    status_code=500,
                    detail=f"Cal.com API returned error status: {error_msg}"
                )
            
            # Extract event types from 'data' array (not 'event_types')
            event_types_data = api_response.get("data", [])
            print(f"[CALCOM EVENT TYPES] Found {len(event_types_data)} event types in 'data' array")
            print(f"[CALCOM EVENT TYPES] All keys in response: {list(api_response.keys())}")
            
            if not isinstance(event_types_data, list):
                print(f"[CALCOM EVENT TYPES] Warning: event_types_data is not a list, it's {type(event_types_data)}")
                event_types_data = []

            # Personal list excludes team (collective / round-robin / managed) event types.
            # Merge them in so team calls can be marked as sales calls. Best effort.
            try:
                from app.services.calcom_teams import detect_scope, fetch_team_event_types, list_teams

                bearer = str(headers.get("Authorization", "")).removeprefix("Bearer ").strip()
                with httpx.Client(timeout=20.0) as team_http:
                    scope = detect_scope(list_teams(team_http, bearer))
                    team_types = fetch_team_event_types(team_http, bearer, scope)
                known_ids = {et.get("id") for et in event_types_data if isinstance(et, dict)}
                event_types_data = list(event_types_data) + [
                    et for et in team_types if et.get("id") not in known_ids
                ]
                print(f"[CALCOM EVENT TYPES] Added {len(team_types)} team event types (mode={scope['mode']})")
            except Exception as e:
                print(f"[CALCOM EVENT TYPES] Warning: team event types unavailable: {e}")

            # Parse event types, handling any validation errors gracefully
            event_types = []
            for idx, et in enumerate(event_types_data):
                try:
                    # Transform Cal.com API fields to our schema format
                    # Cal.com uses 'lengthInMinutes', we use 'length'
                    length_value = et.get("lengthInMinutes") or et.get("length")
                    booking_url = (
                        et.get("bookingUrl")
                        or et.get("link")
                        or et.get("url")
                        or et.get("bookingLink")
                    )
                    if not booking_url and username and et.get("slug"):
                        booking_url = f"https://cal.com/{username}/{et['slug']}"
                    transformed_event_type = {
                        **et,
                        "length": length_value,  # Map 'lengthInMinutes' to 'length'
                        "lengthInMinutes": et.get("lengthInMinutes"),  # Keep original field too
                        "bookingUrl": booking_url,
                    }
                    
                    # Ensure required fields have defaults if missing
                    if "title" not in transformed_event_type:
                        transformed_event_type["title"] = f"Event Type {et.get('id', idx)}"
                    if "slug" not in transformed_event_type:
                        transformed_event_type["slug"] = f"event-type-{et.get('id', idx)}"
                    
                    print(f"[CALCOM EVENT TYPES] Parsing event type {idx}: ID={et.get('id', 'unknown')}, Title={et.get('title', 'N/A')}, Length={length_value}")
                    parsed_event = CalComEventType(**transformed_event_type)
                    event_types.append(parsed_event)
                    print(f"[CALCOM EVENT TYPES] Successfully parsed event type: {parsed_event.title}")
                except Exception as e:
                    print(f"[CALCOM EVENT TYPES] ERROR: Failed to parse event type {et.get('id', 'unknown')}: {e}")
                    print(f"[CALCOM EVENT TYPES] Error type: {type(e).__name__}")
                    # If it's a Pydantic ValidationError, print the detailed errors
                    if hasattr(e, 'errors'):
                        print(f"[CALCOM EVENT TYPES] Validation errors: {e.errors()}")
                    if hasattr(e, 'error_count'):
                        print(f"[CALCOM EVENT TYPES] Error count: {e.error_count()}")
                    print(f"[CALCOM EVENT TYPES] Event type raw data: {et}")
                    print(f"[CALCOM EVENT TYPES] Event type keys: {list(et.keys()) if isinstance(et, dict) else 'Not a dict'}")
                    print(f"[CALCOM EVENT TYPES] Transformed event type (before validation): {transformed_event_type}")
                    import traceback
                    traceback.print_exc()
                    # Continue with other event types even if one fails
            
            print(f"[CALCOM EVENT TYPES] Successfully parsed {len(event_types)} event types")
            
            result = CalComEventTypesResponse(event_types=event_types)
            print(f"[CALCOM EVENT TYPES] Returning response with {len(result.event_types)} event types")
            return result
        else:
            error_text = response.text[:500] if response.text else "Unknown error"
            print(f"[CALCOM EVENT TYPES] API returned error status {response.status_code}: {error_text}")
            print(f"[CALCOM EVENT TYPES] Full response text: {response.text}")
            print(f"[CALCOM EVENT TYPES] Response headers: {dict(response.headers)}")
            
            # Try to parse error response if it's JSON
            try:
                error_json = response.json()
                print(f"[CALCOM EVENT TYPES] Error JSON: {error_json}")
                error_msg = error_json.get("error", {}).get("message", error_text) if isinstance(error_json, dict) else error_text
            except:
                error_msg = error_text
            
            raise HTTPException(
                status_code=_proxy_upstream_status(response.status_code),
                detail=f"Failed to fetch Cal.com event types (HTTP {response.status_code}): {error_msg}"
            )
            
    except HTTPException:
        raise
    except httpx.HTTPError as e:
        raise HTTPException(
            status_code=500,
            detail=f"Network error fetching Cal.com event types: {str(e)}"
        )
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Error fetching Cal.com event types: {str(e)}"
        )


# ============================================================================
# CALENDLY ENDPOINTS
# ============================================================================

@router.get("/calendly/status", response_model=CalendlyStatus)
def get_calendly_status(
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """
    Get Calendly connection status and account information.
    Fetches real account data from Calendly API if connected.
    """
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    try:
        # Use raw SQL to bypass SQLAlchemy's enum name conversion
        from sqlalchemy import text
        result = db.execute(
            text("""
                SELECT id, access_token, expires_at FROM oauth_tokens 
                WHERE provider = 'calendly'::oauthprovider
                AND org_id = :org_id 
                LIMIT 1
            """),
            {"org_id": org_id}
        ).first()
        
        calendly_token = None
        if result:
            class TokenProxy:
                def __init__(self, token_id, access_token, expires_at):
                    self.id = token_id
                    self.access_token = access_token
                    self.expires_at = expires_at
            calendly_token = TokenProxy(result[0], result[1], result[2])
    except Exception as db_error:
        error_msg = str(db_error)
        print(f"[CALENDLY STATUS] Database query error: {error_msg}")
        return CalendlyStatus(
            connected=False,
            message=f"Database error checking Calendly status. Please ensure migration 014 has been applied and backend has been restarted. Error: {error_msg[:100]}"
        )
    
    if not calendly_token:
        return CalendlyStatus(
            connected=False,
            message="Calendly not connected. Click 'Connect Calendly' to connect."
        )
    
    # Check if token is expired (only for OAuth tokens, not API keys)
    is_expired = calendly_token.expires_at and calendly_token.expires_at < datetime.utcnow()
    if is_expired:
        _delete_calendar_oauth_token_row(
            db, calendly_token.id, "[CALENDLY STATUS]", "expired OAuth token",
        )
        return CalendlyStatus(
            connected=False,
            message="Calendly token has expired. Please reconnect your account."
        )
    
    # Fetch real account info from Calendly API
    try:
        try:
            access_token = decrypt_token(
                calendly_token.access_token,
                audit_context={
                    "db": db,
                    "org_id": org_id,
                    "user_id": current_user.id,
                    "resource_type": "calendly_token",
                    "resource_id": str(calendly_token.id)
                }
            )
        except Exception as dec_err:
            print(f"[CALENDLY STATUS] decrypt failed: {dec_err}")
            _delete_calendar_oauth_token_row(
                db, calendly_token.id, "[CALENDLY STATUS]", "stored token could not be decrypted",
            )
            return CalendlyStatus(
                connected=False,
                message="Calendly connection data was invalid and was cleared. Connect Calendly again or use Cal.com.",
            )

        # Call Calendly API to get current user info
        # According to Calendly API docs: GET /users/me
        # Docs: https://developer.calendly.com/api-docs/d7755e2f9e5fe-calendly-api
        response = httpx.get(
            "https://api.calendly.com/users/me",
            headers={
                "Authorization": f"Bearer {access_token}",
                "Content-Type": "application/json"
            },
            timeout=10.0
        )
        
        if response.status_code == 200:
            account_data = response.json()
            resource = account_data.get("resource", {})
            account_email = resource.get("email")
            account_name = resource.get("name") or resource.get("slug")
            
            return CalendlyStatus(
                connected=True,
                account_email=account_email,
                account_name=account_name or "Connected Account",
                message="Calendly connected successfully."
            )
        elif response.status_code == 401:
            _delete_calendar_oauth_token_row(
                db, calendly_token.id, "[CALENDLY STATUS]", "Calendly API returned 401",
            )
            return CalendlyStatus(
                connected=False,
                message="Calendly API key is invalid or was revoked. Connect again, or use Cal.com above."
            )
        else:
            error_text = response.text[:200] if response.text else "Unknown error"
            print(f"[CALENDLY STATUS] API error {response.status_code}: {error_text}")
            return CalendlyStatus(
                connected=True,
                message=(
                    f"Calendly is connected, but account details could not be refreshed right now "
                    f"(HTTP {response.status_code}). Try again later."
                ),
            )
            
    except httpx.HTTPError as e:
        print(f"[CALENDLY STATUS] Network error: {str(e)}")
        return CalendlyStatus(
            connected=True,
            message="Calendly is connected but unable to verify account details (network error)."
        )
    except Exception as e:
        print(f"[CALENDLY STATUS] Error fetching account info: {str(e)}")
        return CalendlyStatus(
            connected=True,
            message="Calendly is connected and ready to use."
        )


@router.post("/calendly/webhook/setup")
def setup_calendly_webhook(
    force: bool = Query(True),
    db: Session = Depends(get_db),
    current_user: User = Depends(require_admin_or_owner),
):
    """Register or repair the live Calendly booking webhook for this org."""
    org_id = getattr(current_user, "selected_org_id", current_user.org_id)
    from app.services.calendar_webhook_onboard import ensure_calendar_webhook_for_org

    result = ensure_calendar_webhook_for_org(org_id, "calendly", db=db, force=force)
    if not result.get("success"):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=result.get("error") or "Calendly webhook registration failed",
        )
    return result


def get_calendly_auth_headers(
    db: Session,
    org_id: uuid.UUID,
    user_id: uuid.UUID
) -> Tuple[dict, Optional[str]]:
    """
    Helper function to get Calendly authentication headers and user URI.
    Returns tuple of (headers dict, user_uri).
    
    Args:
        db: Database session
        org_id: Organization ID
        user_id: User ID
    
    Returns:
        Tuple of (headers dict with API key in Authorization Bearer format, user_uri)
    """
    from sqlalchemy import text
    result = db.execute(
        text("""
            SELECT id, access_token, expires_at, account_id FROM oauth_tokens 
            WHERE provider = 'calendly'::oauthprovider
            AND org_id = :org_id 
            LIMIT 1
        """),
        {"org_id": org_id}
    ).first()
    
    if not result:
        raise HTTPException(
            status_code=401,
            detail="Calendly not connected. Please connect your Calendly account first."
        )
    
    token_id, access_token_encrypted, expires_at, account_id = result[0], result[1], result[2], result[3]
    
    # Check if token is expired (only for OAuth tokens, not API keys)
    if expires_at and expires_at < datetime.utcnow():
        raise HTTPException(
            status_code=401,
            detail="Calendly token has expired. Please reconnect your account."
        )
    
    # Decrypt the access token
    access_token = decrypt_token(
        access_token_encrypted,
        audit_context={
            "db": db,
            "org_id": org_id,
            "user_id": user_id,
            "resource_type": "calendly_token",
            "resource_id": str(token_id)
        }
    )
    
    headers = {
        "Authorization": f"Bearer {access_token}",
        "Content-Type": "application/json"
    }
    
    # account_id should be the user URI from /users/me endpoint
    # Validate that it looks like a Calendly URI (starts with https://api.calendly.com/)
    user_uri = None
    if account_id and account_id != "unknown" and account_id.startswith("https://api.calendly.com/"):
        user_uri = account_id
    
    return headers, user_uri


@router.get("/calendly/scheduled-events", response_model=CalendlyScheduledEventsResponse)
def get_calendly_scheduled_events(
    count: int = Query(20, ge=1, le=100, description="Number of results per page"),
    page_token: Optional[str] = Query(None, description="Pagination token"),
    sort: Optional[str] = Query("start_time:asc", description="Sort order"),
    user: Optional[str] = Query(None, description="Filter by user URI"),
    invitee_email: Optional[str] = Query(None, description="Filter by invitee email"),
    status: Optional[str] = Query(None, description="Filter by status (active, canceled)"),
    min_start_time: Optional[str] = Query(None, description="Filter by minimum start time (ISO 8601)"),
    max_start_time: Optional[str] = Query(None, description="Filter by maximum start time (ISO 8601)"),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """
    Get Calendly scheduled events (bookings) for the connected account.
    According to Calendly API: GET /scheduled_events
    Docs: https://developer.calendly.com/api-docs/d7755e2f9e5fe-calendly-api
    
    Note: Calendly API requires at least one of user, organization, or group parameter.
    If user is not provided, we automatically use the connected user's URI.
    """
    # Get selected org_id from user object (set by get_current_user)
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    
    headers, stored_user_uri = get_calendly_auth_headers(db, org_id, current_user.id)
    
    try:
        # Build query parameters
        params = {
            "count": count,
            "sort": sort
        }
        if page_token:
            params["page_token"] = page_token
        
        # Calendly API requires at least one of user, organization, or group
        # If user is not provided, use the stored user URI from the connection
        if user:
            params["user"] = user
        elif stored_user_uri:
            params["user"] = stored_user_uri
            print(f"[CALENDLY EVENTS] Using stored user URI: {stored_user_uri}")
        else:
            # If we don't have a stored user URI, fetch it from the API
            print(f"[CALENDLY EVENTS] No stored user URI, fetching from /users/me...")
            user_info_response = httpx.get(
                "https://api.calendly.com/users/me",
                headers=headers,
                timeout=10.0
            )
            if user_info_response.status_code == 200:
                user_info = user_info_response.json()
                user_uri = user_info.get("resource", {}).get("uri")
                if user_uri:
                    params["user"] = user_uri
                    print(f"[CALENDLY EVENTS] Fetched user URI from API: {user_uri}")
                else:
                    raise HTTPException(
                        status_code=500,
                        detail="Failed to get user URI from Calendly API. Please reconnect your account."
                    )
            else:
                raise HTTPException(
                    status_code=500,
                    detail="Failed to fetch user information from Calendly API. Please reconnect your account."
                )
        if invitee_email:
            params["invitee_email"] = invitee_email
        if status:
            params["status"] = status
        if min_start_time:
            params["min_start_time"] = min_start_time
        if max_start_time:
            params["max_start_time"] = max_start_time
        
        print(f"[CALENDLY EVENTS] Making request to Calendly API with params: {params}")
        response = httpx.get(
            "https://api.calendly.com/scheduled_events",
            headers=headers,
            params=params,
            timeout=30.0
        )
        
        print(f"[CALENDLY EVENTS] Response status: {response.status_code}")
        
        if response.status_code == 200:
            api_response = response.json()
            print(f"[CALENDLY EVENTS] Raw API response keys: {list(api_response.keys())}")
            
            # Calendly API returns: { "collection": [...], "pagination": {...} }
            collection_data = api_response.get("collection", [])
            pagination_data = api_response.get("pagination", {})
            
            print(f"[CALENDLY EVENTS] Found {len(collection_data)} scheduled events")
            
            # Build keys for sales metadata (event_id, event_type_uri)
            booking_keys = []
            for event in collection_data:
                uri = event.get("uri") or ""
                event_id = uri.split("/")[-1] if uri else str(event.get("event_type", ""))
                event_type_uri = event.get("event_type") or ""
                if isinstance(event_type_uri, dict):
                    event_type_uri = event_type_uri.get("uri") or ""
                booking_keys.append((event_id, event_type_uri))
            sales_meta = get_calendar_booking_sales_metadata(db, org_id, "calendly", booking_keys)
            
            # Parse scheduled events
            scheduled_events = []
            for idx, event in enumerate(collection_data):
                try:
                    uri = event.get("uri") or ""
                    event_id = uri.split("/")[-1] if uri else ""
                    meta = sales_meta.get(event_id, {"is_sales_call": False, "sale_closed": None})
                    transformed_event = {
                        **event,
                        "start_time": event.get("start_time"),
                        "end_time": event.get("end_time"),
                        "is_sales_call": meta["is_sales_call"],
                        "sale_closed": meta["sale_closed"],
                    }
                    print(f"[CALENDLY EVENTS] Parsing event {idx}: {event.get('uri', 'unknown')}")
                    scheduled_events.append(CalendlyScheduledEvent(**transformed_event))
                except Exception as e:
                    print(f"[CALENDLY EVENTS] Warning: Failed to parse event {event.get('uri', 'unknown')}: {e}")

                    import traceback
                    traceback.print_exc()
                    continue
            
            print(f"[CALENDLY EVENTS] Successfully parsed {len(scheduled_events)} scheduled events")
            
            result = CalendlyScheduledEventsResponse(
                collection=scheduled_events,
                pagination=pagination_data
            )
            return result
        else:
            error_text = response.text[:500] if response.text else "Unknown error"
            print(f"[CALENDLY EVENTS] API returned error status {response.status_code}: {error_text}")
            raise HTTPException(
                status_code=response.status_code,
                detail=f"Failed to fetch Calendly scheduled events: {error_text}"
            )
            
    except HTTPException:
        raise
    except httpx.HTTPError as e:
        raise HTTPException(
            status_code=500,
            detail=f"Network error fetching Calendly scheduled events: {str(e)}"
        )
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Error fetching Calendly scheduled events: {str(e)}"
        )


@router.get("/calendly/event-types", response_model=CalendlyEventTypesResponse)
def get_calendly_event_types(
    count: int = Query(20, ge=1, le=100, description="Number of results per page"),
    page_token: Optional[str] = Query(None, description="Pagination token"),
    sort: Optional[str] = Query("name:asc", description="Sort order"),
    user: Optional[str] = Query(None, description="Filter by user URI"),
    active: Optional[bool] = Query(None, description="Filter by active status"),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """
    Get Calendly event types for the connected account.
    According to Calendly API: GET /event_types
    Docs: https://developer.calendly.com/api-docs/d7755e2f9e5fe-calendly-api
    
    Note: Calendly API requires at least one of user or organization parameter.
    If user is not provided, we automatically use the connected user's URI.
    """
    # Get selected org_id from user object (set by get_current_user)
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    
    headers, stored_user_uri = get_calendly_auth_headers(db, org_id, current_user.id)
    
    try:
        # Build query parameters
        params = {
            "count": count,
            "sort": sort
        }
        if page_token:
            params["page_token"] = page_token
        
        # Calendly API requires at least one of user or organization
        # If user is not provided, use the stored user URI from the connection
        if user:
            params["user"] = user
        elif stored_user_uri:
            params["user"] = stored_user_uri
            print(f"[CALENDLY EVENT TYPES] Using stored user URI: {stored_user_uri}")
        else:
            # If we don't have a stored user URI, fetch it from the API
            print(f"[CALENDLY EVENT TYPES] No stored user URI, fetching from /users/me...")
            user_info_response = httpx.get(
                "https://api.calendly.com/users/me",
                headers=headers,
                timeout=10.0
            )
            if user_info_response.status_code == 200:
                user_info = user_info_response.json()
                user_uri = user_info.get("resource", {}).get("uri")
                if user_uri:
                    params["user"] = user_uri
                    print(f"[CALENDLY EVENT TYPES] Fetched user URI from API: {user_uri}")
                else:
                    raise HTTPException(
                        status_code=500,
                        detail="Failed to get user URI from Calendly API. Please reconnect your account."
                    )
            else:
                raise HTTPException(
                    status_code=500,
                    detail="Failed to fetch user information from Calendly API. Please reconnect your account."
                )
        if active is not None:
            params["active"] = str(active).lower()
        
        print(f"[CALENDLY EVENT TYPES] Making request to Calendly API with params: {params}")
        response = httpx.get(
            "https://api.calendly.com/event_types",
            headers=headers,
            params=params,
            timeout=30.0
        )
        
        print(f"[CALENDLY EVENT TYPES] Response status: {response.status_code}")
        
        if response.status_code == 200:
            api_response = response.json()
            print(f"[CALENDLY EVENT TYPES] Raw API response keys: {list(api_response.keys())}")
            
            # Calendly API returns: { "collection": [...], "pagination": {...} }
            collection_data = api_response.get("collection", [])
            pagination_data = api_response.get("pagination", {})
            
            print(f"[CALENDLY EVENT TYPES] Found {len(collection_data)} event types")
            
            # Parse event types
            event_types = []
            for idx, event_type in enumerate(collection_data):
                try:
                    # Transform Calendly API fields to our schema format
                    transformed_event_type = {
                        **event_type,
                        "duration": event_type.get("duration"),  # Duration in minutes
                    }
                    print(f"[CALENDLY EVENT TYPES] Parsing event type {idx}: {event_type.get('uri', 'unknown')}")
                    event_types.append(CalendlyEventType(**transformed_event_type))
                except Exception as e:
                    print(f"[CALENDLY EVENT TYPES] Warning: Failed to parse event type {event_type.get('uri', 'unknown')}: {e}")
                    import traceback
                    traceback.print_exc()
                    continue
            
            print(f"[CALENDLY EVENT TYPES] Successfully parsed {len(event_types)} event types")
            
            result = CalendlyEventTypesResponse(
                collection=event_types,
                pagination=pagination_data
            )
            return result
        else:
            error_text = response.text[:500] if response.text else "Unknown error"
            print(f"[CALENDLY EVENT TYPES] API returned error status {response.status_code}: {error_text}")
            raise HTTPException(
                status_code=response.status_code,
                detail=f"Failed to fetch Calendly event types: {error_text}"
            )
            
    except HTTPException:
        raise
    except httpx.HTTPError as e:
        raise HTTPException(
            status_code=500,
            detail=f"Network error fetching Calendly event types: {str(e)}"
        )
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Error fetching Calendly event types: {str(e)}"
        )


# ============================================================================
# BREVO CONTACTS ENDPOINTS
# ============================================================================

@router.get("/brevo/contacts/by-email/{email}")
def get_brevo_contact_by_email(
    email: str,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """
    Get a single contact from Brevo by email.
    According to Brevo API, we can use email as identifier with identifierType=email_id
    """
    # Get selected org_id from user object (set by get_current_user)
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    
    headers = get_brevo_auth_headers(db, org_id, current_user.id)
    
    try:
        # URL encode the email (Brevo requires URL-encoded email addresses)
        from urllib.parse import quote
        encoded_email = quote(email, safe='')
        
        # Use email as identifier with identifierType=email_id
        response = httpx.get(
            f"https://api.brevo.com/v3/contacts/{encoded_email}?identifierType=email_id",
            headers=headers,
            timeout=30.0
        )
        
        if response.status_code == 200:
            contact_data = response.json()
            
            # If email is missing, try to get it from attributes
            if 'email' not in contact_data or not contact_data.get('email'):
                if contact_data.get('attributes'):
                    email_from_attrs = contact_data['attributes'].get('EMAIL') or contact_data['attributes'].get('email')
                    if email_from_attrs:
                        contact_data['email'] = email_from_attrs
            
            # Ensure email field exists (even if None)
            if 'email' not in contact_data:
                contact_data['email'] = None
            
            return BrevoContactResponse(**contact_data)
        elif response.status_code == 404:
            return None  # Contact doesn't exist
        else:
            error_data = response.json() if response.headers.get("content-type", "").startswith("application/json") else {}
            error_msg = error_data.get("message", f"HTTP {response.status_code}: {response.text}")
            raise HTTPException(
                status_code=response.status_code,
                detail=f"Failed to fetch contact: {error_msg}"
            )
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Error fetching contact: {str(e)}"
        )


@router.get("/brevo/contacts/{contact_id}", response_model=BrevoContactResponse)
def get_brevo_contact(
    contact_id: int,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """
    Get a single contact from Brevo by ID.
    """
    # Get selected org_id from user object (set by get_current_user)
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    
    headers = get_brevo_auth_headers(db, org_id, current_user.id)
    
    try:
        response = httpx.get(
            f"https://api.brevo.com/v3/contacts/{contact_id}",
            headers=headers,
            timeout=30.0
        )
        
        if response.status_code == 200:
            contact_data = response.json()
            
            # If email is missing, try to get it from attributes
            if 'email' not in contact_data or not contact_data.get('email'):
                if contact_data.get('attributes'):
                    email = contact_data['attributes'].get('EMAIL') or contact_data['attributes'].get('email')
                    if email:
                        contact_data['email'] = email
            
            # Ensure email field exists (even if None)
            if 'email' not in contact_data:
                contact_data['email'] = None
            
            return BrevoContactResponse(**contact_data)
        else:
            error_data = response.json() if response.headers.get("content-type", "").startswith("application/json") else {}
            error_msg = error_data.get("message", f"HTTP {response.status_code}: {response.text}")
            raise HTTPException(
                status_code=response.status_code,
                detail=f"Failed to fetch contact: {error_msg}"
            )
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Error fetching contact: {str(e)}"
        )


@router.get("/brevo/contacts", response_model=BrevoContactList)
def get_brevo_contacts(
    limit: int = Query(50, ge=1, le=1000),
    offset: int = Query(0, ge=0),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """
    Get list of contacts from Brevo.
    """
    # Get selected org_id from user object (set by get_current_user)
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    
    headers = get_brevo_auth_headers(db, org_id, current_user.id)
    
    try:
        response = httpx.get(
            "https://api.brevo.com/v3/contacts",
            headers=headers,
            params={"limit": limit, "offset": offset},
            timeout=30.0
        )
        
        if response.status_code == 200:
            data = response.json()
            contacts_list = []
            
            for contact in data.get("contacts", []):
                # Brevo API might not always include email directly
                # Try to extract email from attributes if missing
                contact_data = contact.copy()
                
                # If email is missing, try to get it from attributes
                if 'email' not in contact_data or not contact_data.get('email'):
                    if contact_data.get('attributes'):
                        email = contact_data['attributes'].get('EMAIL') or contact_data['attributes'].get('email')
                        if email:
                            contact_data['email'] = email
                
                # Ensure email field exists (even if None)
                if 'email' not in contact_data:
                    contact_data['email'] = None
                
                try:
                    contacts_list.append(BrevoContactResponse(**contact_data))
                except Exception as e:
                    print(f"[BREVO] Failed to parse contact: {e}")
                    print(f"[BREVO] Contact data: {contact_data}")
                    # Skip invalid contacts but log the issue
                    continue
            
            return BrevoContactList(
                contacts=contacts_list,
                count=data.get("count", len(contacts_list)),
                offset=data.get("offset", offset),
                limit=data.get("limit", limit)
            )
        else:
            error_data = response.json() if response.headers.get("content-type", "").startswith("application/json") else {}
            error_msg = error_data.get("message", f"HTTP {response.status_code}: {response.text}")
            raise HTTPException(
                status_code=response.status_code,
                detail=f"Failed to fetch contacts: {error_msg}"
            )
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Error fetching contacts: {str(e)}"
        )


@router.post("/brevo/contacts", response_model=BrevoContactResponse)
def create_brevo_contact(
    contact: BrevoContactCreate,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """
    Create a new contact in Brevo.
    """
    # Get selected org_id from user object (set by get_current_user)
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    
    headers = get_brevo_auth_headers(db, org_id, current_user.id)
    
    try:
        payload = {
            "email": contact.email,
            "updateEnabled": contact.updateEnabled
        }
        if contact.attributes:
            payload["attributes"] = contact.attributes
        if contact.listIds:
            payload["listIds"] = contact.listIds
        
        response = httpx.post(
            "https://api.brevo.com/v3/contacts",
            headers=headers,
            json=payload,
            timeout=30.0
        )
        
        if response.status_code in [201, 200]:
            data = response.json()
            return BrevoContactResponse(**data)
        else:
            error_data = response.json() if response.headers.get("content-type", "").startswith("application/json") else {}
            error_msg = error_data.get("message", f"HTTP {response.status_code}: {response.text}")
            raise HTTPException(
                status_code=response.status_code,
                detail=f"Failed to create contact: {error_msg}"
            )
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Error creating contact: {str(e)}"
        )


@router.put("/brevo/contacts/{identifier}")
def update_brevo_contact(
    identifier: str,
    contact: BrevoContactUpdate,
    identifier_type: Optional[str] = Query(None, alias="identifierType"),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """
    Update an existing contact in Brevo.
    
    According to Brevo API docs: https://developers.brevo.com/reference/update-contact
    - identifier can be email (urlencoded), contact ID, EXT_ID, SMS, WHATSAPP, or LANDLINE
    - identifierType: email_id, contact_id, ext_id, phone_id, whatsapp_id, landline_number_id
    - If identifierType is email_id or contact_id, you can omit the query parameter
    """
    # Get selected org_id from user object (set by get_current_user)
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    
    headers = get_brevo_auth_headers(db, org_id, current_user.id)
    
    try:
        # URL encode the identifier (especially important for email addresses)
        from urllib.parse import quote
        encoded_identifier = quote(identifier, safe='')
        
        # Build URL with optional identifierType query parameter
        url = f"https://api.brevo.com/v3/contacts/{encoded_identifier}"
        if identifier_type:
            url += f"?identifierType={identifier_type}"
        
        payload = {}
        if contact.attributes:
            payload["attributes"] = contact.attributes
        if contact.listIds:
            payload["listIds"] = contact.listIds
        if contact.unlinkListIds:
            payload["unlinkListIds"] = contact.unlinkListIds
        
        response = httpx.put(
            url,
            headers=headers,
            json=payload,
            timeout=30.0
        )
        
        if response.status_code == 204:
            # 204 No Content means success
            return {"success": True, "message": "Contact updated successfully"}
        elif response.status_code == 404:
            raise HTTPException(
                status_code=404,
                detail="Contact not found"
            )
        else:
            error_data = response.json() if response.headers.get("content-type", "").startswith("application/json") else {}
            error_msg = error_data.get("message", f"HTTP {response.status_code}: {response.text}")
            raise HTTPException(
                status_code=response.status_code,
                detail=f"Failed to update contact: {error_msg}"
            )
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Error updating contact: {str(e)}"
        )


@router.delete("/brevo/contacts/{contact_id}")
def delete_brevo_contact(
    contact_id: int,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """
    Delete a contact from Brevo.
    """
    # Get selected org_id from user object (set by get_current_user)
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    
    headers = get_brevo_auth_headers(db, org_id, current_user.id)
    
    try:
        response = httpx.delete(
            f"https://api.brevo.com/v3/contacts/{contact_id}",
            headers=headers,
            timeout=30.0
        )
        
        if response.status_code in [204, 200]:
            return {"success": True, "message": "Contact deleted successfully"}
        else:
            error_data = response.json() if response.headers.get("content-type", "").startswith("application/json") else {}
            error_msg = error_data.get("message", f"HTTP {response.status_code}: {response.text}")
            raise HTTPException(
                status_code=response.status_code,
                detail=f"Failed to delete contact: {error_msg}"
            )
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Error deleting contact: {str(e)}"
        )


@router.post("/brevo/contacts/bulk-delete")
def bulk_delete_brevo_contacts(
    request: BrevoBulkDeleteContactsRequest,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """
    Delete multiple contacts from Brevo.
    This endpoint deletes contacts one by one and returns a summary of successes and failures.
    """
    # Get selected org_id from user object (set by get_current_user)
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    
    headers = get_brevo_auth_headers(db, org_id, current_user.id)
    
    if not request.contactIds:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="No contact IDs provided"
        )
    
    successful_deletes = []
    failed_deletes = []
    
    for contact_id in request.contactIds:
        try:
            response = httpx.delete(
                f"https://api.brevo.com/v3/contacts/{contact_id}",
                headers=headers,
                timeout=30.0
            )
            
            if response.status_code in [204, 200]:
                successful_deletes.append(contact_id)
            else:
                error_data = response.json() if response.headers.get("content-type", "").startswith("application/json") else {}
                error_msg = error_data.get("message", f"HTTP {response.status_code}: {response.text}")
                failed_deletes.append({"contact_id": contact_id, "error": error_msg})
        except Exception as e:
            failed_deletes.append({"contact_id": contact_id, "error": str(e)})
    
    # Return summary
    total = len(request.contactIds)
    success_count = len(successful_deletes)
    failed_count = len(failed_deletes)
    
    if failed_count == 0:
        return {
            "success": True,
            "message": f"Successfully deleted {success_count} contact(s)",
            "deleted_count": success_count,
            "total_count": total
        }
    elif success_count == 0:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Failed to delete all {failed_count} contact(s). First error: {failed_deletes[0]['error']}"
        )
    else:
        # Partial success
        return {
            "success": True,
            "message": f"Deleted {success_count} of {total} contact(s). {failed_count} failed.",
            "deleted_count": success_count,
            "failed_count": failed_count,
            "total_count": total,
            "failed_contacts": failed_deletes
        }


# ============================================================================
# BREVO LISTS ENDPOINTS
# ============================================================================

@router.get("/brevo/lists", response_model=BrevoListList)
def get_brevo_lists(
    limit: int = Query(50, ge=1, le=1000),
    offset: int = Query(0, ge=0),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """
    Get list of contact lists from Brevo.
    """
    # Get selected org_id from user object (set by get_current_user)
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    
    headers = get_brevo_auth_headers(db, org_id, current_user.id)
    
    try:
        response = httpx.get(
            "https://api.brevo.com/v3/contacts/lists",
            headers=headers,
            params={"limit": limit, "offset": offset},
            timeout=30.0
        )
        
        if response.status_code == 200:
            data = response.json()
            return BrevoListList(
                lists=[BrevoListResponse(**lst) for lst in data.get("lists", [])],
                count=data.get("count", 0),
                offset=data.get("offset", offset),
                limit=data.get("limit", limit)
            )
        else:
            error_data = response.json() if response.headers.get("content-type", "").startswith("application/json") else {}
            error_msg = error_data.get("message", f"HTTP {response.status_code}: {response.text}")
            raise HTTPException(
                status_code=response.status_code,
                detail=f"Failed to fetch lists: {error_msg}"
            )
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Error fetching lists: {str(e)}"
        )


@router.post("/brevo/lists", response_model=BrevoListResponse)
def create_brevo_list(
    list_data: BrevoListCreate,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """
    Create a new contact list in Brevo.
    """
    # Get selected org_id from user object (set by get_current_user)
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    
    headers = get_brevo_auth_headers(db, org_id, current_user.id)
    
    try:
        payload = {"name": list_data.name}
        if list_data.folderId:
            payload["folderId"] = list_data.folderId
        
        response = httpx.post(
            "https://api.brevo.com/v3/contacts/lists",
            headers=headers,
            json=payload,
            timeout=30.0
        )
        
        if response.status_code in [201, 200]:
            data = response.json()
            return BrevoListResponse(**data)
        else:
            error_data = response.json() if response.headers.get("content-type", "").startswith("application/json") else {}
            error_msg = error_data.get("message", f"HTTP {response.status_code}: {response.text}")
            raise HTTPException(
                status_code=response.status_code,
                detail=f"Failed to create list: {error_msg}"
            )
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Error creating list: {str(e)}"
        )


@router.delete("/brevo/lists/{list_id}")
def delete_brevo_list(
    list_id: int,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """
    Delete a contact list from Brevo.
    """
    # Get selected org_id from user object (set by get_current_user)
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    
    headers = get_brevo_auth_headers(db, org_id, current_user.id)
    
    try:
        response = httpx.delete(
            f"https://api.brevo.com/v3/contacts/lists/{list_id}",
            headers=headers,
            timeout=30.0
        )
        
        if response.status_code in [204, 200]:
            return {"success": True, "message": "List deleted successfully"}
        else:
            error_data = response.json() if response.headers.get("content-type", "").startswith("application/json") else {}
            error_msg = error_data.get("message", f"HTTP {response.status_code}: {response.text}")
            raise HTTPException(
                status_code=response.status_code,
                detail=f"Failed to delete list: {error_msg}"
            )
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Error deleting list: {str(e)}"
        )


@router.get("/brevo/lists/{list_id}/contacts", response_model=BrevoContactList)
def get_brevo_list_contacts(
    list_id: int,
    limit: int = Query(50, ge=1, le=1000),
    offset: int = Query(0, ge=0),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """
    Get contacts in a specific list.
    """
    # Get selected org_id from user object (set by get_current_user)
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    
    headers = get_brevo_auth_headers(db, org_id, current_user.id)
    
    try:
        response = httpx.get(
            f"https://api.brevo.com/v3/contacts/lists/{list_id}/contacts",
            headers=headers,
            params={"limit": limit, "offset": offset},
            timeout=30.0
        )
        
        if response.status_code == 200:
            data = response.json()
            contacts_list = []
            
            for contact in data.get("contacts", []):
                # Brevo API might not always include email directly
                # Try to extract email from attributes if missing
                contact_data = contact.copy()
                
                # If email is missing, try to get it from attributes
                if 'email' not in contact_data or not contact_data.get('email'):
                    if contact_data.get('attributes'):
                        email = contact_data['attributes'].get('EMAIL') or contact_data['attributes'].get('email')
                        if email:
                            contact_data['email'] = email
                
                # Ensure email field exists (even if None)
                if 'email' not in contact_data:
                    contact_data['email'] = None
                
                try:
                    contacts_list.append(BrevoContactResponse(**contact_data))
                except Exception as e:
                    print(f"[BREVO] Failed to parse list contact: {e}")
                    print(f"[BREVO] Contact data: {contact_data}")
                    # Skip invalid contacts but log the issue
                    continue
            
            return BrevoContactList(
                contacts=contacts_list,
                count=data.get("count", len(contacts_list)),
                offset=data.get("offset", offset),
                limit=data.get("limit", limit)
            )
        else:
            error_data = response.json() if response.headers.get("content-type", "").startswith("application/json") else {}
            error_msg = error_data.get("message", f"HTTP {response.status_code}: {response.text}")
            raise HTTPException(
                status_code=response.status_code,
                detail=f"Failed to fetch list contacts: {error_msg}"
            )
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Error fetching list contacts: {str(e)}"
        )


@router.post("/brevo/contacts/move")
def move_brevo_contacts(
    request: BrevoMoveContactsRequest,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """
    Move contacts from one list to another.
    This removes contacts from the source list and adds them to the destination list.
    """
    # Get selected org_id from user object (set by get_current_user)
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    
    headers = get_brevo_auth_headers(db, org_id, current_user.id)
    
    try:
        # Step 1: Remove contacts from source list
        # Brevo API accepts contact IDs in the remove endpoint
        unlink_response = httpx.post(
            f"https://api.brevo.com/v3/contacts/lists/{request.sourceListId}/contacts/remove",
            headers=headers,
            json={"ids": request.contactIds},
            timeout=30.0
        )
        
        if unlink_response.status_code not in [204, 200]:
            error_data = unlink_response.json() if unlink_response.headers.get("content-type", "").startswith("application/json") else {}
            error_msg = error_data.get("message", f"HTTP {unlink_response.status_code}: {unlink_response.text}")
            raise HTTPException(
                status_code=unlink_response.status_code,
                detail=f"Failed to remove contacts from source list: {error_msg}"
            )
        
        # Step 2: Add contacts to destination list
        # Brevo API accepts contact IDs in the add endpoint
        link_response = httpx.post(
            f"https://api.brevo.com/v3/contacts/lists/{request.destinationListId}/contacts/add",
            headers=headers,
            json={"ids": request.contactIds},
            timeout=30.0
        )
        
        if link_response.status_code in [204, 200, 201]:
            return {
                "success": True,
                "message": f"Successfully moved {len(request.contactIds)} contact(s) from list {request.sourceListId} to list {request.destinationListId}"
            }
        else:
            error_data = link_response.json() if link_response.headers.get("content-type", "").startswith("application/json") else {}
            error_msg = error_data.get("message", f"HTTP {link_response.status_code}: {link_response.text}")
            raise HTTPException(
                status_code=link_response.status_code,
                detail=f"Failed to add contacts to destination list: {error_msg}"
            )
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Error moving contacts: {str(e)}"
        )


@router.post("/brevo/contacts/add-to-list")
def add_contacts_to_list(
    request: BrevoAddContactsToListRequest,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """
    Add contacts to a list (without removing from source list).
    Use this when adding contacts from the contacts tab to a list.
    """
    # Get selected org_id from user object (set by get_current_user)
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    
    headers = get_brevo_auth_headers(db, org_id, current_user.id)
    
    try:
        # Add contacts to the list
        # Brevo API accepts contact IDs in the add endpoint
        link_response = httpx.post(
            f"https://api.brevo.com/v3/contacts/lists/{request.listId}/contacts/add",
            headers=headers,
            json={"ids": request.contactIds},
            timeout=30.0
        )
        
        if link_response.status_code in [204, 200, 201]:
            return {
                "success": True,
                "message": f"Successfully added {len(request.contactIds)} contact(s) to list {request.listId}"
            }
        else:
            error_data = link_response.json() if link_response.headers.get("content-type", "").startswith("application/json") else {}
            error_msg = error_data.get("message", f"HTTP {link_response.status_code}: {link_response.text}")
            raise HTTPException(
                status_code=link_response.status_code,
                detail=f"Failed to add contacts to list: {error_msg}"
            )
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Error adding contacts to list: {str(e)}"
        )


@router.post("/brevo/contacts/remove-from-list")
def remove_contacts_from_list(
    request: BrevoRemoveContactsFromListRequest,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """
    Remove contacts from a list (without moving them to another list).
    Use this when removing contacts from a list in the lists tab.
    """
    # Get selected org_id from user object (set by get_current_user)
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    
    headers = get_brevo_auth_headers(db, org_id, current_user.id)
    
    try:
        # Remove contacts from the list
        # Brevo API accepts contact IDs in the remove endpoint
        unlink_response = httpx.post(
            f"https://api.brevo.com/v3/contacts/lists/{request.listId}/contacts/remove",
            headers=headers,
            json={"ids": request.contactIds},
            timeout=30.0
        )
        
        if unlink_response.status_code in [204, 200]:
            return {
                "success": True,
                "message": f"Successfully removed {len(request.contactIds)} contact(s) from list {request.listId}"
            }
        else:
            error_data = unlink_response.json() if unlink_response.headers.get("content-type", "").startswith("application/json") else {}
            error_msg = error_data.get("message", f"HTTP {unlink_response.status_code}: {unlink_response.text}")
            raise HTTPException(
                status_code=unlink_response.status_code,
                detail=f"Failed to remove contacts from list: {error_msg}"
            )
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Error removing contacts from list: {str(e)}"
        )


@router.post("/brevo/contacts/create-clients")
def create_clients_from_brevo_contacts(
    request: BrevoCreateClientsFromContactsRequest,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """
    Create client cards from selected Brevo contacts.
    Fetches contact details from Brevo and creates clients in the database.
    """
    # Get selected org_id from user object (set by get_current_user)
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    
    headers = get_brevo_auth_headers(db, org_id, current_user.id)
    
    if not request.contactIds:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="No contact IDs provided"
        )
    
    created_clients = []
    skipped_clients = []
    failed_contacts = []
    
    try:
        # Fetch contact details from Brevo
        for contact_id in request.contactIds:
            try:
                # Get contact details from Brevo
                response = httpx.get(
                    f"https://api.brevo.com/v3/contacts/{contact_id}",
                    headers=headers,
                    timeout=30.0
                )
                
                if response.status_code != 200:
                    error_data = response.json() if response.headers.get("content-type", "").startswith("application/json") else {}
                    error_msg = error_data.get("message", f"HTTP {response.status_code}")
                    failed_contacts.append({"contact_id": contact_id, "error": error_msg})
                    continue
                
                contact_data = response.json()
                
                # Extract email
                email = contact_data.get("email")
                if not email:
                    # Try to get from attributes
                    attributes = contact_data.get("attributes", {})
                    email = attributes.get("EMAIL") or attributes.get("email")
                
                if not email:
                    skipped_clients.append({"contact_id": contact_id, "reason": "No email address"})
                    continue
                
                # Extract name from attributes
                attributes = contact_data.get("attributes", {})
                first_name = attributes.get("FIRSTNAME") or attributes.get("FIRST_NAME") or attributes.get("firstName")
                last_name = attributes.get("LASTNAME") or attributes.get("LAST_NAME") or attributes.get("lastName")
                phone = attributes.get("SMS") or attributes.get("PHONE") or attributes.get("phone")
                
                # Check if client already exists
                # Any email on the profile (primary or merged-in) so combined contacts stay combined.
                existing_client = find_client_by_email(db, org_id, email)
                
                if existing_client:
                    # Merge: Update existing client with Brevo contact data
                    updated_fields = []
                    
                    if first_name and (not existing_client.first_name or existing_client.first_name.strip() == ""):
                        existing_client.first_name = first_name
                        updated_fields.append("first_name")
                    
                    if last_name and (not existing_client.last_name or existing_client.last_name.strip() == ""):
                        existing_client.last_name = last_name
                        updated_fields.append("last_name")
                    
                    if phone and (not existing_client.phone or existing_client.phone.strip() == ""):
                        existing_client.phone = phone
                        updated_fields.append("phone")
                    
                    # Update lifecycle_state to cold_lead if it's currently null or if we want to reset it
                    # Only update if it's not already in a more advanced state
                    if existing_client.lifecycle_state is None or existing_client.lifecycle_state == LifecycleState.ENGAGED:
                        existing_client.lifecycle_state = LifecycleState.ENGAGED
                        if "lifecycle_state" not in updated_fields:
                            updated_fields.append("lifecycle_state")
                    
                    # Add note about merge
                    from datetime import datetime
                    merge_note = f"Merged with Brevo contact (ID: {contact_id}) on {datetime.utcnow().isoformat()}"
                    if updated_fields:
                        merge_note += f". Updated fields: {', '.join(updated_fields)}"
                    
                    # Append to existing notes or create new
                    if existing_client.notes:
                        existing_client.notes = f"{existing_client.notes}\n{merge_note}"
                    else:
                        existing_client.notes = merge_note
                    
                    db.flush()  # Flush to save changes
                    
                    created_clients.append({
                        "contact_id": contact_id,
                        "client_id": str(existing_client.id),
                        "email": email,
                        "merged": True,
                        "updated_fields": updated_fields
                    })
                    continue
                
                # Create new client
                client = Client(
                    org_id=org_id,
                    email=email,
                    first_name=first_name,
                    last_name=last_name,
                    phone=phone,
                    lifecycle_state=LifecycleState.ENGAGED,
                    notes=f"Created from Brevo contact ID: {contact_id}"
                )
                
                db.add(client)
                db.flush()  # Flush to get the ID without committing
                
                created_clients.append({
                    "contact_id": contact_id,
                    "client_id": str(client.id),
                    "email": email,
                    "merged": False
                })
                
            except Exception as e:
                failed_contacts.append({"contact_id": contact_id, "error": str(e)})
                continue
        
        # Commit all created clients at once
        db.commit()
        
        # Count merged vs created
        merged_count = sum(1 for c in created_clients if c.get("merged", False))
        new_count = len(created_clients) - merged_count
        
        message_parts = []
        if new_count > 0:
            message_parts.append(f"Created {new_count} new client(s)")
        if merged_count > 0:
            message_parts.append(f"Merged {merged_count} existing client(s)")
        if skipped_clients:
            message_parts.append(f"Skipped {len(skipped_clients)} contact(s)")
        
        message = ", ".join(message_parts) if message_parts else "No clients processed"
        
        return {
            "success": True,
            "created_count": new_count,
            "merged_count": merged_count,
            "skipped_count": len(skipped_clients),
            "failed_count": len(failed_contacts),
            "total_count": len(request.contactIds),
            "created_clients": created_clients,
            "skipped_clients": skipped_clients,
            "failed_contacts": failed_contacts,
            "message": message
        }
        
    except Exception as e:
        db.rollback()
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Error creating clients: {str(e)}"
        )


# ============================================================================
# BREVO TRANSACTIONAL EMAIL ENDPOINTS
# ============================================================================

@router.post("/brevo/transactional/send", response_model=BrevoSendEmailResponse)
def send_brevo_transactional_email(
    request: BrevoSendEmailRequest,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """
    Send transactional emails to contacts, lists, or direct recipients.
    Supports sending to:
    - Individual contacts (by contactIds)
    - Multiple contacts (by contactIds)
    - Entire lists (by listId)
    - Direct email addresses (by recipients)
    """
    # Get selected org_id from user object (set by get_current_user)
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    
    headers = get_brevo_auth_headers(db, org_id, current_user.id)
    
    try:
        # Collect all recipient emails
        recipient_emails = []
        
        # Option 1: Get emails from contact IDs
        if request.contactIds:
            for contact_id in request.contactIds:
                try:
                    contact_response = httpx.get(
                        f"https://api.brevo.com/v3/contacts/{contact_id}",
                        headers=headers,
                        timeout=10.0
                    )
                    if contact_response.status_code == 200:
                        contact_data = contact_response.json()
                        email = contact_data.get('email')
                        if not email and contact_data.get('attributes'):
                            email = contact_data['attributes'].get('EMAIL') or contact_data['attributes'].get('email')
                        
                        if email:
                            name = None
                            if contact_data.get('attributes'):
                                first_name = contact_data['attributes'].get('FIRSTNAME') or contact_data['attributes'].get('firstName')
                                last_name = contact_data['attributes'].get('LASTNAME') or contact_data['attributes'].get('lastName')
                                if first_name or last_name:
                                    name = f"{first_name or ''} {last_name or ''}".strip()
                            
                            recipient_emails.append({"email": email, "name": name})
                except Exception as e:
                    print(f"[BREVO] Failed to fetch contact {contact_id}: {e}")
                    continue
        
        # Option 2: Get emails from list
        elif request.listId:
            # Fetch all contacts from the list
            offset = 0
            limit = 50
            while True:
                try:
                    list_response = httpx.get(
                        f"https://api.brevo.com/v3/contacts/lists/{request.listId}/contacts",
                        headers=headers,
                        params={"limit": limit, "offset": offset},
                        timeout=30.0
                    )
                    
                    if list_response.status_code != 200:
                        break
                    
                    data = list_response.json()
                    contacts = data.get("contacts", [])
                    
                    if not contacts:
                        break
                    
                    for contact in contacts:
                        email = contact.get('email')
                        if not email and contact.get('attributes'):
                            email = contact['attributes'].get('EMAIL') or contact['attributes'].get('email')
                        
                        if email:
                            name = None
                            if contact.get('attributes'):
                                first_name = contact['attributes'].get('FIRSTNAME') or contact['attributes'].get('firstName')
                                last_name = contact['attributes'].get('LASTNAME') or contact['attributes'].get('lastName')
                                if first_name or last_name:
                                    name = f"{first_name or ''} {last_name or ''}".strip()
                            
                            recipient_emails.append({"email": email, "name": name})
                    
                    # Check if there are more contacts
                    if len(contacts) < limit:
                        break
                    
                    offset += limit
                except Exception as e:
                    print(f"[BREVO] Error fetching list contacts: {e}")
                    break
        
        # Option 3: Use direct recipients
        elif request.recipients:
            recipient_emails = [{"email": r.email, "name": r.name} for r in request.recipients]
        
        else:
            raise HTTPException(
                status_code=400,
                detail="Must specify either contactIds, listId, or recipients"
            )
        
        if not recipient_emails:
            raise HTTPException(
                status_code=400,
                detail="No valid email addresses found for recipients"
            )
        
        # Prepare email payload for Brevo API
        # Brevo supports sending to multiple recipients in a single call
        email_payload = {
            "sender": request.sender,
            "subject": request.subject,
            "to": recipient_emails[:100],  # Brevo limits to 100 recipients per call
        }
        
        # Add content (template or HTML/text)
        if request.templateId:
            email_payload["templateId"] = request.templateId
            if request.params:
                email_payload["params"] = request.params
        else:
            # Plain text is primary; HTML is optional rich fallback (matches product UI)
            if request.textContent:
                email_payload["textContent"] = request.textContent
            if request.htmlContent:
                email_payload["htmlContent"] = request.htmlContent
        
        # Optional fields
        if request.tags:
            email_payload["tags"] = request.tags
        if request.replyTo:
            email_payload["replyTo"] = request.replyTo
        if request.attachments:
            email_payload["attachment"] = request.attachments
        
        # Send email(s) - handle batches if more than 100 recipients via shared helper
        # so the worker and API path stay byte-for-byte identical (single source of truth).
        from app.services.brevo_client import send_email as _brevo_send_email, BrevoSendError

        total_sent = 0
        message_ids = []

        for i in range(0, len(recipient_emails), 100):
            batch_recipients = recipient_emails[i:i + 100]
            try:
                data = _brevo_send_email(
                    headers=headers,
                    sender=email_payload.get("sender"),
                    to=batch_recipients,
                    subject=email_payload.get("subject", ""),
                    html_content=email_payload.get("htmlContent"),
                    text_content=email_payload.get("textContent"),
                    template_id=email_payload.get("templateId"),
                    params=email_payload.get("params"),
                    reply_to=email_payload.get("replyTo"),
                    tags=email_payload.get("tags"),
                    attachments=email_payload.get("attachment"),
                )
            except BrevoSendError as e:
                raise HTTPException(
                    status_code=e.status_code or 500,
                    detail=f"Failed to send email batch: {str(e)}",
                )
            message_id = data.get("messageId") if isinstance(data, dict) else None
            if message_id:
                message_ids.append(message_id)
            total_sent += len(batch_recipients)
        
        return BrevoSendEmailResponse(
            success=True,
            messageId=message_ids[0] if message_ids else None,
            message=f"Successfully sent email to {total_sent} recipient(s)",
            recipientsCount=total_sent
        )
        
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Error sending transactional email: {str(e)}"
        )


@router.get("/brevo/senders")
def get_brevo_senders(
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """
    Get list of verified senders from Brevo account.
    Returns verified email addresses and domains that can be used as senders.
    """
    # Get selected org_id from user object (set by get_current_user)
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    
    headers = get_brevo_auth_headers(db, org_id, current_user.id)
    
    try:
        # Get verified senders
        response = httpx.get(
            "https://api.brevo.com/v3/senders",
            headers=headers,
            timeout=30.0
        )
        
        if response.status_code == 200:
            senders_data = response.json()
            senders = senders_data.get("senders", [])
            
            # Format senders for frontend
            formatted_senders = []
            for sender in senders:
                formatted_senders.append({
                    "id": sender.get("id"),
                    "name": sender.get("name", ""),
                    "email": sender.get("email", ""),
                    "active": sender.get("active", False),
                    "ips": sender.get("ips", []),
                    "domains": sender.get("domains", [])
                })
            
            return {
                "senders": formatted_senders,
                "count": len(formatted_senders)
            }
        else:
            error_data = response.json() if response.headers.get("content-type", "").startswith("application/json") else {}
            error_msg = error_data.get("message", f"HTTP {response.status_code}: {response.text}")
            raise HTTPException(
                status_code=response.status_code,
                detail=f"Failed to fetch senders: {error_msg}"
            )
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Error fetching senders: {str(e)}"
        )


@router.get("/brevo/analytics", response_model=BrevoAnalyticsResponse)
def get_brevo_analytics(
    period: str = Query("30days", description="Statistics period: 7days, 30days, 90days"),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """
    Get Brevo analytics and statistics.
    Fetches campaign statistics, transactional email statistics, and account-level metrics.
    """
    # Get selected org_id from user object (set by get_current_user)
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    
    headers = get_brevo_auth_headers(db, org_id, current_user.id)
    
    try:
        # Initialize response data
        account_stats = BrevoAccountStatistics()
        transactional_stats = BrevoTransactionalStatistics(period=period)
        campaigns_list = []
        
        # 1. Get account-level statistics (contacts, lists)
        try:
            # Get contacts count
            contacts_response = httpx.get(
                "https://api.brevo.com/v3/contacts",
                headers=headers,
                params={"limit": 1},
                timeout=30.0
            )
            if contacts_response.status_code == 200:
                contacts_data = contacts_response.json()
                account_stats.totalContacts = contacts_data.get("count", 0)
        except Exception as e:
            print(f"[BREVO ANALYTICS] Error fetching contacts count: {str(e)}")
        
        try:
            # Get lists count
            lists_response = httpx.get(
                "https://api.brevo.com/v3/contacts/lists",
                headers=headers,
                params={"limit": 1},
                timeout=30.0
            )
            if lists_response.status_code == 200:
                lists_data = lists_response.json()
                account_stats.totalLists = lists_data.get("count", 0)
        except Exception as e:
            print(f"[BREVO ANALYTICS] Error fetching lists count: {str(e)}")
        
        # 2. Get email campaigns and their statistics
        try:
            campaigns_response = httpx.get(
                "https://api.brevo.com/v3/emailCampaigns",
                headers=headers,
                params={"limit": 50, "sort": "desc"},
                timeout=30.0
            )
            if campaigns_response.status_code == 200:
                campaigns_data = campaigns_response.json()
                campaigns = campaigns_data.get("campaigns", [])
                account_stats.totalCampaigns = len(campaigns)
                
                # Get statistics for each campaign
                for campaign in campaigns[:10]:  # Limit to 10 most recent campaigns
                    campaign_id = campaign.get("id")
                    if campaign_id:
                        try:
                            stats_response = httpx.get(
                                f"https://api.brevo.com/v3/emailCampaigns/{campaign_id}/statistics",
                                headers=headers,
                                timeout=30.0
                            )
                            if stats_response.status_code == 200:
                                stats_data = stats_response.json()
                                
                                sent = stats_data.get("globalStats", {}).get("sent", 0)
                                delivered = stats_data.get("globalStats", {}).get("delivered", 0)
                                opened = stats_data.get("globalStats", {}).get("opened", 0)
                                unique_opens = stats_data.get("globalStats", {}).get("uniqueOpens", 0)
                                clicked = stats_data.get("globalStats", {}).get("clicks", 0)
                                unique_clicks = stats_data.get("globalStats", {}).get("uniqueClicks", 0)
                                bounced = stats_data.get("globalStats", {}).get("bounces", 0)
                                unsubscribed = stats_data.get("globalStats", {}).get("unsubscribed", 0)
                                spam_reports = stats_data.get("globalStats", {}).get("spamReports", 0)
                                
                                # Calculate rates
                                open_rate = (unique_opens / sent * 100) if sent > 0 else 0.0
                                click_rate = (unique_clicks / sent * 100) if sent > 0 else 0.0
                                bounce_rate = (bounced / sent * 100) if sent > 0 else 0.0
                                
                                campaign_stats = BrevoCampaignStatistics(
                                    campaignId=campaign_id,
                                    campaignName=campaign.get("name", ""),
                                    sent=sent,
                                    delivered=delivered,
                                    opened=opened,
                                    uniqueOpens=unique_opens,
                                    clicked=clicked,
                                    uniqueClicks=unique_clicks,
                                    bounced=bounced,
                                    unsubscribed=unsubscribed,
                                    spamReports=spam_reports,
                                    openRate=round(open_rate, 2),
                                    clickRate=round(click_rate, 2),
                                    bounceRate=round(bounce_rate, 2),
                                    createdAt=campaign.get("createdAt")
                                )
                                campaigns_list.append(campaign_stats)
                                
                                # Aggregate to account stats
                                account_stats.totalSent += sent
                                account_stats.totalDelivered += delivered
                                account_stats.totalOpened += opened
                                account_stats.totalClicked += clicked
                                account_stats.totalBounced += bounced
                                account_stats.totalUnsubscribed += unsubscribed
                        except Exception as e:
                            print(f"[BREVO ANALYTICS] Error fetching stats for campaign {campaign_id}: {str(e)}")
                            continue
        except Exception as e:
            print(f"[BREVO ANALYTICS] Error fetching campaigns: {str(e)}")
        
        # 3. Get transactional email statistics
        try:
            # Try to get transactional statistics
            # Note: Brevo API may have different endpoints for transactional stats
            # This is a common pattern, but may need adjustment based on actual API
            transactional_response = httpx.get(
                "https://api.brevo.com/v3/smtp/statistics",
                headers=headers,
                params={"days": period.replace("days", "") if period.endswith("days") else "30"},
                timeout=30.0
            )
            if transactional_response.status_code == 200:
                trans_data = transactional_response.json()
                
                # Brevo transactional stats structure may vary
                # Adjust based on actual API response
                transactional_stats.sent = trans_data.get("sent", 0)
                transactional_stats.delivered = trans_data.get("delivered", 0)
                transactional_stats.opened = trans_data.get("opened", 0)
                transactional_stats.uniqueOpens = trans_data.get("uniqueOpens", 0)
                transactional_stats.clicked = trans_data.get("clicked", 0)
                transactional_stats.uniqueClicks = trans_data.get("uniqueClicks", 0)
                transactional_stats.bounced = trans_data.get("bounced", 0)
                transactional_stats.spamReports = trans_data.get("spamReports", 0)
                
                # Calculate rates
                if transactional_stats.sent > 0:
                    transactional_stats.openRate = round((transactional_stats.uniqueOpens / transactional_stats.sent) * 100, 2)
                    transactional_stats.clickRate = round((transactional_stats.uniqueClicks / transactional_stats.sent) * 100, 2)
                    transactional_stats.bounceRate = round((transactional_stats.bounced / transactional_stats.sent) * 100, 2)
        except Exception as e:
            print(f"[BREVO ANALYTICS] Error fetching transactional statistics: {str(e)}")
            # Transactional stats endpoint may not exist or have different structure
            # Continue without failing
        
        # Calculate overall rates for account stats
        if account_stats.totalSent > 0:
            account_stats.overallOpenRate = round((account_stats.totalOpened / account_stats.totalSent) * 100, 2)
            account_stats.overallClickRate = round((account_stats.totalClicked / account_stats.totalSent) * 100, 2)
            account_stats.overallBounceRate = round((account_stats.totalBounced / account_stats.totalSent) * 100, 2)
        
        return BrevoAnalyticsResponse(
            account=account_stats,
            transactional=transactional_stats,
            campaigns=campaigns_list,
            lastUpdated=datetime.utcnow().isoformat(),
            period=period
        )
        
    except HTTPException:
        raise
    except Exception as e:
        print(f"[BREVO ANALYTICS] Unexpected error: {str(e)}")
        raise HTTPException(
            status_code=500,
            detail=f"Error fetching Brevo analytics: {str(e)}"
        )


@router.get("/calendar/upcoming-summary", response_model=CalendarNotificationsSummary)
def get_calendar_upcoming_summary(
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """
    Get summary of upcoming calendar appointments with comparisons.
    Works with both Cal.com and Calendly.
    Returns:
    - Count of upcoming appointments
    - Comparison with last week and last month
    - Details of the most upcoming appointment
    """
    from sqlalchemy import text
    
    # Get selected org_id from user object (set by get_current_user)
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    
    print(f"[CALENDAR SUMMARY] Request from user {current_user.id}, org {org_id}")
    
    # Check which calendar provider is connected (use selected org from token)
    calcom_result = db.execute(
        text("""
            SELECT id FROM oauth_tokens 
            WHERE provider = 'calcom'::oauthprovider
            AND org_id = :org_id 
            LIMIT 1
        """),
        {"org_id": org_id}
    ).first()
    
    calendly_result = db.execute(
        text("""
            SELECT id FROM oauth_tokens 
            WHERE provider = 'calendly'::oauthprovider
            AND org_id = :org_id 
            LIMIT 1
        """),
        {"org_id": org_id}
    ).first()
    
    print(f"[CALENDAR SUMMARY] Cal.com connected: {calcom_result is not None}")
    print(f"[CALENDAR SUMMARY] Calendly connected: {calendly_result is not None}")
    
    provider = None
    if calcom_result:
        provider = "calcom"
    elif calendly_result:
        provider = "calendly"
    
    if not provider:
        # No calendar provider connected
        print(f"[CALENDAR SUMMARY] No calendar provider connected, returning empty summary")
        return CalendarNotificationsSummary(
            upcoming_count=0,
            last_week_count=0,
            last_month_count=0,
            last_week_percentage_change=None,
            last_month_percentage_change=None,
            show_up_rate=None,
            most_upcoming=None,
            provider=None,
            connected=False
        )
    
    try:
        from datetime import timezone
        # Use timezone-aware datetime for proper comparisons
        now = datetime.now(timezone.utc)
        one_week_ago = now - timedelta(days=7)
        one_month_ago = now - timedelta(days=30)
        one_week_before_that = one_week_ago - timedelta(days=7)
        one_month_before_that = one_month_ago - timedelta(days=30)
        
        print(f"[CALENDAR SUMMARY] Date ranges (UTC):")
        print(f"  - Now: {now}")
        print(f"  - One week ago: {one_week_ago}")
        print(f"  - One month ago: {one_month_ago}")
        print(f"  - One week before that: {one_week_before_that}")
        print(f"  - One month before that: {one_month_before_that}")
        
        # Fetch appointments based on provider - use same logic as existing endpoints
        all_bookings = []
        
        if provider == "calcom":
            from app.services.calcom_bookings_client import fetch_all_calcom_bookings

            headers = get_calcom_auth_headers(db, org_id, current_user.id)
            access_token = headers["Authorization"].replace("Bearer ", "", 1).strip()
            try:
                raw_bookings = fetch_all_calcom_bookings(access_token, timeout=15.0)
            except Exception as e:
                print(f"[CALENDAR SUMMARY] Cal.com fetch error: {e}")
                raw_bookings = []

            print(f"[CALENDAR SUMMARY] Total Cal.com bookings fetched: {len(raw_bookings)}")

            for booking in raw_bookings:
                try:
                    start_str = booking.get("start") or booking.get("startTime")
                    if not start_str:
                        continue

                    start_time = datetime.fromisoformat(start_str.replace('Z', '+00:00'))
                    booking_id = str(booking.get("uid") or booking.get("id") or "")

                    all_bookings.append({
                        "id": booking_id,
                        "title": booking.get("title") or (booking.get("eventType") or {}).get("title") or "Untitled Event",
                        "start_time": start_str,
                        "end_time": booking.get("end") or booking.get("endTime"),
                        "link": f"https://cal.com/bookings/{booking.get('uid', booking.get('id'))}",
                        "attendees": booking.get("attendees", []),
                        "location": booking.get("location"),
                        "start_datetime": start_time,
                        "status": booking.get("status"),
                        "absentHost": booking.get("absentHost"),
                    })
                except Exception as e:
                    print(f"[CALENDAR SUMMARY] Error parsing Cal.com booking: {e}")
                    continue
        
        else:  # calendly
            from app.services.calendar_booking_time import format_calendly_api_time

            headers, stored_user_uri = get_calendly_auth_headers(db, org_id, current_user.id)
            
            if not stored_user_uri:
                # Fetch user URI if not stored
                user_info_response = httpx.get(
                    "https://api.calendly.com/users/me",
                    headers=headers,
                    timeout=10.0  # Restored original timeout
                )
                if user_info_response.status_code == 200:
                    user_info = user_info_response.json()
                    stored_user_uri = user_info.get("resource", {}).get("uri")
            
            if not stored_user_uri:
                raise HTTPException(
                    status_code=500,
                    detail="Failed to get user URI from Calendly"
                )
            
            # Fetch scheduled events with pagination (microsecond timestamps on page 1)
            page_token = None
            count = 100
            max_pages = 5
            now_utc = datetime.now(timezone.utc)
            min_start = format_calendly_api_time(now_utc - timedelta(days=365))
            max_start = format_calendly_api_time(now_utc + timedelta(days=365))

            for page_num in range(max_pages):
                if page_num == 0:
                    params = {
                        "count": count,
                        "sort": "start_time:asc",
                        "user": stored_user_uri,
                        "min_start_time": min_start,
                        "max_start_time": max_start,
                    }
                elif page_token:
                    params = {"count": count, "page_token": page_token}
                else:
                    break
                
                print(f"[CALENDAR SUMMARY] Fetching Calendly events: page={page_num + 1}")
                try:
                    response = httpx.get(
                        "https://api.calendly.com/scheduled_events",
                        headers=headers,
                        params=params,
                        timeout=10.0  # Restored original timeout
                    )
                except httpx.TimeoutException:
                    print(f"[CALENDAR SUMMARY] Calendly API timeout at page={page_num + 1}")
                    break
                except Exception as e:
                    print(f"[CALENDAR SUMMARY] Calendly API error: {str(e)}")
                    break
                
                if response.status_code != 200:
                    print(f"[CALENDAR SUMMARY] Calendly API error: {response.status_code}")
                    break
                
                api_response = response.json()
                events_data = api_response.get("collection", [])
                print(f"[CALENDAR SUMMARY] Fetched {len(events_data)} Calendly events")
                
                if not events_data:
                    break
                
                # Parse events using same logic as get_calendly_scheduled_events
                for event in events_data:
                    try:
                        start_str = event.get("start_time")
                        if not start_str:
                            continue
                        
                        # Parse the start time
                        start_time = datetime.fromisoformat(start_str.replace('Z', '+00:00'))
                        
                        # Create unique ID for deduplication
                        event_uri = event.get("uri", "")
                        event_id = event_uri.split("/")[-1] if event_uri else None
                        
                        all_bookings.append({
                            "id": event_id,
                            "title": event.get("name") or "Untitled Event",
                            "start_time": start_str,
                            "end_time": event.get("end_time"),
                            "link": event_uri,
                            "attendees": [],  # Would need separate API call for invitees
                            "location": event.get("location", {}).get("location") if isinstance(event.get("location"), dict) else event.get("location"),
                            "start_datetime": start_time,  # Store parsed datetime for filtering
                            "status": event.get("status"),  # active | canceled (for show-up rate)
                        })
                    except Exception as e:
                        print(f"[CALENDAR SUMMARY] Error parsing Calendly event: {e}")
                        import traceback
                        traceback.print_exc()
                        continue
                
                # Check for next page
                pagination = api_response.get("pagination", {})
                page_token = pagination.get("next_page_token")
                if not page_token:
                    break
            
            print(f"[CALENDAR SUMMARY] Total Calendly events fetched: {len(all_bookings)}")
        
        # Fetch only manual check-ins from database (exclude calcom/calendly - those are already
        # in all_bookings from the API; including them would show duplicates)
        from app.models.client_checkin import ClientCheckIn
        from sqlalchemy.orm import joinedload, defer
        # Defer optional columns so this works when migration 029 (is_sales_call/sale_closed) is not yet applied
        manual_check_ins = db.query(ClientCheckIn).options(
            joinedload(ClientCheckIn.client),
            defer(ClientCheckIn.is_sales_call),
            defer(ClientCheckIn.sale_closed),
        ).filter(
            ClientCheckIn.org_id == org_id,
            ClientCheckIn.provider == "manual",
            ClientCheckIn.completed == False,
            ClientCheckIn.cancelled == False,
            ClientCheckIn.no_show == False
        ).order_by(ClientCheckIn.start_time).all()
        
        print(f"[CALENDAR SUMMARY] Found {len(manual_check_ins)} manual check-ins")
        
        # Convert manual check-ins to booking format
        for check_in in manual_check_ins:
            if check_in.start_time:
                start_time_aware = check_in.start_time
                if start_time_aware.tzinfo is None:
                    from datetime import timezone
                    start_time_aware = start_time_aware.replace(tzinfo=timezone.utc)
                
                # Get client name if available
                client_name = None
                if check_in.client:
                    client_name = f"{check_in.client.first_name or ''} {check_in.client.last_name or ''}".strip()
                    if not client_name:
                        client_name = check_in.client.email
                elif check_in.attendee_name:
                    client_name = check_in.attendee_name
                
                all_bookings.append({
                    "id": f"manual_{check_in.id}",
                    "title": check_in.title or "Manual Check-In",
                    "start_time": check_in.start_time.isoformat(),
                    "end_time": check_in.end_time.isoformat() if check_in.end_time else None,
                    "link": None,  # Manual check-ins don't have external links
                    "attendees": [{"email": check_in.attendee_email, "name": check_in.attendee_name}] if check_in.attendee_email else [],
                    "location": check_in.location or check_in.meeting_url,
                    "start_datetime": start_time_aware,
                    "provider": "manual",
                    "client_name": client_name
                })
        
        print(f"[CALENDAR SUMMARY] Total bookings (including manual): {len(all_bookings)}")
        
        # Deduplicate bookings by ID (in case we fetched duplicates)
        seen_ids = set()
        unique_bookings = []
        for booking in all_bookings:
            booking_id = booking.get("id")
            if booking_id and booking_id not in seen_ids:
                seen_ids.add(booking_id)
                unique_bookings.append(booking)
            elif not booking_id:
                # If no ID, use start_time as fallback
                unique_bookings.append(booking)
        
        print(f"[CALENDAR SUMMARY] Unique bookings after deduplication: {len(unique_bookings)}")
        
        # Filter bookings by date ranges using the stored datetime
        upcoming_bookings = []
        last_week_bookings = []
        last_month_bookings = []
        last_week_previous_period = []
        last_month_previous_period = []
        
        for booking in unique_bookings:
            try:
                # Use the stored datetime if available, otherwise parse
                start_time = booking.get("start_datetime")
                if not start_time:
                    start_time = datetime.fromisoformat(booking["start_time"].replace('Z', '+00:00'))
                
                # Make timezone-aware if needed
                if start_time.tzinfo is None:
                    from datetime import timezone
                    start_time = start_time.replace(tzinfo=timezone.utc)
                
                # Upcoming (from now onwards)
                if start_time >= now:
                    # Terminal notifications should not include cancelled appointments.
                    # Manual check-ins are already filtered to exclude cancelled/no-show above.
                    booking_provider = booking.get("provider")
                    booking_status = booking.get("status")
                    is_cancelled = False

                    if booking_provider != "manual":
                        if provider == "calcom":
                            is_cancelled = booking_status in {"cancelled", "rejected"}
                        elif provider == "calendly":
                            is_cancelled = booking_status in {"canceled", "cancelled"}

                    if not is_cancelled:
                        upcoming_bookings.append(booking)
                
                # Last week (7 days ago to now)
                if one_week_ago <= start_time < now:
                    last_week_bookings.append(booking)
                
                # Last month (30 days ago to now)
                if one_month_ago <= start_time < now:
                    last_month_bookings.append(booking)
                
                # Previous week (for comparison)
                if one_week_before_that <= start_time < one_week_ago:
                    last_week_previous_period.append(booking)
                
                # Previous month (for comparison)
                if one_month_before_that <= start_time < one_month_ago:
                    last_month_previous_period.append(booking)
            except Exception as e:
                print(f"[CALENDAR SUMMARY] Error filtering booking: {e}")
                import traceback
                traceback.print_exc()
                continue
        
        print(f"[CALENDAR SUMMARY] Filtered counts:")
        print(f"  - Upcoming: {len(upcoming_bookings)}")
        print(f"  - Last week: {len(last_week_bookings)}")
        print(f"  - Last month: {len(last_month_bookings)}")
        print(f"  - Previous week: {len(last_week_previous_period)}")
        print(f"  - Previous month: {len(last_month_previous_period)}")
        
        # Calculate percentage changes
        last_week_change = None
        if len(last_week_previous_period) > 0:
            change = ((len(last_week_bookings) - len(last_week_previous_period)) / len(last_week_previous_period)) * 100
            last_week_change = round(change, 1)
        elif len(last_week_bookings) > 0:
            last_week_change = 100.0  # 100% increase (from 0)
        
        last_month_change = None
        if len(last_month_previous_period) > 0:
            change = ((len(last_month_bookings) - len(last_month_previous_period)) / len(last_month_previous_period)) * 100
            last_month_change = round(change, 1)
        elif len(last_month_bookings) > 0:
            last_month_change = 100.0  # 100% increase (from 0)
        
        # Show-up rate: past sales calls (last 30 days), excluding cancellations.
        # Only no-shows reduce the rate — other event types are out of scope.
        show_up_rate = None
        try:
            from app.api import admin as admin_api

            now_naive = now.replace(tzinfo=None) if now.tzinfo else now
            one_month_ago_naive = one_month_ago.replace(tzinfo=None) if one_month_ago.tzinfo else one_month_ago
            show_up_rate = admin_api._org_sales_call_rates(
                db, org_id, one_month_ago_naive, now_naive, now_naive
            )["show_up_rate_pct"]
        except Exception as show_up_err:
            print(f"[CALENDAR SUMMARY] Could not compute sales-call show-up rate: {show_up_err}")
        
        # Sort all upcoming bookings by start_time
        upcoming_bookings.sort(key=lambda b: b.get("start_datetime") or datetime.fromisoformat(b["start_time"].replace('Z', '+00:00')))
        
        # Find most upcoming appointment and get up to 3 upcoming appointments
        most_upcoming = None
        upcoming_appointments_list = []
        
        if upcoming_bookings:
            # Get up to 3 upcoming appointments
            top_upcoming = upcoming_bookings[:2]
            
            for booking in top_upcoming:
                appointment = CalendarUpcomingAppointment(
                    id=booking.get("id"),
                    title=booking.get("title", "Untitled Event"),
                    start_time=booking.get("start_time"),
                    end_time=booking.get("end_time"),
                    link=booking.get("link"),
                    provider=booking.get("provider", provider),  # Use booking's provider (could be "manual")
                    attendees=booking.get("attendees"),
                    location=booking.get("location"),
                    client_name=booking.get("client_name")  # Include client name for manual check-ins
                )
                upcoming_appointments_list.append(appointment)
            
            # Most upcoming is the first one
            most_upcoming = upcoming_appointments_list[0] if upcoming_appointments_list else None
        
        result = CalendarNotificationsSummary(
            upcoming_count=len(upcoming_bookings),
            last_week_count=len(last_week_bookings),
            last_month_count=len(last_month_bookings),
            last_week_percentage_change=last_week_change,
            last_month_percentage_change=last_month_change,
            show_up_rate=show_up_rate,
            most_upcoming=most_upcoming,
            upcoming_appointments=upcoming_appointments_list if upcoming_appointments_list else None,
            provider=provider,
            connected=True
        )
        
        print(f"[CALENDAR SUMMARY] Returning summary:")
        print(f"  - Upcoming: {result.upcoming_count}")
        print(f"  - Last week: {result.last_week_count} ({result.last_week_percentage_change}% change)")
        print(f"  - Last month: {result.last_month_count} ({result.last_month_percentage_change}% change)")
        print(f"  - Most upcoming: {result.most_upcoming.title if result.most_upcoming else 'None'}")
        
        return result
        
    except HTTPException:
        raise
    except Exception as e:
        print(f"[CALENDAR SUMMARY] Error: {str(e)}")
        import traceback
        traceback.print_exc()
        raise HTTPException(
            status_code=500,
            detail=f"Error fetching calendar summary: {str(e)}"
        )


@router.get("/calendar/manual-events")
def get_calendar_manual_events(
    start: str,
    end: str,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """
    Return manual check-ins for the org within the given date range (start/end as YYYY-MM-DD).
    Used by the calendar grid to show manual bookings alongside Cal.com/Calendly events.
    """
    from sqlalchemy.orm import joinedload
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    try:
        start_dt = datetime.fromisoformat(start + "T00:00:00").replace(tzinfo=None)
        end_dt = datetime.fromisoformat(end + "T23:59:59").replace(tzinfo=None)
    except ValueError:
        raise HTTPException(status_code=400, detail="start and end must be YYYY-MM-DD")
    from datetime import timezone
    start_dt = start_dt.replace(tzinfo=timezone.utc)
    end_dt = end_dt.replace(tzinfo=timezone.utc)
    manual_check_ins = db.query(ClientCheckIn).options(
        joinedload(ClientCheckIn.client),
    ).filter(
        ClientCheckIn.org_id == org_id,
        ClientCheckIn.provider == "manual",
        ClientCheckIn.start_time >= start_dt,
        ClientCheckIn.start_time <= end_dt,
    ).order_by(ClientCheckIn.start_time).all()
    out = []
    for check_in in manual_check_ins:
        client_name = None
        if check_in.client:
            client_name = f"{check_in.client.first_name or ''} {check_in.client.last_name or ''}".strip() or check_in.client.email
        elif check_in.attendee_name:
            client_name = check_in.attendee_name
        out.append({
            "id": f"manual_{check_in.id}",
            "title": check_in.title or "Manual Check-In",
            "start_time": check_in.start_time.isoformat() if check_in.start_time else None,
            "end_time": check_in.end_time.isoformat() if check_in.end_time else None,
            "provider": "manual",
            "is_sales_call": getattr(check_in, "is_sales_call", False),
            "sale_closed": getattr(check_in, "sale_closed", None),
            "completed": check_in.completed,
            "cancelled": check_in.cancelled,
            "no_show": getattr(check_in, "no_show", False),
            "client_name": client_name,
        })
    return out


def _calcom_uid_from_raw(raw_event_data: Optional[str]) -> Optional[str]:
    if not raw_event_data:
        return None
    try:
        d = json.loads(raw_event_data)
        if not isinstance(d, dict):
            return None
        u = d.get("uid")
        return str(u) if u else None
    except Exception:
        return None


def _calendar_row_display_status(ci: ClientCheckIn, now_utc: datetime) -> str:
    """Human-readable status for calendar UI (aligned with synced check-in flags)."""
    from app.services.calendar_booking_time import check_in_is_upcoming

    if ci.cancelled:
        return "cancelled"
    if getattr(ci, "no_show", False):
        return "no_show"
    if check_in_is_upcoming(ci, now_utc):
        return "confirmed"
    return "completed"


@router.get("/calendar/trend-summary")
def get_calendar_trend_summary(
    scope: Optional[str] = Query(
        None,
        description="Window preset: mtd (UTC month-to-date) or all (all recorded history).",
    ),
    range_days: Optional[int] = Query(
        None,
        ge=1,
        le=365,
        description="Rolling day window when scope is omitted (e.g. 30).",
    ),
    start: Optional[str] = Query(None, description="Inclusive org-local YYYY-MM-DD; with `end`, overrides scope/range."),
    end: Optional[str] = Query(None),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """
    Scoped calendar KPIs from synced check-ins (full DB scan — not limited to recent-bookings cap).
    Show-up: past sales calls in window that are not no-shows / all past sales calls (cancellations excluded).
    """
    from app.schemas.calendar_metrics import CalendarTrendSummaryResponse
    from app.services.calendar_trend_summary import compute_calendar_trend_summary

    if scope is not None and scope not in ("mtd", "all"):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="scope must be mtd or all",
        )
    if scope is None and range_days is None:
        range_days = 30

    org_id = getattr(current_user, "selected_org_id", current_user.org_id)
    from app.services.date_window import explicit_window

    payload = compute_calendar_trend_summary(
        db,
        org_id,
        scope=scope,
        range_days=range_days,
        window=explicit_window(db, org_id, start, end),
    )
    return CalendarTrendSummaryResponse(**payload)


@router.get("/calendar/last-updated")
def get_calendar_last_updated(
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """
    Lightweight marker for when Cal.com / Calendly / GHL check-ins last changed (webhook or sync).
    Terminal polls this to refetch bookings, KPIs, and trend charts without a manual refresh.
    """
    org_id = getattr(current_user, "selected_org_id", current_user.org_id)
    latest = (
        db.query(func.max(ClientCheckIn.updated_at))
        .filter(
            ClientCheckIn.org_id == org_id,
            ClientCheckIn.provider.in_(["calcom", "calendly", "ghl"]),
        )
        .scalar()
    )
    if latest is None:
        return {"last_updated": None, "last_updated_ms": None}

    if latest.tzinfo is None:
        latest = latest.replace(tzinfo=timezone.utc)
    ms = int(latest.timestamp() * 1000)
    return {"last_updated": latest.isoformat().replace("+00:00", "Z"), "last_updated_ms": ms}


def _serialize_calendar_row(ci: ClientCheckIn, now: datetime) -> Dict[str, Any]:
    """One calendar row as the Calendar tab and Home bookings read it."""
    from app.services.checkin_sync import is_calendar_placeholder_email

    client_name = None
    attendee_email = ci.attendee_email
    if ci.client:
        if is_calendar_placeholder_email(ci.client.email):
            client_name = (ci.attendee_name or ci.title or "Calendar event").strip() or "Calendar event"
            attendee_email = None
        else:
            client_name = (
                f"{ci.client.first_name or ''} {ci.client.last_name or ''}".strip() or ci.client.email
            )
    calcom_uid = _calcom_uid_from_raw(getattr(ci, "raw_event_data", None))
    return {
        "id": str(ci.id),
        "provider": ci.provider,
        "event_id": ci.event_id,
        "event_uri": ci.event_uri,
        "client_id": str(ci.client_id),
        "client_name": client_name,
        "title": ci.title,
        "start_time": ci.start_time.isoformat() if ci.start_time else None,
        "end_time": ci.end_time.isoformat() if ci.end_time else None,
        "location": ci.location,
        "meeting_url": ci.meeting_url,
        "attendee_email": attendee_email,
        "attendee_name": ci.attendee_name,
        "completed": ci.completed,
        "cancelled": ci.cancelled,
        "no_show": getattr(ci, "no_show", False),
        "is_sales_call": getattr(ci, "is_sales_call", False),
        "sale_closed": getattr(ci, "sale_closed", None),
        "display_status": _calendar_row_display_status(ci, now),
        "calcom_uid": calcom_uid,
        "color": getattr(ci, "color", None),
    }


# Colours a custom event may use; the frontend maps each key to its swatch.
CALENDAR_EVENT_COLORS = frozenset({"purple", "blue", "teal", "green", "amber", "orange", "red", "pink", "gray"})


def _clean_event_color(color: Optional[str]) -> Optional[str]:
    if color is None or color == "":
        return None
    key = str(color).strip().lower()
    if key not in CALENDAR_EVENT_COLORS:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Pick one of the calendar colours.")
    return key


# Longest range one request may ask for: a month view is at most 42 days.
CALENDAR_EVENTS_MAX_DAYS = 62
CALENDAR_EVENTS_MAX_ROWS = 2000


@router.get("/calendar/events")
def get_calendar_events(
    start: str = Query(..., description="ISO datetime; rows ending on or after this instant."),
    end: str = Query(..., description="ISO datetime; rows starting before this instant."),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Every booking that overlaps [start, end), for the Calendar tab's week, month and list views.

    Reads `client_check_ins` (Cal.com, Calendly, GHL and manual) in one joined query, so the
    tab, Home and the client drawer all show the same rows.
    """
    from datetime import timezone
    from sqlalchemy.orm import joinedload
    from app.services.calendar_booking_time import effective_end_sql_expression, parse_utc_instant

    try:
        start_dt = parse_utc_instant(start)
        end_dt = parse_utc_instant(end)
    except (ValueError, TypeError):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="start and end must be ISO-8601 datetimes.",
        )
    if end_dt <= start_dt:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="end must be after start.")
    if end_dt - start_dt > timedelta(days=CALENDAR_EVENTS_MAX_DAYS):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Range may span at most {CALENDAR_EVENTS_MAX_DAYS} days.",
        )

    org_id = getattr(current_user, "selected_org_id", current_user.org_id)
    rows = (
        db.query(ClientCheckIn)
        .options(joinedload(ClientCheckIn.client))
        .filter(
            ClientCheckIn.org_id == org_id,
            ClientCheckIn.provider.in_(["calcom", "calendly", "ghl", "manual"]),
            ClientCheckIn.start_time < end_dt,
            effective_end_sql_expression() >= start_dt,
        )
        .order_by(ClientCheckIn.start_time.asc())
        .limit(CALENDAR_EVENTS_MAX_ROWS + 1)
        .all()
    )
    truncated = len(rows) > CALENDAR_EVENTS_MAX_ROWS
    now = datetime.now(timezone.utc)
    return {
        "server_time": now.isoformat(),
        "start": start_dt.isoformat(),
        "end": end_dt.isoformat(),
        "truncated": truncated,
        "events": [_serialize_calendar_row(ci, now) for ci in rows[:CALENDAR_EVENTS_MAX_ROWS]],
    }


@router.post("/calendar/events")
def create_calendar_event(
    title: str = Body(..., embed=True),
    start: str = Body(..., embed=True, description="ISO-8601 start."),
    end: str = Body(..., embed=True, description="ISO-8601 end, after start."),
    client_id: Optional[str] = Body(None, embed=True),
    is_sales_call: bool = Body(False, embed=True),
    color: Optional[str] = Body(None, embed=True),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Create a custom (manual) event from the Calendar tab.

    With ``client_id`` it is that client's manual check-in; without one it is held by the
    org's calendar placeholder client, the same holder synced events without an attendee use.
    """
    from app.api.clients.checkins import create_manual_check_in
    from app.services.calendar_booking_time import parse_utc_instant
    from app.services.checkin_sync import get_or_create_calendar_placeholder_client

    clean_title = (title or "").strip()
    if not clean_title:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Give the event a title.")
    if len(clean_title) > 255:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Title is too long.")
    try:
        start_dt = parse_utc_instant(start)
        end_dt = parse_utc_instant(end)
    except (ValueError, TypeError, AttributeError):
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="start and end must be ISO-8601 datetimes.")
    if end_dt <= start_dt:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="End time must be after the start time.")
    if end_dt - start_dt > timedelta(days=1):
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="An event can last at most 24 hours.")
    clean_color = _clean_event_color(color)

    org_id = getattr(current_user, "selected_org_id", current_user.org_id)
    if client_id:
        from app.services.checkin_sync import is_calendar_placeholder_email

        try:
            lead = (
                db.query(Client)
                .filter(Client.id == uuid.UUID(str(client_id)), Client.org_id == org_id)
                .first()
            )
        except ValueError:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Invalid client ID format")
        if lead is None:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Client not found")
        if is_calendar_placeholder_email(lead.email):
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Pick a real lead, or leave the lead empty.")
        holder_id = str(client_id)
    else:
        holder_id = str(get_or_create_calendar_placeholder_client(db, org_id).id)
        db.commit()

    created = create_manual_check_in(
        client_id=holder_id,
        title=clean_title,
        start_time=start_dt.isoformat(),
        end_time=end_dt.isoformat(),
        completed=False,
        cancelled=False,
        no_show=False,
        # A sales call needs a lead; without one the placeholder's pipeline card would move.
        is_sales_call=bool(is_sales_call) and bool(client_id),
        sale_closed=None,
        db=db,
        current_user=current_user,
    )
    row = (
        db.query(ClientCheckIn)
        .filter(ClientCheckIn.id == uuid.UUID(created["id"]), ClientCheckIn.org_id == org_id)
        .first()
    )
    if row is not None and (clean_color or not client_id):
        if not client_id:
            # Not a meeting with the placeholder: keep its name off the event.
            row.attendee_name = None
            row.attendee_email = ""
        row.color = clean_color
        db.commit()
        db.refresh(row)
    return {"event": _serialize_calendar_row(row, datetime.now(timezone.utc))}


@router.patch("/calendar/events/{check_in_id}/color")
def set_calendar_event_color(
    check_in_id: str,
    color: Optional[str] = Body(None, embed=True, description="Palette key, or null for the default colours."),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Change a custom (manual) event's colour. Synced bookings keep their status colours."""
    try:
        row_id = uuid.UUID(check_in_id)
    except ValueError:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Invalid event id.")
    org_id = getattr(current_user, "selected_org_id", current_user.org_id)
    clean_color = _clean_event_color(color)
    row = (
        db.query(ClientCheckIn)
        .filter(ClientCheckIn.id == row_id, ClientCheckIn.org_id == org_id)
        .first()
    )
    if row is None:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Event not found.")
    if row.provider != "manual":
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Only events created in Sweep can have a colour.",
        )
    row.color = clean_color
    db.commit()
    db.refresh(row)
    return {"event": _serialize_calendar_row(row, datetime.now(timezone.utc))}


@router.post("/calendar/events/move")
def move_calendar_event(
    check_in_id: str = Body(..., embed=True),
    start: str = Body(..., embed=True, description="New start, ISO-8601. The booking keeps its length."),
    reason: Optional[str] = Body(None, embed=True),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Move a manual or Cal.com booking to a new start time (Calendar tab drag, client drawer).

    Cal.com bookings are rescheduled in Cal.com, which emails the attendees; the client asks
    the user to confirm before calling this for one.
    """
    from app.services.calcom_auth import get_calcom_access_token
    from app.services.calendar_booking_time import parse_utc_instant
    from app.services.calendar_move import CalendarMoveError, move_calendar_booking

    try:
        check_in_uuid = uuid.UUID(str(check_in_id))
    except ValueError:
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="Invalid booking id.")
    try:
        new_start = parse_utc_instant(start)
    except (ValueError, TypeError, AttributeError):
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="start must be an ISO-8601 datetime.")

    org_id = getattr(current_user, "selected_org_id", current_user.org_id)
    try:
        row = move_calendar_booking(
            db,
            org_id=org_id,
            check_in_id=check_in_uuid,
            new_start=new_start,
            access_token_getter=lambda: get_calcom_access_token(db, org_id, current_user.id),
            reason=reason,
        )
    except CalendarMoveError as exc:
        # Raised before anything is written, so there is nothing to roll back.
        raise HTTPException(status_code=exc.status_code, detail=exc.message)
    return {"event": _serialize_calendar_row(row, datetime.now(timezone.utc))}


@router.get("/calendar/synced-bookings")
def get_calendar_synced_bookings(
    upcoming_limit: int = Query(100, ge=1, le=500),
    past_limit: int = Query(100, ge=1, le=500),
    past_since: Optional[str] = Query(
        None,
        description="ISO datetime — only return past rows with start_time on or after this instant.",
    ),
    past_until: Optional[str] = Query(
        None,
        description="ISO datetime — only return past rows ending before this instant (date-range filter end).",
    ),
    provider: Optional[str] = Query(
        None,
        description="If set, only rows for this provider (calcom, calendly, or ghl). Omit to return all.",
    ),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """
    Canonical calendar rows from `client_check_ins` (Cal.com / Calendly / GHL) after sync.
    Use this for the Calendar tab instead of calling provider list APIs directly, so UI matches
    sales flags, close-rate data, and manual edits. Run `POST /clients/check-ins/sync` to refresh.
    """
    from sqlalchemy.orm import joinedload
    from datetime import timezone
    from app.services.calendar_booking_time import effective_end_sql_expression, parse_utc_instant

    org_id = getattr(current_user, "selected_org_id", current_user.org_id)
    now = datetime.now(timezone.utc)
    effective_end = effective_end_sql_expression()

    if provider is not None:
        p = provider.strip().lower()
        if p not in ("calcom", "calendly", "ghl"):
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="provider must be calcom, calendly, or ghl",
            )
        provider_filter = p
    else:
        provider_filter = None

    base = (
        db.query(ClientCheckIn)
        .options(joinedload(ClientCheckIn.client))
        .filter(
            ClientCheckIn.org_id == org_id,
            ClientCheckIn.provider.in_(["calcom", "calendly", "ghl"]),
        )
    )
    if provider_filter is not None:
        base = base.filter(ClientCheckIn.provider == provider_filter)

    upcoming_rows = (
        base.filter(effective_end >= now)
        .order_by(ClientCheckIn.start_time.asc())
        .limit(upcoming_limit)
        .all()
    )
    past_q = base.filter(effective_end < now)
    if past_since:
        try:
            since_dt = parse_utc_instant(past_since)
            past_q = past_q.filter(effective_end >= since_dt)
        except (ValueError, TypeError):
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Invalid past_since; use ISO-8601 datetime.",
            )
    if past_until:
        try:
            past_q = past_q.filter(effective_end < parse_utc_instant(past_until))
        except (ValueError, TypeError):
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Invalid past_until; use ISO-8601 datetime.",
            )
    past_rows = past_q.order_by(ClientCheckIn.start_time.desc()).limit(past_limit).all()

    return {
        "server_time": now.isoformat(),
        "upcoming": [_serialize_calendar_row(ci, now) for ci in upcoming_rows],
        "past": [_serialize_calendar_row(ci, now) for ci in past_rows],
    }


# ---------- Calendar sales call tracking (sales vs check-in, close rate) ----------


_calendar_sales_schema_ready = False


def _ensure_calendar_sales_tables(db: Session) -> None:
    """Create calendar_booking_sales and event_type_sales_calls if they don't exist.

    Fallback for DBs where migrations did not run. Runs its DDL at most once per
    process, and indexes/columns are catalog-checked first, so an up-to-date DB takes
    no SHARE/ACCESS EXCLUSIVE lock on client_check_ins on every request.
    """
    global _calendar_sales_schema_ready
    if _calendar_sales_schema_ready:
        return
    from sqlalchemy import text
    from app.db.runtime_schema import ensure_columns, ensure_index
    try:
        db.execute(text("""
            CREATE TABLE IF NOT EXISTS event_type_sales_calls (
                id UUID PRIMARY KEY,
                org_id UUID NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
                provider VARCHAR(20) NOT NULL,
                event_type_id VARCHAR(255) NOT NULL,
                created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now()
            )
        """))
        db.execute(text("""
            CREATE TABLE IF NOT EXISTS calendar_booking_sales (
                id UUID PRIMARY KEY,
                org_id UUID NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
                provider VARCHAR(20) NOT NULL,
                event_id VARCHAR(255) NOT NULL,
                event_uri VARCHAR(512),
                is_sales_call BOOLEAN NOT NULL DEFAULT false,
                sale_closed BOOLEAN,
                created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now(),
                updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now()
            )
        """))
        db.commit()
    except Exception as e:
        db.rollback()
        print(f"[CALENDAR SALES] ensure tables failed: {e}")
        raise
    ok = all([
        ensure_index(db, "ix_event_type_sales_calls_org_provider",
                     "CREATE UNIQUE INDEX IF NOT EXISTS ix_event_type_sales_calls_org_provider ON event_type_sales_calls (org_id, provider, event_type_id)"),
        ensure_index(db, "ix_event_type_sales_calls_org_id",
                     "CREATE INDEX IF NOT EXISTS ix_event_type_sales_calls_org_id ON event_type_sales_calls (org_id)"),
        ensure_index(db, "ix_calendar_booking_sales_org_id",
                     "CREATE INDEX IF NOT EXISTS ix_calendar_booking_sales_org_id ON calendar_booking_sales (org_id)"),
        ensure_index(db, "ix_calendar_booking_sales_provider_event_id",
                     "CREATE UNIQUE INDEX IF NOT EXISTS ix_calendar_booking_sales_provider_event_id ON calendar_booking_sales (org_id, provider, event_id)"),
        # is_sales_call / sale_closed on client_check_ins (migration 029)
        ensure_columns(db, "client_check_ins", [
            ("is_sales_call", "BOOLEAN NOT NULL DEFAULT false"),
            ("sale_closed", "BOOLEAN"),
        ]),
    ])
    if ok:
        _calendar_sales_schema_ready = True


def _close_rate_rollup(counts: dict) -> dict:
    """Response block for the close-rate endpoints: closes / calls taken (the shared formula)."""
    rate = counts.get("close_rate_pct")
    return {
        "total_sales_calls": counts.get("sales_calls_taken", 0),
        "closed_count": counts.get("closed_count", 0),
        "close_rate_pct": rate if rate is not None else 0,
    }


_CLOSE_RATE_EMPTY = {
    "all_time": {"total_sales_calls": 0, "closed_count": 0, "close_rate_pct": 0},
    "last_30d": {"total_sales_calls": 0, "closed_count": 0, "close_rate_pct": 0},
}


@router.get("/calendar/sales-close-rate")
def get_calendar_sales_close_rate(
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """
    Sales close rate for the org: closes / sales calls taken, from the shared engine
    (kpi_integration_sync.compute_sales_call_rates_for_window), the same number as Home,
    the owner dashboard and the KPI snapshot. total_sales_calls is the calls taken.
    """
    from datetime import timezone
    from app.services.kpi_integration_sync import compute_sales_call_rates_for_window, org_conversion_dates

    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    try:
        now = datetime.now(timezone.utc)
        # All time starts at the org's first sales call: closes before any call was on the
        # calendar (e.g. imported payment history) have no calls taken behind them.
        first_call = (
            db.query(func.min(ClientCheckIn.start_time))
            .filter(
                ClientCheckIn.org_id == org_id,
                ClientCheckIn.is_sales_call.is_(True),
                ClientCheckIn.cancelled.is_(False),
            )
            .scalar()
        )
        if first_call is None:
            return _CLOSE_RATE_EMPTY
        if first_call.tzinfo is None:
            first_call = first_call.replace(tzinfo=timezone.utc)
        conv = org_conversion_dates(db, org_id)
        all_time = compute_sales_call_rates_for_window(
            db, org_id, first_call, now, now_utc=now, conversion_dates=conv
        )
        last_30d = compute_sales_call_rates_for_window(
            db, org_id, now - timedelta(days=30), now, now_utc=now, conversion_dates=conv
        )
        return {"all_time": _close_rate_rollup(all_time), "last_30d": _close_rate_rollup(last_30d)}
    except Exception:
        logger.exception("[CALENDAR SALES] Could not compute close rate")
        return _CLOSE_RATE_EMPTY


@router.get("/calendar/platform-sales-close-rate")
def get_platform_calendar_sales_close_rate(
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """
    Platform-wide close rate: the shared org formula summed across workspaces
    (total closes / total calls taken). Admin-only; same numbers as GET /admin/health.
    """
    if not getattr(current_user, "is_admin", False):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Platform calendar close rate is only available to administrators",
        )
    from datetime import timezone
    from app.api import admin as admin_api

    try:
        now = datetime.now(timezone.utc)
        all_time, last_30d = admin_api._platform_sales_call_rates(
            db, [(datetime(2000, 1, 1, tzinfo=timezone.utc), now), (now - timedelta(days=30), now)], now
        )
        return {"all_time": _close_rate_rollup(all_time), "last_30d": _close_rate_rollup(last_30d)}
    except Exception:
        logger.exception("[CALENDAR SALES] Could not compute platform close rate")
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Could not compute platform close rate",
        )


@router.patch("/calendar/bookings/sales")
def update_calendar_booking_sales(
    provider: str = Body(..., embed=True),
    event_id: str = Body(..., embed=True),
    event_uri: Optional[str] = Body(None, embed=True),
    is_sales_call: Optional[bool] = Body(None, embed=True),
    sale_closed: Optional[bool] = Body(None, embed=True),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """
    Mark a calendar booking as sales call and/or set sale closed.
    Updates calendar_booking_sales and any matching client_check_in.
    """
    if provider not in ("calcom", "calendly"):
        raise HTTPException(status_code=400, detail="provider must be 'calcom' or 'calendly'")
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    
    row = db.query(CalendarBookingSales).filter(
        CalendarBookingSales.org_id == org_id,
        CalendarBookingSales.provider == provider,
        CalendarBookingSales.event_id == event_id,
    ).first()
    
    if row:
        if is_sales_call is not None:
            row.is_sales_call = is_sales_call
        if sale_closed is not None:
            row.sale_closed = sale_closed
        if event_uri is not None:
            row.event_uri = event_uri
        row.updated_at = datetime.utcnow()
    else:
        row = CalendarBookingSales(
            org_id=org_id,
            provider=provider,
            event_id=event_id,
            event_uri=event_uri,
            is_sales_call=is_sales_call if is_sales_call is not None else False,
            sale_closed=sale_closed,
        )
        db.add(row)
    
    # Update synced client_check_in rows for this event.
    # Match by event_id and optionally event_uri (Cal.com uid vs numeric id mismatches).
    check_in_filters = [ClientCheckIn.event_id == event_id]
    if event_uri:
        check_in_filters.append(ClientCheckIn.event_uri == event_uri)
    check_ins = (
        db.query(ClientCheckIn)
        .filter(
            ClientCheckIn.org_id == org_id,
            ClientCheckIn.provider == provider,
            or_(*check_in_filters),
        )
        .all()
    )
    now = datetime.utcnow()
    check_in = check_ins[0] if check_ins else None
    for ci in check_ins:
        if is_sales_call is not None:
            ci.is_sales_call = is_sales_call
        if sale_closed is not None:
            from app.services.sale_close_stamp import stamp_sale_closed

            stamp_sale_closed(ci, sale_closed)
        ci.updated_at = now
    
    db.commit()
    db.refresh(row)
    # Sales flags feed Terminal graph (calls booked / close rate) — bust cache even without Stripe.
    try:
        from app.services.terminal_metrics_service import invalidate_terminal_monthly_trends_cache

        invalidate_terminal_monthly_trends_cache(org_id)
    except Exception:
        pass
    try:
        from app.services.kpi_integration_sync import sync_kpi_for_datetime

        sync_kpi_for_datetime(
            db, org_id, getattr(check_in, "start_time", None) if check_in else None, commit=True
        )
    except Exception:
        pass
    return {
        "event_id": event_id,
        "provider": provider,
        "is_sales_call": row.is_sales_call,
        "sale_closed": row.sale_closed,
        "check_ins_updated": len(check_ins),
    }


@router.get("/calendar/event-types/sales-call")
def list_sales_call_event_types(
    provider: str = Query(..., description="calcom or calendly"),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """List event type IDs/URIs marked as sales calls."""
    if provider not in ("calcom", "calendly"):
        raise HTTPException(status_code=400, detail="provider must be 'calcom' or 'calendly'")
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    try:
        rows = db.query(EventTypeSalesCall).filter(
            EventTypeSalesCall.org_id == org_id,
            EventTypeSalesCall.provider == provider,
        ).all()
        return {"event_type_ids": [r.event_type_id for r in rows]}
    except Exception as e:
        err_msg = str(e)
        if "does not exist" in err_msg or "relation" in err_msg.lower():
            try:
                _ensure_calendar_sales_tables(db)
                rows = db.query(EventTypeSalesCall).filter(
                    EventTypeSalesCall.org_id == org_id,
                    EventTypeSalesCall.provider == provider,
                ).all()
                return {"event_type_ids": [r.event_type_id for r in rows]}
            except Exception:
                return {"event_type_ids": []}
        raise


@router.post("/calendar/event-types/sales-call")
def add_sales_call_event_type(
    provider: str = Body(..., embed=True),
    event_type_id: str = Body(..., embed=True),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """Mark an event type as sales call (all new bookings of this type = sales call)."""
    if provider not in ("calcom", "calendly"):
        raise HTTPException(status_code=400, detail="provider must be 'calcom' or 'calendly'")
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    if org_id is None:
        raise HTTPException(status_code=400, detail="No organization selected")
    if not event_type_id or not str(event_type_id).strip():
        raise HTTPException(status_code=400, detail="event_type_id is required")
    event_type_id = str(event_type_id).strip()
    try:
        existing = db.query(EventTypeSalesCall).filter(
            EventTypeSalesCall.org_id == org_id,
            EventTypeSalesCall.provider == provider,
            EventTypeSalesCall.event_type_id == event_type_id,
        ).first()
        if existing:
            return {"event_type_id": event_type_id, "provider": provider, "already_added": True}
        row = EventTypeSalesCall(
            id=uuid.uuid4(),
            org_id=org_id,
            provider=provider,
            event_type_id=event_type_id,
        )
        db.add(row)
        db.commit()
        return {"event_type_id": event_type_id, "provider": provider}
    except HTTPException:
        raise
    except Exception as e:
        db.rollback()
        err_msg = str(e)
        if "does not exist" in err_msg or "relation" in err_msg.lower():
            try:
                _ensure_calendar_sales_tables(db)
                # Retry insert
                existing = db.query(EventTypeSalesCall).filter(
                    EventTypeSalesCall.org_id == org_id,
                    EventTypeSalesCall.provider == provider,
                    EventTypeSalesCall.event_type_id == event_type_id,
                ).first()
                if existing:
                    return {"event_type_id": event_type_id, "provider": provider, "already_added": True}
                row = EventTypeSalesCall(
                    id=uuid.uuid4(),
                    org_id=org_id,
                    provider=provider,
                    event_type_id=event_type_id,
                )
                db.add(row)
                db.commit()
                return {"event_type_id": event_type_id, "provider": provider}
            except Exception as e2:
                db.rollback()
                print(f"[CALENDAR SALES] add_sales_call_event_type retry/ensure error: {e2}")
                raise HTTPException(
                    status_code=503,
                    detail="Calendar sales tables could not be created. Run database migrations: alembic upgrade head"
                )
        print(f"[CALENDAR SALES] add_sales_call_event_type error: {e}")
        import traceback
        traceback.print_exc()
        raise HTTPException(
            status_code=500,
            detail=f"Failed to mark event type as sales call: {err_msg}"
        )


@router.delete("/calendar/event-types/sales-call")
def remove_sales_call_event_type(
    provider: str = Query(...),
    event_type_id: str = Query(..., alias="event_type_id"),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    """Unmark an event type as sales call."""
    if provider not in ("calcom", "calendly"):
        raise HTTPException(status_code=400, detail="provider must be 'calcom' or 'calendly'")
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    deleted = db.query(EventTypeSalesCall).filter(
        EventTypeSalesCall.org_id == org_id,
        EventTypeSalesCall.provider == provider,
        EventTypeSalesCall.event_type_id == event_type_id,
    ).delete()
    db.commit()
    return {"deleted": deleted > 0, "event_type_id": event_type_id}


@router.get("/calendly/event/{event_uri:path}")
def get_calendly_event_details(
    event_uri: str,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user)
):
    # Get selected org_id from user object (set by get_current_user)
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    """
    Get detailed information for a specific Calendly scheduled event, including invitee form responses.
    The event_uri can be:
    - Full URI: https://api.calendly.com/scheduled_events/ABC123
    - Just the UUID: ABC123
    - URL-encoded full URI
    """
    from urllib.parse import unquote
    # Get selected org_id from user object (set by get_current_user)
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    
    headers, stored_user_uri = get_calendly_auth_headers(db, org_id, current_user.id)
    
    try:
        # Decode URL encoding if present
        event_uri = unquote(event_uri)
        
        # Construct full URI if needed
        if not event_uri.startswith("http"):
            # If just the ID/UUID is provided, construct the full URI
            event_uri = f"https://api.calendly.com/scheduled_events/{event_uri}"
        
        # Fetch the event details
        response = httpx.get(
            event_uri,
            headers=headers,
            timeout=30.0
        )
        
        if response.status_code != 200:
            raise HTTPException(
                status_code=response.status_code,
                detail="Failed to fetch Calendly event details"
            )
        
        event_data = response.json()
        event_resource = event_data.get("resource", {})
        event_uri_path = event_resource.get("uri", event_uri)
        
        # Fetch invitees for this event (they contain form responses)
        # Calendly API: GET /event_invitees?event={event_uri}
        invitees = []
        invitee_emails = []
        try:
            # Extract event UUID from URI
            event_uuid = event_uri_path.split("/")[-1] if "/" in event_uri_path else event_uri_path
            
            # Fetch invitees using the event URI
            invitees_response = httpx.get(
                f"https://api.calendly.com/event_invitees",
                headers=headers,
                params={"event": event_uri_path},
                timeout=30.0
            )
            
            if invitees_response.status_code == 200:
                invitees_data = invitees_response.json()
                invitees = invitees_data.get("collection", [])
                # Extract emails for routing form matching
                invitee_emails = [inv.get("email") for inv in invitees if inv.get("email")]
                print(f"[CALENDLY EVENT DETAILS] Fetched {len(invitees)} invitees for event")
            else:
                print(f"[CALENDLY EVENT DETAILS] Failed to fetch invitees: {invitees_response.status_code}")
        except Exception as e:
            print(f"[CALENDLY EVENT DETAILS] Warning: Failed to fetch invitees: {e}")
            import traceback
            traceback.print_exc()
        
        # Fetch routing form submissions
        # Calendly API: GET /routing_form_submissions
        # Match by event URI or invitee email
        routing_form_submissions = []
        try:
            # Get organization URI from user info
            user_info_response = httpx.get(
                "https://api.calendly.com/users/me",
                headers=headers,
                timeout=10.0
            )
            
            if user_info_response.status_code == 200:
                user_info = user_info_response.json()
                user_resource = user_info.get("resource", {})
                current_org_uri = user_resource.get("current_organization") or user_resource.get("organization")
                
                if current_org_uri:
                    print(f"[CALENDLY EVENT DETAILS] Found org URI: {current_org_uri}, fetching routing form submissions...")
                    
                    # Fetch routing form submissions
                    # Filter by event or email
                    submissions_params = {}
                    if event_uri_path:
                        submissions_params["event"] = event_uri_path
                    
                    submissions_response = httpx.get(
                        "https://api.calendly.com/routing_form_submissions",
                        headers=headers,
                        params=submissions_params,
                        timeout=30.0
                    )
                    
                    if submissions_response.status_code == 200:
                        submissions_data = submissions_response.json()
                        submissions_collection = submissions_data.get("collection", [])
                        
                        # Filter submissions by event URI or invitee email, then fetch each by UUID for questions_and_answers
                        for submission in submissions_collection:
                            submission_event_uri = submission.get("event")
                            submission_email = submission.get("submitter_email") or submission.get("email")
                            if (submission_event_uri and submission_event_uri == event_uri_path) or (
                                submission_email and submission_email in invitee_emails
                            ):
                                # GET /routing_form_submissions/{uuid} to get full submission with questions_and_answers
                                sub_uri = submission.get("uri") or ""
                                sub_uuid = sub_uri.split("/")[-1] if sub_uri and "/" in sub_uri else None
                                if sub_uuid:
                                    try:
                                        sub_response = httpx.get(
                                            f"https://api.calendly.com/routing_form_submissions/{sub_uuid}",
                                            headers=headers,
                                            timeout=15.0,
                                        )
                                        if sub_response.status_code == 200:
                                            sub_data = sub_response.json()
                                            resource = sub_data.get("resource", {})
                                            # Form data from Calendly JSON: questions_and_answers only
                                            qa = resource.get("questions_and_answers") if isinstance(resource.get("questions_and_answers"), list) else []
                                            submission = {**submission, **resource, "questions_and_answers": qa, "answers": qa}
                                    except Exception as sub_e:
                                        print(f"[CALENDLY EVENT DETAILS] Failed to fetch submission {sub_uuid}: {sub_e}")
                                routing_form_submissions.append(submission)
                                print(f"[CALENDLY EVENT DETAILS] Matched routing form submission for {submission_email or 'event'}")
                    else:
                        print(f"[CALENDLY EVENT DETAILS] Failed to fetch routing form submissions: {submissions_response.status_code}")
                else:
                    print(f"[CALENDLY EVENT DETAILS] Could not find organization URI")
        except Exception as e:
            print(f"[CALENDLY EVENT DETAILS] Warning: Failed to fetch routing form submissions: {e}")
            import traceback
            traceback.print_exc()
        
        # Add invitees and routing form submissions to event data
        event_resource["invitees"] = invitees
        event_resource["routingFormSubmissions"] = routing_form_submissions
        
        # Sales call metadata
        event_type_uri = event_resource.get("event_type") or ""
        if isinstance(event_type_uri, dict):
            event_type_uri = event_type_uri.get("uri") or ""
        sales_meta = get_calendar_booking_sales_metadata(db, org_id, "calendly", [(event_uuid, event_type_uri)])
        meta = sales_meta.get(event_uuid, {"is_sales_call": False, "sale_closed": None})
        
        # Transform to our schema format
        transformed_event = {
            **event_resource,
            "start_time": event_resource.get("start_time"),
            "end_time": event_resource.get("end_time"),
            "is_sales_call": meta["is_sales_call"],
            "sale_closed": meta["sale_closed"],
        }
        
        return CalendlyScheduledEvent(**transformed_event)
        
    except HTTPException:
        raise
    except Exception as e:
        print(f"[CALENDLY EVENT DETAILS] Error: {str(e)}")
        import traceback
        traceback.print_exc()
        raise HTTPException(
            status_code=500,
            detail=f"Error fetching Calendly event details: {str(e)}"
        )


@router.post("/calendly/event/{event_uri:path}/cancel")
def cancel_calendly_event(
    event_uri: str,
    reason: Optional[str] = Body(None, embed=True),
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Cancel a Calendly scheduled event (UUID or full URI)."""
    from urllib.parse import unquote
    org_id = getattr(current_user, 'selected_org_id', current_user.org_id)
    headers, _ = get_calendly_auth_headers(db, org_id, current_user.id)
    try:
        event_uri = unquote(event_uri)
        if not event_uri.startswith("http"):
            event_uri = f"https://api.calendly.com/scheduled_events/{event_uri}"
        event_uuid = event_uri.split("/")[-1]
        cancel_url = f"https://api.calendly.com/scheduled_events/{event_uuid}/cancellation"
        payload = {"reason": str(reason).strip()} if reason and str(reason).strip() else {}
        resp = httpx.post(cancel_url, headers=headers, json=payload, timeout=30.0)
        if resp.status_code not in (200, 201):
            detail = resp.text[:500] if hasattr(resp, "text") else "Unknown error"
            raise HTTPException(status_code=resp.status_code, detail=f"Failed to cancel Calendly event: {detail}")
        return {"success": True, "provider": "calendly", "event_uri": event_uri}
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error cancelling Calendly event: {str(e)}")


@router.get("/fathom/status")
def get_fathom_status(
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Return Fathom integration health: API key set, webhook registered, recent call count."""
    from sqlalchemy import text

    from app.services.fathom_client import resolve_fathom_api_key
    from app.models.fathom_call_record import FathomCallRecord
    from app.models.organization import Organization

    org_id = getattr(current_user, "selected_org_id", current_user.org_id)
    _ensure_org_fathom_webhook_columns(db)

    has_key = bool(resolve_fathom_api_key(db, org_id, user=current_user))
    org = db.query(Organization).filter(Organization.id == org_id).first()

    webhook_id = getattr(org, "fathom_webhook_id", None) if org else None
    webhook_url = getattr(org, "fathom_webhook_url", None) if org else None
    webhook_active = bool(webhook_id and webhook_url)
    if webhook_active:
        webhook_status = "active"
    elif has_key:
        webhook_status = "not_registered"
    else:
        webhook_status = "not_configured"

    total_calls = (
        db.query(func.count(FathomCallRecord.id))
        .filter(FathomCallRecord.org_id == org_id)
        .scalar()
        or 0
    )

    latest_call_at = None
    from sqlalchemy import desc

    latest = (
        db.query(FathomCallRecord.meeting_at)
        .filter(FathomCallRecord.org_id == org_id)
        .order_by(desc(FathomCallRecord.meeting_at))
        .limit(1)
        .first()
    )
    if latest and latest[0]:
        latest_call_at = latest[0].isoformat()

    return {
        "configured": has_key,
        "webhook_active": webhook_active,
        "webhook_status": webhook_status,
        "webhook_url": webhook_url,
        "total_calls": total_calls,
        "latest_call_at": latest_call_at,
    }


# ---------------------------------------------------------------------------
# Fathom webhooks (API key + webhook ingestion)
# ---------------------------------------------------------------------------


def _ensure_org_fathom_webhook_columns(db: Session) -> None:
    """No-op: fathom webhook columns are managed by Alembic migrations.

    Previously ran ALTER TABLE at request time. That takes ACCESS EXCLUSIVE and,
    when blocked by any idle-in-transaction reader, queued every organizations
    SELECT behind it — cascading into auth/me statement timeouts.
    """
    return


@router.post("/fathom/webhook/setup")
def setup_fathom_webhook(
    background_tasks: BackgroundTasks,
    background: bool = False,
    force: bool = False,
    db: Session = Depends(get_db),
    current_user: User = Depends(require_admin_or_owner),
):
    """
    Create or reconcile a Fathom webhook using the org's API key.

    Default is idempotent so Save on an existing integration does not force
    a new webhook against localhost. Pass ?force=true to recreate explicitly.
    Pass ?background=true to enqueue (legacy async path).
    """
    from app.services.fathom_client import resolve_fathom_api_key
    from app.services.fathom_onboard import register_fathom_webhook_for_org, setup_fathom_webhook_background
    from app.long_jobs import schedule_background_work

    org_id = getattr(current_user, "selected_org_id", current_user.org_id)
    _ensure_org_fathom_webhook_columns(db)

    key = resolve_fathom_api_key(db, org_id, user=current_user)
    if not key:
        raise HTTPException(status_code=400, detail="Fathom API key not configured for this organization.")

    public = (getattr(settings, "BACKEND_PUBLIC_URL", None) or "").strip().rstrip("/")
    if not public:
        raise HTTPException(
            status_code=400,
            detail="BACKEND_PUBLIC_URL is not set on the server; cannot create webhook destination URL.",
        )

    destination = f"{public}/webhooks/fathom/{org_id}"

    if background:
        schedule_background_work(setup_fathom_webhook_background, background_tasks, str(org_id))
        return {
            "success": False,
            "started": True,
            "background": True,
            "webhook_active": False,
            "destination_url": destination,
            "message": "Fathom webhook registration started. It will appear as active shortly.",
        }

    result = register_fathom_webhook_for_org(str(org_id), force=force)
    if not result.get("success"):
        raise HTTPException(
            status_code=400,
            detail=result.get("error") or "Fathom webhook registration failed",
        )
    return {
        "success": True,
        "background": False,
        "webhook_active": bool(result.get("webhook_active")),
        "webhook_id": result.get("webhook_id"),
        "destination_url": result.get("destination_url") or destination,
        "requested_destination_url": result.get("requested_destination_url"),
        "registration_skipped": bool(result.get("registration_skipped")),
        "reason": result.get("reason"),
        "message": result.get("message") or "Fathom webhook registered. New calls will sync automatically.",
    }


def _verify_fathom_webhook_signature(secret: str, headers: Dict[str, str], raw_body: bytes) -> bool:
    """
    Verify Fathom webhook signature per docs:
    https://developers.fathom.ai/webhooks
    """
    import base64
    import hashlib
    import hmac
    import time

    webhook_id = headers.get("webhook-id") or headers.get("Webhook-Id")
    webhook_ts = headers.get("webhook-timestamp") or headers.get("Webhook-Timestamp")
    webhook_sig = headers.get("webhook-signature") or headers.get("Webhook-Signature")
    if not webhook_id or not webhook_ts or not webhook_sig:
        return False
    try:
        ts = int(str(webhook_ts))
    except Exception:
        return False
    now = int(time.time())
    if abs(now - ts) > 300:
        return False

    signed = f"{webhook_id}.{webhook_ts}.{raw_body.decode('utf-8')}"
    try:
        # Secret is whsec_<base64>; decode the part after whsec_
        parts = str(secret).split("_", 1)
        sec_b64 = parts[1] if len(parts) > 1 else ""
        sec_bytes = base64.b64decode(sec_b64)
    except Exception:
        return False

    expected = base64.b64encode(
        hmac.new(sec_bytes, signed.encode("utf-8"), hashlib.sha256).digest()
    ).decode("utf-8")

    # webhook-signature can contain multiple versions: "v1,BASE64 v1,BASE64"
    candidates: List[str] = []
    for chunk in str(webhook_sig).split(" "):
        chunk = chunk.strip()
        if not chunk:
            continue
        parts = chunk.split(",", 1)
        candidates.append(parts[1] if len(parts) > 1 else parts[0])

    return any(hmac.compare_digest(expected, c) for c in candidates if c)


@router.post("/fathom/webhook/{org_id}")
async def receive_fathom_webhook(
    org_id: uuid.UUID,
    request: Request,
    background_tasks: BackgroundTasks,
    db: Session = Depends(get_db),
):
    """
    Webhook receiver for Fathom meeting content.

    Uses org_id in the path to resolve the stored webhook secret for verification.
    """
    from app.models.organization import Organization
    from app.services.fathom_ingest import ingest_meeting_payload
    from app.services.fathom_ingest import queue_fathom_webhook_record_followups

    _ensure_org_fathom_webhook_columns(db)
    org = db.query(Organization).filter(Organization.id == org_id).first()
    if not org:
        raise HTTPException(status_code=404, detail="Org not found")

    raw = await request.body()
    headers = {k.lower(): v for k, v in request.headers.items()}

    # Prefer per-org stored secret; fall back to env secret (legacy).
    secret = (getattr(org, "fathom_webhook_secret", None) or getattr(settings, "FATHOM_WEBHOOK_SECRET", None) or "").strip()
    if secret:
        ok = _verify_fathom_webhook_signature(secret, headers, raw)
        if not ok:
            raise HTTPException(status_code=401, detail="Invalid webhook signature")

    try:
        payload = await request.json()
    except Exception:
        raise HTTPException(status_code=400, detail="Invalid JSON payload")

    # Some senders wrap meeting under a key; accept both.
    meeting = None
    if isinstance(payload, dict):
        for k in ("meeting", "recording", "data", "item"):
            v = payload.get(k)
            if isinstance(v, dict) and ("recording_id" in v or "calendar_invitees" in v or "transcript" in v):
                meeting = v
                break
    if meeting is None:
        meeting = payload if isinstance(payload, dict) else None
    if not isinstance(meeting, dict):
        raise HTTPException(status_code=400, detail="Missing meeting payload")

    status_str, _cid, fathom_row_id = ingest_meeting_payload(db, org_id, meeting)

    # Queue follow-up jobs when a call was ingested (linked or awaiting client match).
    if status_str in ("ok", "ok_unlinked") and fathom_row_id:
        queue_fathom_webhook_record_followups(background_tasks, org_id, fathom_row_id)

    return {"success": True, "status": status_str, "fathom_call_record_id": str(fathom_row_id) if fathom_row_id else None}


@router.get("/mcp/scorecard-write")
def get_mcp_scorecard_write_enabled(
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Whether this org allows the funnels:write MCP tools to write scorecard numbers."""
    from app.models.organization import Organization

    org_id = getattr(current_user, "selected_org_id", current_user.org_id)
    org = db.query(Organization).filter(Organization.id == org_id).first()
    if not org:
        raise HTTPException(status_code=404, detail="Organization not found")
    return {"enabled": bool(org.mcp_scorecard_write_enabled)}


@router.patch("/mcp/scorecard-write")
def set_mcp_scorecard_write_enabled(
    body: dict,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Admin/owner only. Body: {"enabled": bool}. Off by default — see PRD's org opt-in gate."""
    from app.models.organization import Organization
    from app.services.org_user_context import user_can_manage_org_integrations

    if not user_can_manage_org_integrations(current_user, db):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Only organization admins and owners can change this setting.",
        )
    org_id = getattr(current_user, "selected_org_id", current_user.org_id)
    org = db.query(Organization).filter(Organization.id == org_id).first()
    if not org:
        raise HTTPException(status_code=404, detail="Organization not found")
    org.mcp_scorecard_write_enabled = bool(body.get("enabled"))
    org.updated_at = datetime.utcnow()
    db.commit()
    return {"enabled": org.mcp_scorecard_write_enabled}


@router.get("/mcp/funnel-build")
def get_mcp_funnel_build_enabled(
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Whether this org lets an MCP agent create funnels, replace steps and mark test events."""
    from app.models.organization import Organization

    org_id = getattr(current_user, "selected_org_id", current_user.org_id)
    org = db.query(Organization).filter(Organization.id == org_id).first()
    if not org:
        raise HTTPException(status_code=404, detail="Organization not found")
    return {"enabled": bool(org.mcp_funnel_build_enabled)}


@router.patch("/mcp/funnel-build")
def set_mcp_funnel_build_enabled(
    body: dict,
    db: Session = Depends(get_db),
    current_user: User = Depends(get_current_user),
):
    """Admin/owner only. Body: {"enabled": bool}. Off by default, separate from scorecard writes."""
    from app.models.organization import Organization
    from app.services.org_user_context import user_can_manage_org_integrations

    if not user_can_manage_org_integrations(current_user, db):
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Only organization admins and owners can change this setting.",
        )
    org_id = getattr(current_user, "selected_org_id", current_user.org_id)
    org = db.query(Organization).filter(Organization.id == org_id).first()
    if not org:
        raise HTTPException(status_code=404, detail="Organization not found")
    org.mcp_funnel_build_enabled = body.get("enabled") is True
    org.updated_at = datetime.utcnow()
    db.commit()
    return {"enabled": org.mcp_funnel_build_enabled}

