from pydantic import BaseModel
from typing import Optional, List, Dict, Any
from datetime import date, datetime
from uuid import UUID


class UserLogin(BaseModel):
    email: str
    password: str
    org_id: Optional[UUID] = None  # Optional organization ID for multi-org users


class UserBase(BaseModel):
    email: str  # Changed from EmailStr to str to allow .local domains for test orgs


class UserCreate(UserBase):
    password: Optional[str] = None  # Optional - will be auto-generated if not provided
    org_id: Optional[UUID] = None  # Optional - will be set from current user's org
    role: Optional[str] = None  # User role: 'owner', 'admin', or 'member'


class UserUpdate(BaseModel):
    email: Optional[str] = None  # Changed from EmailStr to str to allow .local domains
    password: Optional[str] = None
    role: Optional[str] = None  # User role: 'owner', 'admin', or 'member'


class UserPasswordChange(BaseModel):
    current_password: str
    new_password: str


class OnboardingFormCompleteRequest(BaseModel):
    """Mark one first-login Tally form complete after embed FormSubmitted."""

    form_id: str  # mJyDAX | KY0yqg | cal_onboarding | product_tour | intelligence_setup | intelligence_setup_step
    # Only for intelligence_setup_step: the modal step (0-5) to resume at.
    step: Optional[int] = None


class UserSettingsUpdate(BaseModel):
    """User settings including privacy and data preferences"""
    email: Optional[str] = None
    current_password: Optional[str] = None
    new_password: Optional[str] = None
    data_sharing_enabled: Optional[bool] = None
    analytics_enabled: Optional[bool] = None
    fathom_api_key: Optional[str] = None
    ai_profile: Optional[Dict[str, Any]] = None


class User(UserBase):
    id: UUID
    org_id: UUID
    org_name: Optional[str] = None
    role: str
    is_admin: bool
    is_system_owner: bool = False
    is_sudo_admin: bool = False
    consulting_tier: Optional[str] = None
    booking_url: Optional[str] = None
    program_start_date: Optional[date] = None
    program_end_date: Optional[date] = None
    created_at: datetime
    onboarding_csa_completed: bool = True
    onboarding_intake_completed: bool = True
    onboarding_call_booked: bool = True
    onboarding_tour_completed: bool = True
    # True only for an owner/admin of an org created after the Intelligence overhaul shipped
    # who has not finished or skipped the setup modal.
    intelligence_setup_pending: bool = False
    onboarding_intelligence_step: Optional[int] = None

    class Config:
        from_attributes = True


class Token(BaseModel):
    access_token: str
    token_type: str


class LoginResponse(BaseModel):
    """Response from login - either token or org selection required"""
    requires_org_selection: bool = False
    access_token: Optional[str] = None
    token_type: Optional[str] = None
    organizations: Optional[List[Dict[str, Any]]] = None  # List of organizations if selection required
