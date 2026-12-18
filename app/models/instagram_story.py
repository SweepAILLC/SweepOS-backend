"""Instagram stories and their insights, captured while each story is live.

Meta serves story insights for only 24 hours after posting, so the hourly Instagram
sync re-reads every live story and keeps the last values it saw. Stories are kept
apart from instagram_media so feed and reel rankings never mix them in.
"""
from __future__ import annotations

import uuid
from datetime import datetime

from sqlalchemy import Column, DateTime, ForeignKey, Index, Integer, String, Text, UniqueConstraint
from sqlalchemy.dialects.postgresql import UUID

from app.db.session import Base


class InstagramStory(Base):
    __tablename__ = "instagram_stories"
    __table_args__ = (
        UniqueConstraint("org_id", "ig_media_id", name="uq_instagram_stories_org_ig_media"),
        # Every read is one org's stories in a time window.
        Index("ix_instagram_stories_org_posted_at", "org_id", "posted_at"),
    )

    id = Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4)
    org_id = Column(
        UUID(as_uuid=True),
        ForeignKey("organizations.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )
    ig_media_id = Column(String(64), nullable=False)
    permalink = Column(String(512), nullable=True)
    media_type = Column(String(32), nullable=True)  # IMAGE, VIDEO
    posted_at = Column(DateTime, nullable=True)  # naive UTC
    # Meta CDN link; it expires, so the UI treats it as best effort.
    thumbnail_url = Column(Text, nullable=True)

    # Last values read while the story was live. None: not returned (Meta refuses values under 5).
    views = Column(Integer, nullable=True)
    reach = Column(Integer, nullable=True)
    replies = Column(Integer, nullable=True)
    shares = Column(Integer, nullable=True)
    follows = Column(Integer, nullable=True)
    profile_visits = Column(Integer, nullable=True)
    total_interactions = Column(Integer, nullable=True)
    # navigation broken down by story_navigation_action_type.
    nav_tap_forward = Column(Integer, nullable=True)  # on to this account's next frame
    nav_tap_back = Column(Integer, nullable=True)
    nav_tap_exit = Column(Integer, nullable=True)
    nav_swipe_forward = Column(Integer, nullable=True)  # skipped to the next account

    insights_status = Column(String(32), nullable=False, default="pending")  # pending|ok|partial|unavailable
    insights_error = Column(Text, nullable=True)
    insights_at = Column(DateTime, nullable=True)

    created_at = Column(DateTime, default=datetime.utcnow, nullable=False)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow, nullable=False)
