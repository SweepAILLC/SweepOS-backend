"""DM sales signals into org_sales_content_themes (source="dm").

Filled in by the theme-writes issue; until then mining stores per-thread signals only and
contributes no theme counts (theme_keys stays empty, so nothing needs taking back).
"""
from __future__ import annotations

from datetime import datetime
from typing import Any, Dict

from sqlalchemy.orm import Session

from app.models.dm_sales_signals import InstagramConversationSignal


def apply(db: Session, row: InstagramConversationSignal, *, current: Dict[str, Any], now: datetime) -> None:
    return None
