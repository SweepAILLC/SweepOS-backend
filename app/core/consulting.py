"""Consulting program flag on an organization.

There is one consulting program. ``organizations.consulting_tier`` is either
``"consulting"`` (portal on) or NULL (portal off). The old ``pro_consulting`` /
``core_consulting`` values behaved identically; migration 125 folds them into
``"consulting"`` and every check here still accepts them, so rows or tokens
written before that migration keep working.
"""
from __future__ import annotations

from typing import Optional

CONSULTING = "consulting"
LEGACY_CONSULTING_TIERS = frozenset({"pro_consulting", "core_consulting"})
# Every stored value that means "consulting is on" (for SQL ``IN`` filters).
CONSULTING_TIER_VALUES = frozenset({CONSULTING}) | LEGACY_CONSULTING_TIERS


def is_consulting_tier(value: Optional[str]) -> bool:
    return (value or "").strip() in CONSULTING_TIER_VALUES


def normalize_consulting_tier(value: Optional[str]) -> Optional[str]:
    """Map an input to the stored value: ``"consulting"`` or None.

    Empty or None turns consulting off. Raises ValueError for anything else.
    """
    v = (value or "").strip()
    if not v:
        return None
    if v in CONSULTING_TIER_VALUES:
        return CONSULTING
    raise ValueError("Invalid consulting tier")
