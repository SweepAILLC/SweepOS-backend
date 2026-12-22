"""Offer-ladder tier on an organization.

``organizations.consulting_tier`` is one of:

- ``"consulting"`` — Business Accelerator
- ``"dfy"`` — Full Stack OS (Done-For-You)
- ``"retainer"`` — Systems Accelerator
- ``NULL`` — portal / offer ladder off

Legacy ``pro_consulting`` / ``core_consulting`` still normalize to ``"consulting"``
(migration 125 folded them). Portal access is on for every non-null offer tier.
"""
from __future__ import annotations

from typing import Optional

CONSULTING = "consulting"
DFY = "dfy"
RETAINER = "retainer"

# Canonical stored values for the 3-tier offer ladder.
OFFER_TIERS = frozenset({CONSULTING, DFY, RETAINER})

LEGACY_CONSULTING_TIERS = frozenset({"pro_consulting", "core_consulting"})

# Every stored value that means "offer ladder / portal is on" (for SQL ``IN`` filters).
CONSULTING_TIER_VALUES = OFFER_TIERS | LEGACY_CONSULTING_TIERS


def is_consulting_tier(value: Optional[str]) -> bool:
    """True when the org has any offer-ladder tier (portal access on)."""
    return (value or "").strip() in CONSULTING_TIER_VALUES


def canonical_offer_tier(value: Optional[str]) -> Optional[str]:
    """Map a stored/legacy value to ``consulting`` | ``dfy`` | ``retainer`` | None.

    Does not raise — unknown values return None (treat as off).
    """
    v = (value or "").strip()
    if not v:
        return None
    if v in LEGACY_CONSULTING_TIERS or v == CONSULTING:
        return CONSULTING
    if v in (DFY, RETAINER):
        return v
    return None


def normalize_consulting_tier(value: Optional[str]) -> Optional[str]:
    """Map an input to a stored offer-tier value, or None to turn the ladder off.

    Empty or None turns consulting off. Raises ValueError for anything else.
    """
    v = (value or "").strip()
    if not v:
        return None
    if v in LEGACY_CONSULTING_TIERS or v == CONSULTING:
        return CONSULTING
    if v in (DFY, RETAINER):
        return v
    raise ValueError("Invalid consulting tier")
