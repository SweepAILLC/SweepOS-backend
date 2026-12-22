import pytest

from app.core.consulting import (
    CONSULTING,
    DFY,
    RETAINER,
    canonical_offer_tier,
    is_consulting_tier,
    normalize_consulting_tier,
)


@pytest.mark.parametrize("value", ["consulting", "pro_consulting", "core_consulting", " consulting "])
def test_every_legacy_consulting_value_counts(value):
    assert is_consulting_tier(value)
    assert normalize_consulting_tier(value) == CONSULTING
    assert canonical_offer_tier(value) == CONSULTING


@pytest.mark.parametrize("value,expected", [("dfy", DFY), ("retainer", RETAINER), (" dfy ", DFY)])
def test_dfy_and_retainer_are_valid_offer_tiers(value, expected):
    assert is_consulting_tier(value)
    assert normalize_consulting_tier(value) == expected
    assert canonical_offer_tier(value) == expected


@pytest.mark.parametrize("value", [None, "", "   "])
def test_empty_turns_consulting_off(value):
    assert not is_consulting_tier(value)
    assert normalize_consulting_tier(value) is None
    assert canonical_offer_tier(value) is None


def test_unknown_value_is_rejected():
    assert not is_consulting_tier("enterprise")
    assert canonical_offer_tier("enterprise") is None
    with pytest.raises(ValueError):
        normalize_consulting_tier("enterprise")
