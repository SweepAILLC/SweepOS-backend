import pytest

from app.core.consulting import CONSULTING, is_consulting_tier, normalize_consulting_tier


@pytest.mark.parametrize("value", ["consulting", "pro_consulting", "core_consulting", " consulting "])
def test_every_consulting_value_counts(value):
    assert is_consulting_tier(value)
    assert normalize_consulting_tier(value) == CONSULTING


@pytest.mark.parametrize("value", [None, "", "   "])
def test_empty_turns_consulting_off(value):
    assert not is_consulting_tier(value)
    assert normalize_consulting_tier(value) is None


def test_unknown_value_is_rejected():
    assert not is_consulting_tier("enterprise")
    with pytest.raises(ValueError):
        normalize_consulting_tier("enterprise")
