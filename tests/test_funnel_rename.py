"""Renaming a funnel: PATCH body validation."""
import pytest
from pydantic import ValidationError

from app.schemas.funnel import FunnelUpdate


def test_name_is_trimmed():
    assert FunnelUpdate(name="  Webinar Funnel v2 ").model_dump(exclude_unset=True) == {"name": "Webinar Funnel v2"}


@pytest.mark.parametrize("bad", ["", "   ", None, "x" * 201])
def test_blank_null_or_long_name_rejected(bad):
    with pytest.raises(ValidationError):
        FunnelUpdate(name=bad)


def test_other_fields_untouched_when_name_not_sent():
    assert FunnelUpdate(domain="example.com").model_dump(exclude_unset=True) == {"domain": "example.com"}
