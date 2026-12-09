"""list_validated_themes_payload(detail=True) adds the fields the Sales Dashboard shows, and the
default stays the slim shape LLM prompts use. See the Intelligence overhaul PRD, issue 6."""
import uuid
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, patch

from app.models.org_sales_content_theme import OrgSalesContentTheme
from app.services.org_sales_theme_service import list_validated_themes_payload

SLIM_KEYS = {"theme_key", "label", "distinct_client_count", "occurrence_count", "sample_quotes"}


def _row(**kw):
    now = datetime.now(timezone.utc)
    base = dict(
        org_id=uuid.uuid4(),
        theme_key="price",
        source="check_in",
        kind="objection",
        label="Price feels high",
        occurrence_count=7,
        distinct_client_count=4,
        closed_won_count=2,
        sample_quotes=["q1", "q2", "q3", "q4", "q5", "q6"],
        first_seen_at=now - timedelta(days=40),
        last_seen_at=now - timedelta(days=2),
    )
    base.update(kw)
    return OrgSalesContentTheme(**base)


def _db(rows):
    db = MagicMock()
    db.query.return_value.filter.return_value.order_by.return_value.limit.return_value.all.return_value = rows
    return db


@patch("app.services.org_sales_theme_service.ensure_org_sales_content_themes_table")
def test_default_payload_is_unchanged(_ensure):
    out = list_validated_themes_payload(_db([_row()]), uuid.uuid4())
    assert len(out) == 1
    assert set(out[0]) == SLIM_KEYS
    assert len(out[0]["sample_quotes"]) == 5


@patch("app.services.org_sales_theme_service.ensure_org_sales_content_themes_table")
def test_detail_adds_dashboard_fields(_ensure):
    row = _row()
    out = list_validated_themes_payload(_db([row]), uuid.uuid4(), detail=True)
    item = out[0]
    assert set(item) == SLIM_KEYS | {"kind", "closed_won_count", "first_seen_at", "last_seen_at"}
    assert item["kind"] == "objection"
    assert item["closed_won_count"] == 2
    assert item["first_seen_at"] == row.first_seen_at.isoformat()
    assert item["last_seen_at"] == row.last_seen_at.isoformat()


@patch("app.services.org_sales_theme_service.ensure_org_sales_content_themes_table")
def test_detail_still_drops_unvalidated_rows(_ensure):
    weak = _row(theme_key="weak", distinct_client_count=1, occurrence_count=1)
    out = list_validated_themes_payload(_db([weak, _row()]), uuid.uuid4(), detail=True)
    assert [t["theme_key"] for t in out] == ["price"]
