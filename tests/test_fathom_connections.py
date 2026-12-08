import uuid
from unittest.mock import MagicMock, patch

from app.services import fathom_connections as fc
from app.services import fathom_ingest

MEETING = {
    "recording_id": 42,
    "scheduled_start_time": "2026-11-20T15:00:00Z",
    "calendar_invitees": [
        {"email": "Closer@Team.com"},
        {"email": "lead@example.com"},
        {"email": "lead@example.com"},
    ],
    "transcript": [{"speaker": {"matched_calendar_invitee_email": "other@example.com"}}],
}


def test_invitee_emails_exclude_closer_and_dedupe():
    assert fc.meeting_invitee_emails(MEETING, exclude="closer@team.com") == [
        "lead@example.com",
        "other@example.com",
    ]


def test_no_invitees_or_start_means_no_match():
    db = MagicMock()
    assert fc.match_team_sales_booking(db, uuid.uuid4(), {"calendar_invitees": []}) is None
    assert fc.match_team_sales_booking(db, uuid.uuid4(), {"calendar_invitees": [{"email": "a@b.co"}]}) is None
    db.query.assert_not_called()


def test_connection_ingest_skips_calls_without_team_booking():
    conn = MagicMock(user_id=uuid.uuid4())
    db = MagicMock()
    with patch.object(fc, "connection_closer", return_value=MagicMock(email="closer@team.com")), patch.object(
        fc, "match_team_sales_booking", return_value=None
    ):
        status, cid, rid = fathom_ingest.ingest_meeting_payload(db, uuid.uuid4(), MEETING, connection=conn)
    assert (status, cid, rid) == ("skipped_not_team_call", None, None)
    db.add.assert_not_called()
    db.commit.assert_not_called()
