"""Instagram DMs on the Sweep Meta app: instagram_dm oauth provider, conversation and message tables.

Restores the unshipped October 2026 ingest (was migration 102 in a stash) and adds what the
setter needs from the first message on: encrypted message text, who sent it, when the lead
last wrote (Meta's 24-hour reply window), and the ad or link that opened the thread.

Revision ID: 141
Revises: 140
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB, UUID

revision = "141"
down_revision = "140"
branch_labels = None
depends_on = None


CONVERSATION_ADDS = [
    sa.Column("last_inbound_at", sa.DateTime(timezone=True), nullable=True),
    sa.Column("source_type", sa.String(16), nullable=True),
    sa.Column("ad_id", sa.String(64), nullable=True),
    sa.Column("referral_ref", sa.String(255), nullable=True),
    sa.Column("referral", JSONB, nullable=True),
    sa.Column("profile_checked_at", sa.DateTime(timezone=True), nullable=True),
    sa.Column("tags", JSONB, nullable=True),
    sa.Column("client_id", UUID(as_uuid=True), sa.ForeignKey("clients.id", ondelete="SET NULL"), nullable=True),
]
EVENT_ADDS = [
    sa.Column("sent_by", sa.String(16), nullable=True),
    sa.Column("text_encrypted", sa.Text(), nullable=True),
    sa.Column("attachments_encrypted", sa.Text(), nullable=True),
    sa.Column("transcript_encrypted", sa.Text(), nullable=True),
]


def _add_missing(insp, table: str, columns) -> None:
    have = {c["name"] for c in insp.get_columns(table)}
    for col in columns:
        if col.name not in have:
            op.add_column(table, col)


def _index_if_missing(insp, name: str, table: str, cols) -> None:
    if name not in {i["name"] for i in insp.get_indexes(table)}:
        op.create_index(name, table, cols)


def upgrade() -> None:
    # Idempotent enum add (PostgreSQL <15 has no IF NOT EXISTS on ADD VALUE).
    op.execute(
        """
        DO $$ BEGIN
            IF NOT EXISTS (
                SELECT 1 FROM pg_enum e
                JOIN pg_type t ON e.enumtypid = t.oid
                WHERE t.typname = 'oauthprovider' AND e.enumlabel = 'instagram_dm'
            ) THEN
                ALTER TYPE oauthprovider ADD VALUE 'instagram_dm';
            END IF;
        END $$;
        """
    )

    insp = sa.inspect(op.get_bind())
    # Dev databases that ran the unshipped October code already have both tables, in an older
    # shape and empty. Create what is missing instead of failing; production has neither.
    if insp.has_table("instagram_conversations"):
        _add_missing(insp, "instagram_conversations", CONVERSATION_ADDS)
    else:
      op.create_table(
        "instagram_conversations",
        sa.Column("id", UUID(as_uuid=True), primary_key=True),
        sa.Column("org_id", UUID(as_uuid=True), sa.ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False),
        sa.Column("ig_thread_id", sa.String(128), nullable=False),
        sa.Column("ig_participant_id", sa.String(128), nullable=True),
        sa.Column("participant_username", sa.String(255), nullable=True),
        sa.Column("profile_checked_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("first_message_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_message_at", sa.DateTime(timezone=True), nullable=True),
        # Last message FROM the lead: Meta's 24-hour automated-reply window runs from here.
        sa.Column("last_inbound_at", sa.DateTime(timezone=True), nullable=True),
        # What opened the thread: ad (click-to-DM), link (ig.me ref), story, or dm.
        sa.Column("source_type", sa.String(16), nullable=True),
        sa.Column("ad_id", sa.String(64), nullable=True),
        sa.Column("referral_ref", sa.String(255), nullable=True),
        sa.Column("referral", JSONB, nullable=True),
        sa.Column("assigned_rep_user_id", UUID(as_uuid=True), sa.ForeignKey("users.id", ondelete="SET NULL"), nullable=True),
        # Custom labels the team adds to the thread (pipeline stage comes from the linked client).
        sa.Column("tags", JSONB, nullable=True),
        # The pipeline card this thread was tagged onto.
        sa.Column("client_id", UUID(as_uuid=True), sa.ForeignKey("clients.id", ondelete="SET NULL"), nullable=True),
        sa.Column("created_at", sa.DateTime(), nullable=False, server_default=sa.func.now()),
        sa.Column("updated_at", sa.DateTime(), nullable=False, server_default=sa.func.now()),
    )
      op.create_index("uq_instagram_conversations_org_thread", "instagram_conversations", ["org_id", "ig_thread_id"], unique=True)
    _index_if_missing(insp, "ix_instagram_conversations_org_last_inbound", "instagram_conversations", ["org_id", "last_inbound_at"])
    _index_if_missing(insp, "ix_instagram_conversations_org_last_message", "instagram_conversations", ["org_id", "last_message_at"])

    if insp.has_table("instagram_dm_events"):
        _add_missing(insp, "instagram_dm_events", EVENT_ADDS)
        op.alter_column("instagram_dm_events", "raw_ig_message_id", type_=sa.String(255))
        return
    op.create_table(
        "instagram_dm_events",
        sa.Column("id", UUID(as_uuid=True), primary_key=True),
        sa.Column("org_id", UUID(as_uuid=True), sa.ForeignKey("organizations.id", ondelete="CASCADE"), nullable=False),
        sa.Column(
            "conversation_id",
            UUID(as_uuid=True),
            sa.ForeignKey("instagram_conversations.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("direction", sa.String(16), nullable=False),  # inbound | outbound
        # lead | business (an outbound message; the send path refines it to ai / human_sweep / human_app)
        sa.Column("sent_by", sa.String(16), nullable=True),
        sa.Column("sent_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("rep_user_id", UUID(as_uuid=True), sa.ForeignKey("users.id", ondelete="SET NULL"), nullable=True),
        sa.Column("message_type", sa.String(32), nullable=True),
        # Message text, Fernet-encrypted with ENCRYPTION_KEY. Never logged.
        sa.Column("text_encrypted", sa.Text(), nullable=True),
        # Attachment types and Meta CDN links (JSON list), Fernet-encrypted. Files are not copied.
        sa.Column("attachments_encrypted", sa.Text(), nullable=True),
        # Voice note transcript (Whisper), Fernet-encrypted. Made only when someone asks for it.
        sa.Column("transcript_encrypted", sa.Text(), nullable=True),
        # Meta's message id: idempotency key, so webhook retries and gap-fill reads never double-count.
        sa.Column("raw_ig_message_id", sa.String(255), nullable=False),
        sa.Column("created_at", sa.DateTime(), nullable=False, server_default=sa.func.now()),
    )
    op.create_index("uq_instagram_dm_events_org_message", "instagram_dm_events", ["org_id", "raw_ig_message_id"], unique=True)
    op.create_index("ix_instagram_dm_events_conversation_sent", "instagram_dm_events", ["conversation_id", "sent_at"])


def downgrade() -> None:
    op.drop_index("ix_instagram_dm_events_conversation_sent", table_name="instagram_dm_events")
    op.drop_index("uq_instagram_dm_events_org_message", table_name="instagram_dm_events")
    op.drop_table("instagram_dm_events")
    op.drop_index("ix_instagram_conversations_org_last_message", table_name="instagram_conversations")
    op.drop_index("ix_instagram_conversations_org_last_inbound", table_name="instagram_conversations")
    op.drop_index("uq_instagram_conversations_org_thread", table_name="instagram_conversations")
    op.drop_table("instagram_conversations")
    # PostgreSQL cannot remove an enum value; the label stays.
