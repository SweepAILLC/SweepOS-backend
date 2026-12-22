"""Retire the post-sale onboarding survey and delete its data.

Drops onboarding_survey_responses (every stored answer) and the two organization
columns that served the survey: onboarding_survey_token (the public link) and
onboarding_survey_options (custom answer choices). The owner chose to delete the data,
not keep it. Downgrade recreates the empty schema as revision 114 left it; the deleted
answers do not come back.

Revision ID: 154
Revises: 153
"""
from __future__ import annotations

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import ARRAY, JSONB, UUID

revision = "154"
down_revision = "153"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("DROP TABLE IF EXISTS onboarding_survey_responses")
    op.execute("DROP INDEX IF EXISTS ix_organizations_onboarding_survey_token")
    op.execute("ALTER TABLE organizations DROP COLUMN IF EXISTS onboarding_survey_token")
    op.execute("ALTER TABLE organizations DROP COLUMN IF EXISTS onboarding_survey_options")


def downgrade() -> None:
    op.add_column("organizations", sa.Column("onboarding_survey_options", JSONB(), nullable=True))
    op.add_column("organizations", sa.Column("onboarding_survey_token", UUID(as_uuid=True), nullable=True))
    op.create_index(
        "ix_organizations_onboarding_survey_token",
        "organizations",
        ["onboarding_survey_token"],
        unique=True,
    )
    op.create_table(
        "onboarding_survey_responses",
        sa.Column("id", UUID(as_uuid=True), primary_key=True),
        sa.Column(
            "org_id",
            UUID(as_uuid=True),
            sa.ForeignKey("organizations.id", ondelete="CASCADE"),
            nullable=False,
        ),
        sa.Column("referral_source", sa.String(), nullable=True),
        sa.Column("interest_spark", sa.Text(), nullable=True),
        sa.Column("content_selected_ids", ARRAY(UUID(as_uuid=True)), nullable=True),
        sa.Column("problem_to_solve", sa.String(), nullable=True),
        sa.Column("offer_fit_reason", sa.Text(), nullable=True),
        sa.Column("investment_reason", sa.Text(), nullable=True),
        sa.Column("decision_speed_blocker", sa.Text(), nullable=True),
        sa.Column("commitment_score", sa.Integer(), nullable=True),
        sa.Column("conversion_trigger", sa.String(), nullable=True),
        sa.Column("submitted_at", sa.DateTime(), nullable=True),
        sa.Column("created_at", sa.DateTime(), nullable=False, server_default=sa.func.now()),
        sa.Column("updated_at", sa.DateTime(), nullable=False, server_default=sa.func.now()),
        sa.Column("respondent_name", sa.String(), nullable=True),
        sa.Column("respondent_business_name", sa.String(), nullable=True),
        sa.Column("started_following_date", sa.Date(), nullable=True),
        sa.Column("content_contribution", sa.Text(), nullable=True),
        sa.Column("referral_name", sa.String(), nullable=True),
        sa.Column("referral_contact", sa.String(), nullable=True),
    )
    op.create_index("ix_onboarding_survey_responses_org_id", "onboarding_survey_responses", ["org_id"])
    op.create_index(
        "ix_onboarding_survey_responses_content_selected_ids",
        "onboarding_survey_responses",
        ["content_selected_ids"],
        postgresql_using="gin",
    )
