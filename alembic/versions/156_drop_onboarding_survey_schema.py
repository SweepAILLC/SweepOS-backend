"""Retire the onboarding survey, part 2: drop its table and organization columns.

Revision 154 deleted the survey data but kept the schema for one release, because the
old web and worker code still mapped the columns while Render rolled the deploy out.
Both services now run code that no longer touches the survey, so this revision drops:

- the onboarding_survey_responses table (empty since 154);
- organizations.onboarding_survey_token and its unique index;
- organizations.onboarding_survey_options.

Every statement is guarded, so it also runs on a database where an earlier draft of 154
already dropped them.

Downgrade puts back the empty table and the two empty columns in their last shape
(111 to 114), so 154 and older revisions find what they expect. No data comes back.

Revision ID: 156
Revises: 155
"""
from __future__ import annotations

from alembic import op

revision = "156"
down_revision = "155"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("DROP TABLE IF EXISTS onboarding_survey_responses")
    op.execute("DROP INDEX IF EXISTS ix_organizations_onboarding_survey_token")
    op.execute("ALTER TABLE organizations DROP COLUMN IF EXISTS onboarding_survey_token")
    op.execute("ALTER TABLE organizations DROP COLUMN IF EXISTS onboarding_survey_options")


def downgrade() -> None:
    op.execute("ALTER TABLE organizations ADD COLUMN IF NOT EXISTS onboarding_survey_options JSONB")
    op.execute("ALTER TABLE organizations ADD COLUMN IF NOT EXISTS onboarding_survey_token UUID")
    op.execute(
        "CREATE UNIQUE INDEX IF NOT EXISTS ix_organizations_onboarding_survey_token "
        "ON organizations (onboarding_survey_token)"
    )
    op.execute(
        """
        CREATE TABLE IF NOT EXISTS onboarding_survey_responses (
            id UUID PRIMARY KEY,
            org_id UUID NOT NULL REFERENCES organizations(id) ON DELETE CASCADE,
            referral_source VARCHAR,
            interest_spark TEXT,
            content_selected_ids UUID[],
            problem_to_solve VARCHAR,
            offer_fit_reason TEXT,
            investment_reason TEXT,
            decision_speed_blocker TEXT,
            commitment_score INTEGER,
            conversion_trigger VARCHAR,
            submitted_at TIMESTAMP WITHOUT TIME ZONE,
            created_at TIMESTAMP WITHOUT TIME ZONE NOT NULL DEFAULT now(),
            updated_at TIMESTAMP WITHOUT TIME ZONE NOT NULL DEFAULT now(),
            respondent_name VARCHAR,
            respondent_business_name VARCHAR,
            started_following_date DATE,
            content_contribution TEXT,
            referral_name VARCHAR,
            referral_contact VARCHAR
        )
        """
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_onboarding_survey_responses_org_id "
        "ON onboarding_survey_responses (org_id)"
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS ix_onboarding_survey_responses_content_selected_ids "
        "ON onboarding_survey_responses USING gin (content_selected_ids)"
    )
