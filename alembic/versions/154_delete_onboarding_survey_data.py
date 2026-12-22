"""Retire the post-sale onboarding survey: delete its data, keep the schema for now.

The owner chose to delete the survey data, not keep it. This revision deletes every
stored answer and clears the two organization columns that served the survey
(onboarding_survey_token, the public link, and onboarding_survey_options, the custom
answer choices).

The table and columns themselves are NOT dropped here. On Render the web pre-deploy
runs this migration while the old web instance still serves and the worker runs old
code until it is deployed by hand; the old Organization model still maps both columns,
so dropping them now would break every org load until both services are redeployed.
A later revision drops the table and columns once web and worker run the new code.

Downgrade is a no-op: the deleted answers do not come back.

Revision ID: 154
Revises: 153
"""
from __future__ import annotations

from alembic import op

revision = "154"
down_revision = "153"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # Guarded so the revision also runs on a database where the table is already gone.
    op.execute(
        """
        DO $$
        BEGIN
            IF to_regclass('onboarding_survey_responses') IS NOT NULL THEN
                DELETE FROM onboarding_survey_responses;
            END IF;
            IF EXISTS (
                SELECT 1 FROM information_schema.columns
                WHERE table_name = 'organizations' AND column_name = 'onboarding_survey_token'
            ) THEN
                UPDATE organizations
                SET onboarding_survey_token = NULL, onboarding_survey_options = NULL
                WHERE onboarding_survey_token IS NOT NULL OR onboarding_survey_options IS NOT NULL;
            END IF;
        END $$;
        """
    )


def downgrade() -> None:
    pass
