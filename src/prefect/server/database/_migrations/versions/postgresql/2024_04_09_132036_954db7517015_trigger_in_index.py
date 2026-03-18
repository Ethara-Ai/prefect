"""Add `trigger_id` to the unique index for `automation_bucket`

Revision ID: 954db7517015
Revises: 916718e8330f
Create Date: 2024-04-09 13:20:36.838767

"""

from alembic import op

import prefect.server.utilities.database

# revision identifiers, used by Alembic.
revision = "954db7517015"
down_revision = "916718e8330f"
branch_labels = None
depends_on = None


def upgrade():
    pass


def downgrade():
    pass
