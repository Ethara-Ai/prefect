"""Create new deployment version table

Revision ID: bbca16f6f218
Revises: 3457c6ca2360
Create Date: 2025-03-19 14:50:18.927635

"""

import sqlalchemy as sa
from alembic import op

import prefect

# revision identifiers, used by Alembic.
revision = "bbca16f6f218"
down_revision = "3457c6ca2360"
branch_labels = None
depends_on = None


def upgrade():
    pass


def downgrade():
    pass
