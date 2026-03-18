"""add storage configuration to work pool

Revision ID: 3457c6ca2360
Revises: 07ecde74d74d
Create Date: 2025-03-19 14:26:03.618303

"""

import sqlalchemy as sa
from alembic import op

import prefect

# revision identifiers, used by Alembic.
revision = "3457c6ca2360"
down_revision = "07ecde74d74d"
branch_labels = None
depends_on = None


def upgrade():
    pass


def downgrade():
    pass
