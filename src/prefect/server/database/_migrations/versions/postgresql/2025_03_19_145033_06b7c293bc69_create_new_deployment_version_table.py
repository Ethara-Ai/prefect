"""Create new deployment version table

Revision ID: 06b7c293bc69
Revises: b5f5644500d2
Create Date: 2025-03-19 14:50:33.897448

"""

import sqlalchemy as sa
from alembic import op

import prefect

# revision identifiers, used by Alembic.
revision = "06b7c293bc69"
down_revision = "b5f5644500d2"
branch_labels = None
depends_on = None


def upgrade():
    pass


def downgrade():
    pass
