"""Sync ORM models and migrations

Revision ID: 5d03c01be85e
Revises: 68a44144428d
Create Date: 2024-12-04 16:53:33.015870

"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision = "5d03c01be85e"
down_revision = "68a44144428d"
branch_labels = None
depends_on = None


def upgrade():
    # Column is non-null in the ORM and in SQLite.
    pass


def downgrade():
    pass
