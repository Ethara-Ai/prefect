"""add storage configuration to work pool

Revision ID: b5f5644500d2
Revises: a03d00b8e275
Create Date: 2025-03-19 14:35:02.405170

"""

import sqlalchemy as sa
from alembic import op

import prefect

# revision identifiers, used by Alembic.
revision = "b5f5644500d2"
down_revision = "a03d00b8e275"
branch_labels = None
depends_on = None


def upgrade():
    pass


def downgrade():
    pass
