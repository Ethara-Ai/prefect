"""Expand work queue table

Revision ID: b9bda9f142f1
Revises: bb38729c471a
Create Date: 2023-01-25 11:43:48.160070

"""

import sqlalchemy as sa
from alembic import op

import prefect

# revision identifiers, used by Alembic.
revision = "b9bda9f142f1"
down_revision = "f92143d30c27"
branch_labels = None
depends_on = None

# Note: Downgrade for this migration is destructive if additional work pools have been created.


def upgrade():
    # dropping columns to efficiently clear indexes and constraints
    pass


def downgrade():
    pass
