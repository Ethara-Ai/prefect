"""Adds artifact_collection table

Revision ID: b9aafc3ab936
Revises: 1d7441c031d0
Create Date: 2023-03-20 18:45:34.438841

"""

import sqlalchemy as sa
from alembic import op

import prefect

# revision identifiers, used by Alembic.
revision = "b9aafc3ab936"
down_revision = "1d7441c031d0"
branch_labels = None
depends_on = None


def upgrade():
    pass


def downgrade():
    pass
