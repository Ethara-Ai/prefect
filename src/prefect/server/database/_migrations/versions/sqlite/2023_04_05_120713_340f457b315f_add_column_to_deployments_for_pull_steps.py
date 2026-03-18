"""Add column to deployments for pull steps

Revision ID: 340f457b315f
Revises: 3e1eb8281d5e
Create Date: 2023-04-05 12:07:13.733969

"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import sqlite

# revision identifiers, used by Alembic.
revision = "340f457b315f"
down_revision = "3e1eb8281d5e"
branch_labels = None
depends_on = None


def upgrade():
    pass


def downgrade():
    pass
