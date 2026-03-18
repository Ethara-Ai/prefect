"""Rename Worker Pools to Work Pools

Revision ID: d481d5058a19
Revises: f7587d6c5776
Create Date: 2023-01-08 18:01:42.559990

"""

import sqlalchemy as sa
from alembic import op

import prefect

# revision identifiers, used by Alembic.
revision = "d481d5058a19"
down_revision = "f7587d6c5776"
branch_labels = None
depends_on = None


def upgrade():
    # delete old worker table structures
    pass


def downgrade():
    pass
