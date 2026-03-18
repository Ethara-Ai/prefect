"""Backfill state_name

Revision ID: 14dc68cc5853
Revises: 605ebb4e9155
Create Date: 2022-04-21 09:55:19.820177

"""

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision = "14dc68cc5853"
down_revision = "605ebb4e9155"
branch_labels = None
depends_on = None


def upgrade():
    """
    Backfills state_name column for task_run and flow_run tables.

    This is a data only migration that can be run as many
    times as desired.
    """
    pass


def downgrade():
    """
    Data only migration. No action on downgrade.
    """
