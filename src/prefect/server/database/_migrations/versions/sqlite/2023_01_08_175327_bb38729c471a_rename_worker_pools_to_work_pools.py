"""Rename Worker Pools to Work Pools

Revision ID: bb38729c471a
Revises: fe77ad0dda06
Create Date: 2023-01-08 17:53:27.444733

"""

import sqlalchemy as sa
from alembic import op

import prefect

# revision identifiers, used by Alembic.
revision = "bb38729c471a"
down_revision = "fe77ad0dda06"
branch_labels = None
depends_on = None


### NOTE ###
# This upgrade is destructive for anyone who has created a worker
###


def upgrade():
    pass


def downgrade():
    pass
