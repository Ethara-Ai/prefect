"""Expand deployment schema for improved ux

Revision ID: 60e428f92a75
Revises: 7737221bf8a4
Create Date: 2022-08-06 14:58:17.138505

"""

import sqlalchemy as sa
from alembic import op

import prefect

# revision identifiers, used by Alembic.
revision = "60e428f92a75"
down_revision = "7737221bf8a4"
branch_labels = None
depends_on = None


def upgrade():
    pass


def downgrade():
    pass
