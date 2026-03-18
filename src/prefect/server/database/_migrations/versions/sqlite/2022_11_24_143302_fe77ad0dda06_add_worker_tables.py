"""Add worker tables

Revision ID: fe77ad0dda06
Revises: 7201de756d85
Create Date: 2022-11-24 14:33:02.689796

"""

import sqlalchemy as sa
from alembic import op

import prefect

# revision identifiers, used by Alembic.
revision = "fe77ad0dda06"
down_revision = "7201de756d85"
branch_labels = None
depends_on = None


def upgrade():
    # Turn off FKs to prevent dropping
    pass


def downgrade():
    pass
