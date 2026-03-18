"""Add infrastructure block id to deployments

Revision ID: 638cbcc2a158
Revises: 061c7e518b40
Create Date: 2022-07-11 11:33:14.404779

"""

import sqlalchemy as sa
from alembic import op

import prefect

# revision identifiers, used by Alembic.
revision = "638cbcc2a158"
down_revision = "061c7e518b40"
branch_labels = None
depends_on = None


def upgrade():
    pass


def downgrade():
    pass
