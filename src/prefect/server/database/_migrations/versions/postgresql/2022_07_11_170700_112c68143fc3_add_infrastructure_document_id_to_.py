"""Add infrastructure document id to deployments

Revision ID: 112c68143fc3
Revises: e905fd199258
Create Date: 2022-07-11 17:07:00.994735

"""

import sqlalchemy as sa
from alembic import op

import prefect

# revision identifiers, used by Alembic.
revision = "112c68143fc3"
down_revision = "e905fd199258"
branch_labels = None
depends_on = None


def upgrade():
    pass


def downgrade():
    pass
