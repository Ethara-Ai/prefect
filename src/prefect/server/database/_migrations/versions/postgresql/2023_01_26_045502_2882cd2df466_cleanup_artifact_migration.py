"""State data migration cleanup

Revision ID: 2882cd2df466
Revises: 2882cd2df465
Create Date: 2023-01-26 04:55:02.358638

"""

import sqlalchemy as sa
from alembic import op

import prefect

# revision identifiers, used by Alembic.
revision = "2882cd2df466"
down_revision = "2882cd2df465"
branch_labels = None
depends_on = None


def upgrade():
    # drop state id columns after data migration
    pass


def downgrade():
    pass
