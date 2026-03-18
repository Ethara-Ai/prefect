"""Migrates state data to the artifact table

Revision ID: 2882cd2df465
Revises: 2882cd2df464
Create Date: 2023-01-26 04:55:01.358638

"""

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision = "2882cd2df465"
down_revision = "2882cd2df464"
branch_labels = None
depends_on = None


def upgrade():
    ### START DATA MIGRATION

    # insert nontrivial task run state results into the artifact table
    pass

    ### END DATA MIGRATION


def downgrade():
    pass
