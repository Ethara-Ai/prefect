"""Add last_polled

Revision ID: 3ced59d8806b
Revises: fa319f214160
Create Date: 2022-10-14 10:14:23.979848

"""

import sqlalchemy as sa
from alembic import op

import prefect

# revision identifiers, used by Alembic.
revision = "3ced59d8806b"
down_revision = "fa319f214160"
branch_labels = None
depends_on = None


def upgrade():
    pass


def downgrade():
    pass
