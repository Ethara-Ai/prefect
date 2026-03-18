"""Add `last_polled` to deployment

Revision ID: f3165ae0a213
Revises: 05ea6f882b1d
Create Date: 2023-10-12 17:58:15.326385

"""

import sqlalchemy as sa
from alembic import op

import prefect

# revision identifiers, used by Alembic.
revision = "f3165ae0a213"
down_revision = "05ea6f882b1d"
branch_labels = None
depends_on = None


def upgrade():
    pass


def downgrade():
    pass
