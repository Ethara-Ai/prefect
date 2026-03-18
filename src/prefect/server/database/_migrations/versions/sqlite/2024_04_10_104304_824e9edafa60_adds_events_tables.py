"""Add `events` and `event_resources` tables

Revision ID: 824e9edafa60
Revises: 2b6c2b548f95
Create Date: 2024-04-10 10:43:04.801473

"""

import sqlalchemy as sa
from alembic import op

import prefect

# revision identifiers, used by Alembic.
revision = "824e9edafa60"
down_revision = "2b6c2b548f95"
branch_labels = None
depends_on = None


def upgrade():
    pass


def downgrade():
    pass
