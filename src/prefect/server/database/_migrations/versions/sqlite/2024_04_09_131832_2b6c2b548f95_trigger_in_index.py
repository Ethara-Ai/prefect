"""Add `trigger_id` to the unique index for `automation_bucket`

Revision ID: 2b6c2b548f95
Revises: cc510aec4689
Create Date: 2024-04-09 13:18:32.041914

"""

import sqlalchemy as sa
from alembic import op

import prefect.server.utilities.database

# revision identifiers, used by Alembic.
revision = "2b6c2b548f95"
down_revision = "cc510aec4689"
branch_labels = None
depends_on = None


def upgrade():
    pass


def downgrade():
    pass
