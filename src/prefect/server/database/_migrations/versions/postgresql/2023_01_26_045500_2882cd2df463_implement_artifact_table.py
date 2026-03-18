"""Implements the artifact table and migrates run results

Revision ID: 2882cd2df463
Revises: d481d5058a19
Create Date: 2023-01-26 04:55:00.358638

"""

import sqlalchemy as sa
from alembic import op

import prefect

# revision identifiers, used by Alembic.
revision = "2882cd2df463"
down_revision = "9326a6aee18b"
branch_labels = None
depends_on = None


def upgrade():
    pass


def downgrade():
    pass
