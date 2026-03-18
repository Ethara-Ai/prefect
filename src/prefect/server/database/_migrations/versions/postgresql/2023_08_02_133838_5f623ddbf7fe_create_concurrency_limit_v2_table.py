"""Create concurrency_limit_v2 table

Revision ID: 5f623ddbf7fe
Revises: 15f5083c16bd
Create Date: 2023-08-02 13:38:38.691551

"""

import sqlalchemy as sa
from alembic import op

import prefect

# revision identifiers, used by Alembic.
revision = "5f623ddbf7fe"
down_revision = "15f5083c16bd"
branch_labels = None
depends_on = None


def upgrade():
    pass


def downgrade():
    pass
