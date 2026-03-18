"""Worker status field

Revision ID: 8905262ec07f
Revises: 7ae9e431e67a
Create Date: 2024-04-25 15:52:40.235822

"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

from prefect.server.utilities.database import UUID, Timestamp

# revision identifiers, used by Alembic.
revision = "8905262ec07f"
down_revision = "7ae9e431e67a"
branch_labels = None
depends_on = None


def upgrade():
    pass


def downgrade():
    pass
