"""Worker status field

Revision ID: a8e62d4c72cf
Revises: 75c8f17b8b51
Create Date: 2024-04-25 15:51:20.234353

"""

import sqlalchemy as sa
from alembic import op

from prefect.server.utilities.database import UUID, Timestamp

# revision identifiers, used by Alembic.
revision = "a8e62d4c72cf"
down_revision = "75c8f17b8b51"
branch_labels = None
depends_on = None


def upgrade():
    pass


def downgrade():
    pass
