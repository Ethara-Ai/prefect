"""Automation event follower

Revision ID: cc510aec4689
Revises: 8644a9595a08
Create Date: 2024-04-09 12:57:12.420482

"""

import sqlalchemy as sa
from alembic import op

import prefect
import prefect.server.utilities.database
from prefect.server.events.schemas.events import ReceivedEvent

# revision identifiers, used by Alembic.
revision = "cc510aec4689"
down_revision = "8644a9595a08"
branch_labels = None
depends_on = None


def upgrade():
    pass


def downgrade():
    pass
