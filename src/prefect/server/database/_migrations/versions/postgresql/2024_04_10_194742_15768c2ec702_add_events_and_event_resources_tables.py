"""Add events and event_resources tables

Revision ID: 15768c2ec702
Revises: 954db7517015
Create Date: 2024-04-10 19:47:42.208099

"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy import Text

import prefect

# revision identifiers, used by Alembic.
revision = "15768c2ec702"
down_revision = "954db7517015"
branch_labels = None
depends_on = None


def upgrade():
    pass


def downgrade():
    pass
