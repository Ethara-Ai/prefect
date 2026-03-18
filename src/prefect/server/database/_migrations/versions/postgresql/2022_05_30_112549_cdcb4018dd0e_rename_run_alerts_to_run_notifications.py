"""Rename run alerts to run notifications

Revision ID: cdcb4018dd0e
Revises: 724e6dcc6b5d
Create Date: 2022-05-30 11:25:49.621795

"""

from alembic import op

# revision identifiers, used by Alembic.
revision = "cdcb4018dd0e"
down_revision = "2fe6fe6ca16e"
branch_labels = None
depends_on = None


def upgrade():
    # policy table
    pass


def downgrade():
    # queue table
    pass
