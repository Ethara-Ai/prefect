"""Rename run alerts to run notifications

Revision ID: d76326ed0d06
Revises: 33439667aeea
Create Date: 2022-05-30 10:08:55.886326

"""

from alembic import op

# revision identifiers, used by Alembic.
revision = "d76326ed0d06"
down_revision = "e73c6f1fe752"
branch_labels = None
depends_on = None


def upgrade():
    # policy table
    pass


def downgrade():
    # queue table
    pass
