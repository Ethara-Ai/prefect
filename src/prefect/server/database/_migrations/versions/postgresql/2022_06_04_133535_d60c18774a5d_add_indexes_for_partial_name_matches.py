"""Add indexes for partial name matches

Revision ID: 77ebcc9cf355
Revises: cdcb4018dd0e
Create Date: 2022-06-04 10:40:48.710626

"""

from alembic import op

# revision identifiers, used by Alembic.
revision = "77ebcc9cf355"
down_revision = "cdcb4018dd0e"
branch_labels = None
depends_on = None


def upgrade():
    # install pg_trgm
    pass


def downgrade():
    pass
