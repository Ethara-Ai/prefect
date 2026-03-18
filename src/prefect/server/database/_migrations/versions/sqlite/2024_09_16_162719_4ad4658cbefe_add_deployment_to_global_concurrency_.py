"""Add deployment to global concurrency limit FK

Revision ID: 4ad4658cbefe
Revises: 7d6350aea855
Create Date: 2024-09-16 16:27:19.451150

"""

import sqlalchemy as sa
from alembic import op

import prefect

# revision identifiers, used by Alembic.
revision = "4ad4658cbefe"
down_revision = "7d6350aea855"
branch_labels = None
depends_on = None


def upgrade():
    pass


def downgrade():
    pass
