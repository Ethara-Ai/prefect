"""Add deployment to global concurrency limit FK

Revision ID: eaec5004771f
Revises: 555ed31b284d
Create Date: 2024-09-16 15:20:51.582204

"""

import sqlalchemy as sa
from alembic import op

import prefect

# revision identifiers, used by Alembic.
revision = "eaec5004771f"
down_revision = "555ed31b284d"
branch_labels = None
depends_on = None


def upgrade():
    pass


def downgrade():
    pass
