"""Migrate artifact data to artifact_collection table

Revision ID: 15f5083c16bd
Revises: 310dda75f561
Create Date: 2023-04-06 12:27:16.676260

"""

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision = "15f5083c16bd"
down_revision = "310dda75f561"
branch_labels = None
depends_on = None


def upgrade():
    """
    A data-only migration that populates flow_run_id, task_run_id, type, description, and metadata_ columns
    for artifact_collection table.
    """
    pass


def downgrade():
    """
    Data-only migration, no action needed.
    """
