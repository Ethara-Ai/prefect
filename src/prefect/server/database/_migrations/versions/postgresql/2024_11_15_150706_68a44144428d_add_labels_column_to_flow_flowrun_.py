"""Add `labels` column to Flow, FlowRun, TaskRun, and Deployment

Revision ID: 68a44144428d
Revises: eaec5004771f
Create Date: 2024-11-15 15:07:06.141947
"""

import sqlalchemy as sa
from alembic import op

import prefect

# revision identifiers, used by Alembic.
revision = "68a44144428d"
down_revision = "eaec5004771f"
branch_labels = None
depends_on = None


def upgrade():
    pass


def downgrade():
    pass
