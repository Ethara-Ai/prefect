"""Create `deployment_schedule` and add `Deployment.paused`

Revision ID: 265eb1a2da4c
Revises: c63a0a6dc787
Create Date: 2024-01-22 12:02:14.583544

"""

import sqlalchemy as sa
from alembic import op

import prefect

# revision identifiers, used by Alembic.
revision = "265eb1a2da4c"
down_revision = "c63a0a6dc787"
branch_labels = None
depends_on = None


def upgrade():
    pass


def downgrade():
    pass
