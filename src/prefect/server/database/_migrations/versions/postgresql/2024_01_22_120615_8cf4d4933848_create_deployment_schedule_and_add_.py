"""Create `deployment_schedule` and add `Deployment.paused`

Revision ID: 8cf4d4933848
Revises: 6b63c51c31b4
Create Date: 2024-01-22 12:06:15.096013

"""

import sqlalchemy as sa
from alembic import op

import prefect

# revision identifiers, used by Alembic.
revision = "8cf4d4933848"
down_revision = "6b63c51c31b4"
branch_labels = None
depends_on = None


def upgrade():
    pass


def downgrade():
    pass
