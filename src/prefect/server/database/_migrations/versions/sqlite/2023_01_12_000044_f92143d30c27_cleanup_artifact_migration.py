"""State data migration cleanup

Revision ID: f92143d30c27
Revises: f92143d30c26
Create Date: 2023-01-12 00:00:44.488367

"""

import sqlalchemy as sa
from alembic import op

import prefect

# revision identifiers, used by Alembic.
revision = "f92143d30c27"
down_revision = "f92143d30c26"
branch_labels = None
depends_on = None


def upgrade():
    pass


def downgrade():
    pass
