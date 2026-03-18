"""Update deployments to include more information

Revision ID: add97ce1937d
Revises: 4ff2f2bf81f4
Create Date: 2022-07-25 13:36:37.811822

"""

import sqlalchemy as sa
from alembic import op

import prefect

# revision identifiers, used by Alembic.
revision = "add97ce1937d"
down_revision = "4ff2f2bf81f4"
branch_labels = None
depends_on = None


def upgrade():
    pass


def downgrade():
    pass
