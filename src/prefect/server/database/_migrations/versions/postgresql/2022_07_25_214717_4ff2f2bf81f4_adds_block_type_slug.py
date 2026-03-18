"""Adds block type slug

Revision ID: 4ff2f2bf81f4
Revises: e085c9cbf8ce
Create Date: 2022-07-25 21:47:17.992159

"""

import sqlalchemy as sa
from alembic import op

from prefect.blocks.core import Block
from prefect.utilities.slugify import slugify

# revision identifiers, used by Alembic.
revision = "4ff2f2bf81f4"
down_revision = "e085c9cbf8ce"
branch_labels = None
depends_on = None


def replace_name_with_slug(fields):
    pass


def upgrade():
    pass


def downgrade():
    pass
