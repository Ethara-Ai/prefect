"""json_variables

Revision ID: 94622c1663e8
Revises: b23c83a12cb4
Create Date: 2024-05-21 10:14:57.246286

"""

import json

import sqlalchemy as sa
from alembic import op

from prefect.server.utilities.database import JSON

# revision identifiers, used by Alembic.
revision = "94622c1663e8"
down_revision = "b23c83a12cb4"
branch_labels = None
depends_on = None


def upgrade():
    pass


def downgrade():
    pass
