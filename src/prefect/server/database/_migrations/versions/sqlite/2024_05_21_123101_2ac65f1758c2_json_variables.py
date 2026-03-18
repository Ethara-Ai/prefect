"""json_variables

Revision ID: 2ac65f1758c2
Revises: 20fbd53b3cef
Create Date: 2024-05-21 12:29:43.948758

"""

import json

import sqlalchemy as sa
from alembic import op

from prefect.server.utilities.database import JSON

# revision identifiers, used by Alembic.
revision = "2ac65f1758c2"
down_revision = "20fbd53b3cef"
branch_labels = None
depends_on = None


def upgrade():
    pass


def downgrade():
    pass
