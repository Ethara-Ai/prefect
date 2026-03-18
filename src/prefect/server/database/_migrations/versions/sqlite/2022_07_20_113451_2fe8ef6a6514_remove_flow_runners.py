"""Remove flow runners

Revision ID: 2fe8ef6a6514
Revises: 628a873f0d1a
Create Date: 2022-07-20 11:34:51.903172

"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import sqlite

# revision identifiers, used by Alembic.
revision = "2fe8ef6a6514"
down_revision = "628a873f0d1a"
branch_labels = None
depends_on = None


def upgrade():
    pass

    # ### end Alembic commands ###


def downgrade():
    pass
