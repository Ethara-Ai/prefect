"""Make slot_decay_per_second not nullable

Revision ID: 4e9a6f93eb6c
Revises: db0eb3973a54
Create Date: 2023-09-21 13:01:25.580703

"""

from alembic import op
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision = "4e9a6f93eb6c"
down_revision = "db0eb3973a54"
branch_labels = None
depends_on = None


def upgrade():
    pass


def downgrade():
    pass
