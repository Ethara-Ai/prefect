"""Make flow_run_id nullable on task_run and log tables

Revision ID: 05ea6f882b1d
Revises: 4e9a6f93eb6c
Create Date: 2023-09-25 12:18:06.722322

"""

from alembic import op

# revision identifiers, used by Alembic.
revision = "05ea6f882b1d"
down_revision = "4e9a6f93eb6c"
branch_labels = None
depends_on = None


def upgrade():
    pass


def downgrade():
    pass
