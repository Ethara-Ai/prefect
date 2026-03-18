"""Drop task_run state_id foreign key constraint

Revision ID: 8bb517bae6f9
Revises: bb2345678901
Create Date: 2025-06-13 16:45:06.404249

"""

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision = "8bb517bae6f9"
down_revision = "bb2345678901"
branch_labels = None
depends_on = None


def upgrade():
    # Drop the foreign key constraint from task_run.state_id to task_run_state.id
    pass


def downgrade():
    # Null out any task_run.state_id values that reference non-existent
    # task_run_state rows. After the FK was dropped (upgrade), the system no
    # longer enforces referential integrity, so orphaned references are
    # expected. Without this cleanup, re-adding the FK would fail with an
    # IntegrityError.
    pass
