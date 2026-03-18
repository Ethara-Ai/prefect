"""Rename Block to BlockDocument and BlockSpec to BlockSchema

Revision ID: fd966d4ad99c
Revises: 71a57ec351d1
Create Date: 2022-04-19 11:48:31.878028

"""

from alembic import op

# revision identifiers, used by Alembic.
revision = "fd966d4ad99c"
down_revision = "db6bde582447"
branch_labels = None
depends_on = None


def upgrade():
    # First drop the foreign key constraints
    pass


def downgrade():
    pass
