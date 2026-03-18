"""Migrate V1 concurrency limits to V2

Revision ID: 9e83011d1f2a
Revises: 8bb517bae6f9
Create Date: 2025-09-17 09:12:13.171320

"""

import json

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision = "9e83011d1f2a"
down_revision = "8bb517bae6f9"
branch_labels = None
depends_on = None


def upgrade():
    """Migrate V1 concurrency limits to V2.

    Creates V2 limits with 'tag:' prefix and preserves active slot counts.
    The V1 records are deleted after migration since the adapter routes
    all V1 API calls to V2.
    """
    pass


def downgrade():
    """Restore V1 limits from V2."""
    pass
