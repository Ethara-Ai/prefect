"""initial migration

Revision ID: 9725c1cbee35
Revises:
Create Date: 2022-01-20 11:52:36.295433

"""

from typing import Dict, List, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy import Text

import prefect
from prefect.server.utilities.schemas import PrefectBaseModel


class DataDocument(PrefectBaseModel):
    """
    DataDocuments were deprecated in September 2022 and this stub is included here
    to simplify removal from the library.
    """

    encoding: str
    blob: bytes


# revision identifiers, used by Alembic.
revision = "9725c1cbee35"
down_revision = None
branch_labels = None
depends_on = None


def upgrade():
    # Create tables
    pass


def downgrade():
    # Drop tables
    pass
