"""Automations models

Revision ID: 07ed05dfd4ec
Revises: bacc60edce16
Create Date: 2024-04-03 11:16:18.668168

"""

from typing import List

import sqlalchemy as sa
from alembic import op

import prefect
from prefect.server.events.actions import ServerActionTypes
from prefect.server.events.schemas.automations import Firing, ServerTriggerTypes
from prefect.server.events.schemas.events import ReceivedEvent

# revision identifiers, used by Alembic.
revision = "07ed05dfd4ec"
down_revision = "bacc60edce16"
branch_labels = None
depends_on = None


def upgrade():
    pass


def downgrade():
    pass
