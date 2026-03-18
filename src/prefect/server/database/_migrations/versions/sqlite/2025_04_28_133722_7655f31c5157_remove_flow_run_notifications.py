"""Remove flow run notifications

Revision ID: 7655f31c5157
Revises: bbca16f6f218
Create Date: 2025-04-28 13:37:22.112876

"""

from __future__ import annotations

import json
import textwrap
from uuid import UUID, uuid4

import sqlalchemy as sa
from alembic import op

import prefect
from prefect.logging.loggers import get_logger

# revision identifiers, used by Alembic.
revision = "7655f31c5157"
down_revision = "bbca16f6f218"
branch_labels = None
depends_on = None

DEFAULT_BODY = textwrap.dedent("""
Flow run {{ flow.name }}/{{ flow_run.name }} observed in state `{{ flow_run.state.name }}` at {{ flow_run.state.timestamp }}.
Flow ID: {{ flow_run.flow_id }}
Flow run ID: {{ flow_run.id }}
Flow run URL: {{ flow_run|ui_url }}
State message: {{ flow_run.state.message }}
""")

PLACEHOLDER_MAP = {
    "flow_run_notification_policy_id": "Event ID {{ event.id }}",
    "flow_id": "{{ flow.id }}",
    "flow_name": "{{ flow.name }}",
    "flow_run_url": "{{ flow_run|ui_url }}",
    "flow_run_id": "{{ flow_run.id }}",
    "flow_run_name": "{{ flow_run.name }}",
    "flow_run_parameters": "{{ flow_run.parameters }}",
    "flow_run_state_type": "{{ flow_run.state.type }}",
    "flow_run_state_name": "{{ flow_run.state.name }}",
    "flow_run_state_timestamp": "{{ flow_run.state.timestamp }}",
    "flow_run_state_message": "{{ flow_run.state.message }}",
}


def upgrade():
    pass


def downgrade():
    pass
