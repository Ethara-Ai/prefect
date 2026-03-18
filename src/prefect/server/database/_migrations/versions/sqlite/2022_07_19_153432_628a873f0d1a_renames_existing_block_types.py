"""Renames existing block types and deletes removed block types

Revision ID: 628a873f0d1a
Revises: 061c7e518b40
Create Date: 2022-07-19 15:34:32.619181

"""

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision = "628a873f0d1a"
down_revision = "56be24fdb383"
branch_labels = None
depends_on = None

BLOCK_TYPES_TO_RENAME = [
    {"OLD_NAME": "DateTime", "NEW_NAME": "Date Time"},
    {"OLD_NAME": "EnvironmentVariable", "NEW_NAME": "Environment Variable"},
    {"OLD_NAME": "KubernetesClusterConfig", "NEW_NAME": "Kubernetes Cluster Config"},
    {"OLD_NAME": "LocalFileSystem", "NEW_NAME": "Local File System"},
    {"OLD_NAME": "RemoteFileSystem", "NEW_NAME": "Remote File System"},
]

BLOCK_TYPES_TO_REMOVE = [
    "Azure Blob Storage",
    "File Storage",
    "Google Cloud Storage",
    "KV Server Storage",
    "Local Storage",
    "S3 Storage",
    "Temporary Local Storage",
]


def upgrade():
    pass


def downgrade():
    # Purely a data migration. No downgrade necessary.
    pass
