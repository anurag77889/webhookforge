"""Add next_attempt_at lease column to outbox_records.

Revision ID: 20261223_0002
Revises: 20261013_0001
Create Date: 2026-12-23
"""

import sqlalchemy as sa

from alembic import op

revision = "20261223_0002"
down_revision = "20261013_0001"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "outbox_records",
        sa.Column("next_attempt_at", sa.DateTime(timezone=True), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("outbox_records", "next_attempt_at")
