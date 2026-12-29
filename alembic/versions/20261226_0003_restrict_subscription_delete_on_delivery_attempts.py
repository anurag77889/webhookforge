"""Restrict subscription hard-deletes when delivery attempts exist.

Revision ID: 20261226_0003
Revises: 20261223_0002
Create Date: 2026-12-26
"""

from alembic import op

revision = "20261226_0003"
down_revision = "20261223_0002"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.drop_constraint(
        "delivery_attempts_subscription_id_fkey",
        "delivery_attempts",
        type_="foreignkey",
    )
    op.create_foreign_key(
        "delivery_attempts_subscription_id_fkey",
        "delivery_attempts",
        "subscriptions",
        ["subscription_id"],
        ["id"],
        ondelete="RESTRICT",
    )


def downgrade() -> None:
    op.drop_constraint(
        "delivery_attempts_subscription_id_fkey",
        "delivery_attempts",
        type_="foreignkey",
    )
    op.create_foreign_key(
        "delivery_attempts_subscription_id_fkey",
        "delivery_attempts",
        "subscriptions",
        ["subscription_id"],
        ["id"],
        ondelete="CASCADE",
    )
