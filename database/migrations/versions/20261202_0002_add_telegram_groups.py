"""Add telegram_groups table and user last_active index for group/DAU analytics.

Revision ID: 20261202_0002
Revises: 20261130_0001
Create Date: 2026-12-02 10:30:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "20261202_0002"
down_revision: str | None = "20261130_0001"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_index("idx_users_last_active", "users", ["last_active_at"])
    op.create_table(
        "telegram_groups",
        sa.Column("telegram_chat_id", sa.BigInteger(), nullable=False),
        sa.Column("title", sa.String(length=256), nullable=True),
        sa.Column("chat_type", sa.String(length=32), nullable=False, server_default="supergroup"),
        sa.Column("username", sa.String(length=64), nullable=True),
        sa.Column("is_active", sa.Boolean(), nullable=False, server_default=sa.text("true")),
        sa.Column("total_interactions", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("total_downloads", sa.Integer(), nullable=False, server_default="0"),
        sa.Column(
            "added_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "last_active_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("removed_at", sa.DateTime(timezone=True), nullable=True),
        sa.PrimaryKeyConstraint("telegram_chat_id"),
    )
    op.create_index(
        "idx_groups_active_last_seen",
        "telegram_groups",
        ["is_active", "last_active_at"],
    )


def downgrade() -> None:
    op.drop_index("idx_groups_active_last_seen", table_name="telegram_groups")
    op.drop_table("telegram_groups")
    op.drop_index("idx_users_last_active", table_name="users")
