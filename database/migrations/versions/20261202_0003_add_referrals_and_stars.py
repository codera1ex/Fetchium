"""Add referral tracking, star balances, and star_transactions ledger.

Revision ID: 20261202_0003
Revises: 20261202_0002
Create Date: 2026-12-02 16:20:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "20261202_0003"
down_revision: str | None = "20261202_0002"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column("users", sa.Column("first_name", sa.String(length=128), nullable=True))
    op.add_column(
        "users",
        sa.Column("star_balance", sa.Integer(), nullable=False, server_default="0"),
    )
    op.add_column(
        "users",
        sa.Column("referral_count", sa.Integer(), nullable=False, server_default="0"),
    )
    op.create_check_constraint(
        "ck_users_star_balance_non_negative",
        "users",
        "star_balance >= 0",
    )
    op.create_check_constraint(
        "ck_users_referral_count_non_negative",
        "users",
        "referral_count >= 0",
    )
    op.create_index(
        "idx_users_referral_leaderboard",
        "users",
        ["referral_count", "star_balance"],
    )

    op.create_table(
        "referrals",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("referrer_id", sa.BigInteger(), nullable=False),
        sa.Column("referred_user_id", sa.BigInteger(), nullable=False),
        sa.Column("stars_awarded", sa.Integer(), nullable=False, server_default="2"),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint("referrer_id != referred_user_id", name="ck_referrals_no_self_referral"),
        sa.ForeignKeyConstraint(["referrer_id"], ["users.telegram_user_id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(
            ["referred_user_id"], ["users.telegram_user_id"], ondelete="CASCADE"
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("referred_user_id", name="uq_referrals_referred_user_id"),
    )
    op.create_index(
        "idx_referrals_referrer_created",
        "referrals",
        ["referrer_id", "created_at"],
    )

    op.create_table(
        "star_transactions",
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("user_id", sa.BigInteger(), nullable=False),
        sa.Column("amount", sa.Integer(), nullable=False),
        sa.Column("tx_type", sa.String(length=32), nullable=False),
        sa.Column("idempotency_key", sa.String(length=128), nullable=False),
        sa.Column("admin_id", sa.BigInteger(), nullable=True),
        sa.Column("note", sa.String(length=256), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(["user_id"], ["users.telegram_user_id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("idempotency_key", name="uq_star_tx_idempotency_key"),
    )
    op.create_index("idx_star_tx_user_created", "star_transactions", ["user_id", "created_at"])


def downgrade() -> None:
    op.drop_index("idx_star_tx_user_created", table_name="star_transactions")
    op.drop_table("star_transactions")
    op.drop_index("idx_referrals_referrer_created", table_name="referrals")
    op.drop_table("referrals")
    op.drop_index("idx_users_referral_leaderboard", table_name="users")
    op.drop_constraint("ck_users_referral_count_non_negative", "users", type_="check")
    op.drop_constraint("ck_users_star_balance_non_negative", "users", type_="check")
    op.drop_column("users", "referral_count")
    op.drop_column("users", "star_balance")
    op.drop_column("users", "first_name")
