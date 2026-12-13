"""Reject a trade-id note whose end is before its start.

Revision ID: 0003_quality_bounds
Revises: 0002_quality
Create Date: 2026-12-13

"""

from collections.abc import Sequence

from alembic import op

revision: str = "0003_quality_bounds"
down_revision: str | None = "0002_quality"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_check_constraint(
        "ck_quality_gaps_trade_bounds",
        "quality_gaps",
        "from_trade_id IS NULL OR to_trade_id IS NULL OR from_trade_id <= to_trade_id",
    )


def downgrade() -> None:
    op.drop_constraint("ck_quality_gaps_trade_bounds", "quality_gaps", type_="check")
