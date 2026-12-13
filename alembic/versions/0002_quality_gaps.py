"""Quality gap notes and recovered candle provenance.

Revision ID: 0002_quality
Revises: 0001_initial
Create Date: 2026-12-13

"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0002_quality"
down_revision: str | None = "0001_initial"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.drop_constraint("ck_candles_provenance", "candles", type_="check")
    op.create_check_constraint(
        "ck_candles_provenance",
        "candles",
        "provenance IN ('backfill', 'live', 'estimated', 'synthetic', 'recovered')",
    )
    op.create_table(
        "quality_gaps",
        sa.Column("id", sa.BigInteger(), primary_key=True),
        sa.Column("market_id", sa.Integer(), sa.ForeignKey("markets.id"), nullable=False),
        sa.Column("kind", sa.String(length=16), nullable=False),
        sa.Column("status", sa.String(length=16), nullable=False),
        sa.Column("granularity_seconds", sa.Integer(), nullable=True),
        sa.Column("bucket_time", sa.DateTime(timezone=True), nullable=True),
        sa.Column("from_trade_id", sa.BigInteger(), nullable=True),
        sa.Column("to_trade_id", sa.BigInteger(), nullable=True),
        sa.Column("detail", sa.Text(), nullable=True),
        sa.Column("detected_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("resolved_at", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint("kind IN ('trade_id', 'candle')", name="ck_quality_gaps_kind"),
        sa.CheckConstraint(
            "status IN ('suspected', 'confirmed', 'resolved', 'unresolved', "
            "'empty', 'conflict', 'partial')",
            name="ck_quality_gaps_status",
        ),
    )
    op.create_index("ix_quality_gaps_market_kind", "quality_gaps", ["market_id", "kind"])


def downgrade() -> None:
    bind = op.get_bind()
    recovered = bind.execute(
        sa.text("SELECT COUNT(*) FROM candles WHERE provenance = 'recovered'")
    ).scalar_one()
    if recovered:
        raise RuntimeError(
            "Cannot downgrade 0002_quality while candles.provenance is 'recovered'. "
            "Delete those rows first. Downgrade would restore a check that rejects them."
        )
    op.drop_index("ix_quality_gaps_market_kind", table_name="quality_gaps")
    op.drop_table("quality_gaps")
    op.drop_constraint("ck_candles_provenance", "candles", type_="check")
    op.create_check_constraint(
        "ck_candles_provenance",
        "candles",
        "provenance IN ('backfill', 'live', 'estimated', 'synthetic')",
    )
