"""Initial markets, candles, and ingestion jobs.

Revision ID: 0001_initial
Revises:
Create Date: 2026-12-11

"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0001_initial"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "markets",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("product_id", sa.String(length=32), nullable=False),
        sa.Column("base_asset", sa.String(length=16), nullable=False),
        sa.Column("quote_asset", sa.String(length=16), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.UniqueConstraint("product_id", name="uq_markets_product_id"),
    )
    op.create_table(
        "candles",
        sa.Column("id", sa.BigInteger(), primary_key=True),
        sa.Column("market_id", sa.Integer(), sa.ForeignKey("markets.id"), nullable=False),
        sa.Column("bucket_time", sa.DateTime(timezone=True), nullable=False),
        sa.Column("granularity_seconds", sa.Integer(), nullable=False),
        sa.Column("open", sa.Numeric(), nullable=False),
        sa.Column("high", sa.Numeric(), nullable=False),
        sa.Column("low", sa.Numeric(), nullable=False),
        sa.Column("close", sa.Numeric(), nullable=False),
        sa.Column("volume", sa.Numeric(), nullable=False),
        sa.Column("provenance", sa.String(length=32), nullable=False),
        sa.Column(
            "ingested_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.UniqueConstraint(
            "market_id",
            "granularity_seconds",
            "bucket_time",
            name="uq_candles_market_granularity_bucket",
        ),
        sa.CheckConstraint("granularity_seconds > 0", name="ck_candles_granularity_positive"),
        sa.CheckConstraint(
            "open > 0 AND high > 0 AND low > 0 AND close > 0",
            name="ck_candles_prices_positive",
        ),
        sa.CheckConstraint("volume >= 0", name="ck_candles_volume_non_negative"),
        sa.CheckConstraint(
            "low <= open AND low <= close AND high >= open AND high >= close",
            name="ck_candles_ohlc",
        ),
        sa.CheckConstraint(
            "provenance IN ('backfill', 'live', 'estimated', 'synthetic')",
            name="ck_candles_provenance",
        ),
    )
    op.create_table(
        "ingestion_jobs",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("market_id", sa.Integer(), sa.ForeignKey("markets.id"), nullable=False),
        sa.Column("requested_start", sa.DateTime(timezone=True), nullable=False),
        sa.Column("requested_end", sa.DateTime(timezone=True), nullable=False),
        sa.Column("granularity_seconds", sa.Integer(), nullable=False),
        sa.Column("status", sa.String(length=16), nullable=False),
        sa.Column(
            "started_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("received_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("persisted_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("missing_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("error_detail", sa.Text(), nullable=True),
        sa.CheckConstraint(
            "status IN ('running', 'succeeded', 'failed')",
            name="ck_ingestion_jobs_status",
        ),
        sa.CheckConstraint("requested_start < requested_end", name="ck_ingestion_jobs_range"),
        sa.CheckConstraint(
            "received_count >= 0 AND persisted_count >= 0 AND missing_count >= 0",
            name="ck_ingestion_jobs_counts",
        ),
    )
    op.create_index(
        "ix_ingestion_jobs_market_started",
        "ingestion_jobs",
        ["market_id", "started_at"],
    )


def downgrade() -> None:
    op.drop_index("ix_ingestion_jobs_market_started", table_name="ingestion_jobs")
    op.drop_table("ingestion_jobs")
    op.drop_table("candles")
    op.drop_table("markets")
