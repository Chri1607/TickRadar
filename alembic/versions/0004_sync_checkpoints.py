"""Incremental sync checkpoints and job accounting.

Revision ID: 0004_sync_checkpoints
Revises: 0003_quality_bounds
Create Date: 2026-12-13

"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0004_sync_checkpoints"
down_revision: str | None = "0003_quality_bounds"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "ingestion_jobs",
        sa.Column("job_type", sa.String(length=16), nullable=False, server_default="backfill"),
    )
    op.add_column(
        "ingestion_jobs",
        sa.Column("skipped_count", sa.Integer(), nullable=False, server_default="0"),
    )
    op.create_check_constraint(
        "ck_ingestion_jobs_job_type",
        "ingestion_jobs",
        "job_type IN ('backfill', 'incremental')",
    )
    op.create_check_constraint(
        "ck_ingestion_jobs_skipped_count",
        "ingestion_jobs",
        "skipped_count >= 0",
    )
    op.create_table(
        "sync_checkpoints",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("market_id", sa.Integer(), sa.ForeignKey("markets.id"), nullable=False),
        sa.Column("granularity_seconds", sa.Integer(), nullable=False),
        sa.Column("covered_until", sa.DateTime(timezone=True), nullable=False),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
        sa.CheckConstraint(
            "granularity_seconds IN (60, 300)",
            name="ck_sync_checkpoints_granularity",
        ),
        sa.UniqueConstraint(
            "market_id",
            "granularity_seconds",
            name="uq_sync_checkpoints_market_granularity",
        ),
    )


def downgrade() -> None:
    op.drop_table("sync_checkpoints")
    op.drop_constraint("ck_ingestion_jobs_skipped_count", "ingestion_jobs", type_="check")
    op.drop_constraint("ck_ingestion_jobs_job_type", "ingestion_jobs", type_="check")
    op.drop_column("ingestion_jobs", "skipped_count")
    op.drop_column("ingestion_jobs", "job_type")
