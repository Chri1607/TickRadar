"""Keep detection time separate from retry timing and classify conflicts."""

import sqlalchemy as sa
from alembic import op

revision = "0005_gap_evidence"
down_revision = "0004_sync_checkpoints"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("quality_gaps", sa.Column("last_attempt_at", sa.DateTime(timezone=True)))
    op.add_column("quality_gaps", sa.Column("conflict_kind", sa.String(16)))
    # Only reclassify the exact omission message produced by the old sync.
    op.execute("""
        UPDATE quality_gaps SET status = 'unresolved'
        WHERE kind = 'candle' AND status = 'empty'
        AND detail = 'Coinbase omitted this closed bucket. No candle was invented.'
    """)
    op.execute("""
        UPDATE quality_gaps SET conflict_kind = 'provenance'
        WHERE kind = 'candle' AND status = 'conflict'
        AND detail LIKE
            'Incoming % matches OHLC but stored provenance is %. The stored row was kept.'
    """)


def downgrade() -> None:
    # Preserve the conservative classification even on older application versions.
    op.drop_column("quality_gaps", "conflict_kind")
    op.drop_column("quality_gaps", "last_attempt_at")
