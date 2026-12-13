"""Relational schema for markets, candles, ingestion jobs, and sync checkpoints."""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    Numeric,
    String,
    Text,
    UniqueConstraint,
    func,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship


class Base(DeclarativeBase):
    """SQLAlchemy metadata shared with Alembic."""


class Market(Base):
    """One traded product, such as BTC-USD."""

    __tablename__ = "markets"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    product_id: Mapped[str] = mapped_column(String(32), nullable=False)
    base_asset: Mapped[str] = mapped_column(String(16), nullable=False)
    quote_asset: Mapped[str] = mapped_column(String(16), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )

    candles: Mapped[list[CandleRow]] = relationship(back_populates="market")
    jobs: Mapped[list[IngestionJob]] = relationship(back_populates="market")
    quality_gaps: Mapped[list[QualityGap]] = relationship(back_populates="market")
    checkpoints: Mapped[list[SyncCheckpoint]] = relationship(back_populates="market")

    __table_args__ = (UniqueConstraint("product_id", name="uq_markets_product_id"),)


class CandleRow(Base):
    """One persisted OHLCV bucket.

    The unique key is the candle identity used by ingestion: market,
    granularity, and bucket start. ``ingested_at`` is metadata about the
    write, not part of that identity.
    """

    __tablename__ = "candles"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    market_id: Mapped[int] = mapped_column(ForeignKey("markets.id"), nullable=False)
    bucket_time: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    granularity_seconds: Mapped[int] = mapped_column(Integer, nullable=False)
    open: Mapped[Decimal] = mapped_column(Numeric, nullable=False)
    high: Mapped[Decimal] = mapped_column(Numeric, nullable=False)
    low: Mapped[Decimal] = mapped_column(Numeric, nullable=False)
    close: Mapped[Decimal] = mapped_column(Numeric, nullable=False)
    volume: Mapped[Decimal] = mapped_column(Numeric, nullable=False)
    provenance: Mapped[str] = mapped_column(String(32), nullable=False)
    ingested_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )

    market: Mapped[Market] = relationship(back_populates="candles")

    __table_args__ = (
        UniqueConstraint(
            "market_id",
            "granularity_seconds",
            "bucket_time",
            name="uq_candles_market_granularity_bucket",
        ),
        CheckConstraint("granularity_seconds > 0", name="ck_candles_granularity_positive"),
        CheckConstraint(
            "open > 0 AND high > 0 AND low > 0 AND close > 0",
            name="ck_candles_prices_positive",
        ),
        CheckConstraint("volume >= 0", name="ck_candles_volume_non_negative"),
        CheckConstraint(
            "low <= open AND low <= close AND high >= open AND high >= close",
            name="ck_candles_ohlc",
        ),
        CheckConstraint(
            "provenance IN ('backfill', 'live', 'estimated', 'synthetic', 'recovered')",
            name="ck_candles_provenance",
        ),
    )


class IngestionJob(Base):
    """One historical or incremental download that was offered to the database.

    ``job_type`` is ``backfill`` for a manual historical write and
    ``incremental`` for a checkpointed sync. ``skipped_count`` counts rows
    that were already stored or held back because provenance differed.
    Duration is ``completed_at - started_at`` and is not stored separately.
    """

    __tablename__ = "ingestion_jobs"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    market_id: Mapped[int] = mapped_column(ForeignKey("markets.id"), nullable=False)
    requested_start: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    requested_end: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    granularity_seconds: Mapped[int] = mapped_column(Integer, nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False)
    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    received_count: Mapped[int] = mapped_column(Integer, nullable=False, server_default="0")
    persisted_count: Mapped[int] = mapped_column(Integer, nullable=False, server_default="0")
    missing_count: Mapped[int] = mapped_column(Integer, nullable=False, server_default="0")
    skipped_count: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default="0", default=0
    )
    job_type: Mapped[str] = mapped_column(
        String(16),
        nullable=False,
        server_default="backfill",
        default="backfill",
    )
    error_detail: Mapped[str | None] = mapped_column(Text)

    market: Mapped[Market] = relationship(back_populates="jobs")

    __table_args__ = (
        CheckConstraint(
            "status IN ('running', 'succeeded', 'failed')",
            name="ck_ingestion_jobs_status",
        ),
        CheckConstraint(
            "job_type IN ('backfill', 'incremental')",
            name="ck_ingestion_jobs_job_type",
        ),
        CheckConstraint("requested_start < requested_end", name="ck_ingestion_jobs_range"),
        CheckConstraint(
            "received_count >= 0 AND persisted_count >= 0 AND missing_count >= 0",
            name="ck_ingestion_jobs_counts",
        ),
        CheckConstraint("skipped_count >= 0", name="ck_ingestion_jobs_skipped_count"),
        Index("ix_ingestion_jobs_market_started", "market_id", "started_at"),
    )


class SyncCheckpoint(Base):
    """Exclusive end of the interval an incremental job has processed.

    ``covered_until`` is the end of a half-open interval that was fetched,
    validated, and recorded. Recording includes an inserted candle, an
    identical row that was already stored, a provenance conflict that left
    the stored row unchanged, or a quality note. It is not the latest
    candle timestamp, and it does not mean every bucket has a candle.

    The value moves only forward, and only in the same transaction as those
    writes. A rolled-back transaction leaves it where it was. Empty minutes
    and unresolved minutes stay in ``quality_gaps``, not in this timestamp.
    """

    __tablename__ = "sync_checkpoints"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    market_id: Mapped[int] = mapped_column(ForeignKey("markets.id"), nullable=False)
    granularity_seconds: Mapped[int] = mapped_column(Integer, nullable=False)
    covered_until: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )

    market: Mapped[Market] = relationship(back_populates="checkpoints")

    __table_args__ = (
        UniqueConstraint(
            "market_id",
            "granularity_seconds",
            name="uq_sync_checkpoints_market_granularity",
        ),
        CheckConstraint(
            "granularity_seconds IN (60, 300)",
            name="ck_sync_checkpoints_granularity",
        ),
    )


class QualityGap(Base):
    """One trade-id range or one candle bucket that needed a quality note.

    Plain complete live candles stay in ``candles`` and do not get a row
    here. Empty, conflicting, and unresolved buckets do.
    """

    __tablename__ = "quality_gaps"

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True)
    market_id: Mapped[int] = mapped_column(ForeignKey("markets.id"), nullable=False)
    kind: Mapped[str] = mapped_column(String(16), nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False)
    granularity_seconds: Mapped[int | None] = mapped_column(Integer)
    bucket_time: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    from_trade_id: Mapped[int | None] = mapped_column(BigInteger)
    to_trade_id: Mapped[int | None] = mapped_column(BigInteger)
    detail: Mapped[str | None] = mapped_column(Text)
    detected_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    last_attempt_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    conflict_kind: Mapped[str | None] = mapped_column(String(16))
    resolved_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    market: Mapped[Market] = relationship(back_populates="quality_gaps")

    __table_args__ = (
        CheckConstraint("kind IN ('trade_id', 'candle')", name="ck_quality_gaps_kind"),
        CheckConstraint(
            "status IN ('suspected', 'confirmed', 'resolved', 'unresolved', "
            "'empty', 'conflict', 'partial')",
            name="ck_quality_gaps_status",
        ),
        CheckConstraint(
            "from_trade_id IS NULL OR to_trade_id IS NULL OR from_trade_id <= to_trade_id",
            name="ck_quality_gaps_trade_bounds",
        ),
        Index("ix_quality_gaps_market_kind", "market_id", "kind"),
    )
