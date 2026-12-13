"""PostgreSQL access for markets, candles, and ingestion jobs.

Conflict policy: the candle identity is market + granularity + bucket
timestamp. Inserting an identical row again is a no-op. Inserting a
different open, high, low, close, volume, or provenance for that identity
raises :class:`CandleConflictError` and does not change the stored row.
``ingested_at`` is write metadata and is not part of the comparison.

``insert_candles`` does not commit. The caller owns the transaction, so a
conflict rolls back every row from that batch.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime

from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from marketwatch.database.errors import CandleConflictError, PersistenceError
from marketwatch.database.models import CandleRow, IngestionJob, Market, QualityGap
from marketwatch.ingestion.candles import Candle, require_product
from marketwatch.ingestion.history import HistoricalCandles


@dataclass(frozen=True, slots=True)
class InsertCounts:
    """How many rows a batch inserted, and how many identical rows it skipped."""

    inserted: int
    already_stored: int


def get_or_create_market(session: Session, product_id: str) -> Market:
    """Return the market row for a supported product, creating it once."""
    product = require_product(product_id)
    base_asset, quote_asset = product.split("-", 1)
    session.execute(
        pg_insert(Market)
        .values(product_id=product, base_asset=base_asset, quote_asset=quote_asset)
        .on_conflict_do_nothing(index_elements=["product_id"])
    )
    market = session.scalar(select(Market).where(Market.product_id == product))
    if market is None:
        raise PersistenceError(f"Market {product} could not be created.")
    return market


def insert_candles(session: Session, candles: Sequence[Candle]) -> InsertCounts:
    """Insert a batch of validated candles for one product and granularity."""
    if not candles:
        return InsertCounts(inserted=0, already_stored=0)
    _require_uniform_batch(candles)
    market = get_or_create_market(session, candles[0].product_id)
    values = [_candle_values(market.id, candle) for candle in candles]
    inserted_times = set(
        session.scalars(
            pg_insert(CandleRow)
            .values(values)
            .on_conflict_do_nothing(constraint="uq_candles_market_granularity_bucket")
            .returning(CandleRow.bucket_time)
        )
    )
    inserted_epochs = {_as_utc(value) for value in inserted_times}
    pending = [candle for candle in candles if _as_utc(candle.timestamp) not in inserted_epochs]
    if not pending:
        return InsertCounts(inserted=len(candles), already_stored=0)

    existing = session.scalars(
        select(CandleRow).where(
            CandleRow.market_id == market.id,
            CandleRow.granularity_seconds == candles[0].granularity,
            CandleRow.bucket_time.in_([candle.timestamp for candle in pending]),
        )
    ).all()
    stored = {_as_utc(row.bucket_time): row for row in existing}
    conflicts: list[datetime] = []
    identical = 0
    for candle in pending:
        row = stored.get(_as_utc(candle.timestamp))
        if row is None:
            raise PersistenceError(
                f"Candle {_as_utc(candle.timestamp).isoformat()} was neither inserted nor found."
            )
        if _same_values(row, candle):
            identical += 1
        else:
            conflicts.append(_as_utc(candle.timestamp))
    if conflicts:
        shown = ", ".join(item.strftime("%Y-%m-%dT%H:%M:%SZ") for item in conflicts[:5])
        raise CandleConflictError(
            "Existing candles differ for "
            f"{candles[0].product_id} at {shown}. Stored rows were not overwritten."
        )
    return InsertCounts(inserted=len(inserted_epochs), already_stored=identical)


def query_candles(
    session: Session,
    product_id: str,
    granularity: int,
    start: datetime,
    end: datetime,
) -> list[Candle]:
    """Return candles in ``[start, end)``, oldest bucket first."""
    product = require_product(product_id)
    rows = session.scalars(
        select(CandleRow)
        .join(Market)
        .where(
            Market.product_id == product,
            CandleRow.granularity_seconds == granularity,
            CandleRow.bucket_time >= start,
            CandleRow.bucket_time < end,
        )
        .order_by(CandleRow.bucket_time.asc())
    ).all()
    return [_to_candle(product, row) for row in rows]


def count_candles(
    session: Session,
    product_id: str,
    granularity: int,
    start: datetime,
    end: datetime,
) -> int:
    """Count stored candles in ``[start, end)``."""
    product = require_product(product_id)
    value = session.scalar(
        select(func.count())
        .select_from(CandleRow)
        .join(Market)
        .where(
            Market.product_id == product,
            CandleRow.granularity_seconds == granularity,
            CandleRow.bucket_time >= start,
            CandleRow.bucket_time < end,
        )
    )
    return int(value or 0)


def start_ingestion_job(session: Session, download: HistoricalCandles) -> IngestionJob:
    """Record that a historical download is being written."""
    market = get_or_create_market(session, download.product_id)
    job = IngestionJob(
        market_id=market.id,
        requested_start=download.start,
        requested_end=download.end,
        granularity_seconds=download.granularity,
        status="running",
        received_count=len(download.candles),
        persisted_count=0,
        missing_count=len(download.missing_timestamps),
    )
    session.add(job)
    session.flush()
    return job


def complete_ingestion_job(session: Session, job_id: int, inserted: int) -> IngestionJob:
    """Mark a job succeeded and store how many new rows this run inserted."""
    job = session.get(IngestionJob, job_id)
    if job is None:
        raise PersistenceError(f"Ingestion job {job_id} does not exist.")
    job.status = "succeeded"
    job.persisted_count = inserted
    job.completed_at = datetime.now(UTC)
    session.flush()
    return job


def fail_ingestion_job(session: Session, job_id: int, error: str) -> IngestionJob:
    """Mark a job failed. Candle rows from the failed batch are not committed."""
    job = session.get(IngestionJob, job_id)
    if job is None:
        raise PersistenceError(f"Ingestion job {job_id} does not exist.")
    job.status = "failed"
    job.persisted_count = 0
    job.error_detail = error[:4000]
    job.completed_at = datetime.now(UTC)
    session.flush()
    return job


def upsert_quality_gap(
    session: Session,
    product_id: str,
    *,
    kind: str,
    status: str,
    detected_at: datetime,
    granularity: int | None = None,
    bucket_time: datetime | None = None,
    from_trade_id: int | None = None,
    to_trade_id: int | None = None,
    detail: str = "",
    resolved_at: datetime | None = None,
) -> QualityGap:
    """Insert a quality note or update its status. The identity is not duplicated.

    One process writes these notes. A unique index is not used, because
    the nullable columns do not make a reliable key. ``from_trade_id``
    cannot be greater than ``to_trade_id``.
    """
    if from_trade_id is not None and to_trade_id is not None and from_trade_id > to_trade_id:
        raise PersistenceError("A trade-id gap cannot end before it starts.")
    market = get_or_create_market(session, product_id)
    existing = session.scalar(
        _gap_lookup(
            market.id,
            kind=kind,
            granularity=granularity,
            bucket_time=bucket_time,
            from_trade_id=from_trade_id,
            to_trade_id=to_trade_id,
        )
    )
    if existing is None:
        row = QualityGap(
            market_id=market.id,
            kind=kind,
            status=status,
            granularity_seconds=granularity,
            bucket_time=bucket_time,
            from_trade_id=from_trade_id,
            to_trade_id=to_trade_id,
            detail=detail or None,
            detected_at=detected_at,
            resolved_at=resolved_at,
        )
        session.add(row)
        session.flush()
        return row
    existing.status = status
    existing.detail = detail or None
    existing.resolved_at = resolved_at
    session.flush()
    return existing


def list_quality_gaps(session: Session, product_id: str) -> list[QualityGap]:
    """Return quality notes for one product, oldest id first."""
    product = require_product(product_id)
    return list(
        session.scalars(
            select(QualityGap)
            .join(Market)
            .where(Market.product_id == product)
            .order_by(QualityGap.id.asc())
        ).all()
    )


def _gap_lookup(
    market_id: int,
    *,
    kind: str,
    granularity: int | None,
    bucket_time: datetime | None,
    from_trade_id: int | None,
    to_trade_id: int | None,
):
    statement = select(QualityGap).where(QualityGap.market_id == market_id, QualityGap.kind == kind)
    if kind == "trade_id":
        return statement.where(
            QualityGap.from_trade_id == from_trade_id,
            QualityGap.to_trade_id == to_trade_id,
        )
    return statement.where(
        QualityGap.granularity_seconds == granularity,
        QualityGap.bucket_time == bucket_time,
    )


def list_ingestion_jobs(session: Session, product_id: str) -> list[IngestionJob]:
    """Return ingestion jobs for one product, oldest first."""
    product = require_product(product_id)
    return list(
        session.scalars(
            select(IngestionJob)
            .join(Market)
            .where(Market.product_id == product)
            .order_by(IngestionJob.id.asc())
        ).all()
    )


def _require_uniform_batch(candles: Sequence[Candle]) -> None:
    products = {candle.product_id for candle in candles}
    granularities = {candle.granularity for candle in candles}
    timestamps = [_as_utc(candle.timestamp) for candle in candles]
    if len(products) != 1 or len(granularities) != 1:
        raise PersistenceError("A candle batch must contain one product and one granularity.")
    if len(timestamps) != len(set(timestamps)):
        raise PersistenceError("A candle batch contains duplicate timestamps.")


def _candle_values(market_id: int, candle: Candle) -> dict[str, object]:
    return {
        "market_id": market_id,
        "bucket_time": _as_utc(candle.timestamp),
        "granularity_seconds": candle.granularity,
        "open": candle.open,
        "high": candle.high,
        "low": candle.low,
        "close": candle.close,
        "volume": candle.volume,
        "provenance": candle.provenance,
    }


def _same_values(row: CandleRow, candle: Candle) -> bool:
    return (
        row.granularity_seconds == candle.granularity
        and row.open == candle.open
        and row.high == candle.high
        and row.low == candle.low
        and row.close == candle.close
        and row.volume == candle.volume
        and row.provenance == candle.provenance
    )


def _to_candle(product_id: str, row: CandleRow) -> Candle:
    return Candle(
        product_id=product_id,
        timestamp=_as_utc(row.bucket_time),
        open=row.open,
        high=row.high,
        low=row.low,
        close=row.close,
        volume=row.volume,
        granularity=row.granularity_seconds,
        provenance=row.provenance,
    )


def _as_utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise PersistenceError("Candle timestamps stored in PostgreSQL must be timezone-aware.")
    return value.astimezone(UTC)
