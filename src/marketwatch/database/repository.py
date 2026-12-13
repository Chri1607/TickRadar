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

from sqlalchemy import func, select, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from marketwatch.database.errors import CandleConflictError, PersistenceError
from marketwatch.database.models import CandleRow, IngestionJob, Market, QualityGap, SyncCheckpoint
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
        job_type="backfill",
        received_count=len(download.candles),
        persisted_count=0,
        missing_count=len(download.missing_timestamps),
        skipped_count=0,
    )
    session.add(job)
    session.flush()
    return job


def complete_ingestion_job(
    session: Session,
    job_id: int,
    inserted: int,
    *,
    skipped: int | None = None,
    received: int | None = None,
    missing: int | None = None,
) -> IngestionJob:
    """Mark a job succeeded and store how many new rows this run inserted."""
    job = session.get(IngestionJob, job_id)
    if job is None:
        raise PersistenceError(f"Ingestion job {job_id} does not exist.")
    job.status = "succeeded"
    job.persisted_count = inserted
    if skipped is not None:
        job.skipped_count = skipped
    if received is not None:
        job.received_count = received
    if missing is not None:
        job.missing_count = missing
    job.completed_at = datetime.now(UTC)
    session.flush()
    return job


def fail_ingestion_job(
    session: Session,
    job_id: int,
    error: str,
    *,
    received: int | None = None,
) -> IngestionJob:
    """Mark a job failed. Candle rows from the failed batch are not committed."""
    job = session.get(IngestionJob, job_id)
    if job is None:
        raise PersistenceError(f"Ingestion job {job_id} does not exist.")
    job.status = "failed"
    job.persisted_count = 0
    if received is not None:
        job.received_count = received
    job.error_detail = error[:4000]
    job.completed_at = datetime.now(UTC)
    session.flush()
    return job


def start_incremental_job(
    session: Session,
    product_id: str,
    granularity: int,
    start: datetime,
    end: datetime,
) -> IngestionJob:
    """Commit-ready running row for one incremental product and granularity.

    Counts stay at zero until the fetch and the candle transaction finish.
    The caller commits this row before either of those steps.
    """
    market = get_or_create_market(session, product_id)
    job = IngestionJob(
        market_id=market.id,
        requested_start=start,
        requested_end=end,
        granularity_seconds=granularity,
        status="running",
        job_type="incremental",
        received_count=0,
        persisted_count=0,
        missing_count=0,
        skipped_count=0,
    )
    session.add(job)
    session.flush()
    return job


def find_candle_row(
    session: Session,
    product_id: str,
    granularity: int,
    bucket: datetime,
) -> CandleRow | None:
    """Return the stored candle for one identity, if it exists."""
    product = require_product(product_id)
    return session.scalar(
        select(CandleRow)
        .join(Market)
        .where(
            Market.product_id == product,
            CandleRow.granularity_seconds == granularity,
            CandleRow.bucket_time == bucket,
        )
    )


def get_checkpoint(session: Session, product_id: str, granularity: int) -> datetime | None:
    """Return ``covered_until`` for one product and granularity."""
    product = require_product(product_id)
    row = session.scalar(
        select(SyncCheckpoint)
        .join(Market)
        .where(
            Market.product_id == product,
            SyncCheckpoint.granularity_seconds == granularity,
        )
    )
    if row is None:
        return None
    return _as_utc(row.covered_until)


def advance_checkpoint(
    session: Session,
    product_id: str,
    granularity: int,
    covered_until: datetime,
) -> datetime:
    """Move a checkpoint forward. A value at or behind the current one is ignored."""
    market = get_or_create_market(session, product_id)
    target = _as_utc(covered_until)
    row = session.scalar(
        select(SyncCheckpoint).where(
            SyncCheckpoint.market_id == market.id,
            SyncCheckpoint.granularity_seconds == granularity,
        )
    )
    if row is None:
        session.add(
            SyncCheckpoint(
                market_id=market.id,
                granularity_seconds=granularity,
                covered_until=target,
                updated_at=datetime.now(UTC),
            )
        )
        session.flush()
        return target
    current = _as_utc(row.covered_until)
    if target > current:
        row.covered_until = target
        row.updated_at = datetime.now(UTC)
        session.flush()
        return target
    return current


def list_checkpoints(session: Session) -> list[SyncCheckpoint]:
    """Return every checkpoint, ordered by product and granularity."""
    return list(
        session.scalars(
            select(SyncCheckpoint)
            .join(Market)
            .order_by(Market.product_id.asc(), SyncCheckpoint.granularity_seconds.asc())
        ).all()
    )


def list_recent_jobs(session: Session, limit: int = 20) -> list[IngestionJob]:
    """Return the newest ingestion jobs, newest first."""
    return list(
        session.scalars(select(IngestionJob).order_by(IngestionJob.id.desc()).limit(limit)).all()
    )


def list_due_candle_gaps(
    session: Session,
    product_id: str,
    granularity: int,
    *,
    detected_before: datetime,
    bucket_start: datetime,
    bucket_end: datetime,
    limit: int,
) -> list[datetime]:
    """Return unresolved candle buckets that are eligible for one retry.

    Trade-id notes are not returned. A candle repair does not close them.
    """
    product = require_product(product_id)
    rows = session.scalars(
        select(QualityGap.bucket_time)
        .join(Market)
        .where(
            Market.product_id == product,
            QualityGap.kind == "candle",
            QualityGap.status.in_(("unresolved", "confirmed", "suspected", "partial")),
            QualityGap.granularity_seconds == granularity,
            QualityGap.bucket_time.is_not(None),
            QualityGap.bucket_time >= bucket_start,
            QualityGap.bucket_time < bucket_end,
            func.coalesce(QualityGap.last_attempt_at, QualityGap.detected_at) <= detected_before,
        )
        .order_by(QualityGap.bucket_time.asc())
        .limit(limit)
    ).all()
    return [_as_utc(value) for value in rows if value is not None]


def resolve_candle_note(
    session: Session,
    product_id: str,
    granularity: int,
    bucket: datetime,
    *,
    resolved_at: datetime,
    detail: str,
) -> None:
    """Mark an existing candle note resolved. A missing note is left missing.

    A conflict note is not changed. Clean candles do not gain a quality row.
    """
    market = get_or_create_market(session, product_id)
    existing = session.scalar(
        _gap_lookup(
            market.id,
            kind="candle",
            granularity=granularity,
            bucket_time=bucket,
            from_trade_id=None,
            to_trade_id=None,
        )
    )
    if existing is None or existing.status == "conflict":
        return
    existing.status = "resolved"
    existing.resolved_at = resolved_at
    existing.detail = detail
    session.flush()


def touch_candle_gaps(
    session: Session,
    product_id: str,
    granularity: int,
    start: datetime,
    end: datetime,
    attempted_at: datetime,
) -> None:
    """Defer open candle notes in this attempted range, including overlap."""
    market_id = select(Market.id).where(Market.product_id == product_id).scalar_subquery()
    session.execute(
        update(QualityGap)
        .where(
            QualityGap.market_id == market_id,
            QualityGap.kind == "candle",
            QualityGap.granularity_seconds == granularity,
            QualityGap.bucket_time >= start,
            QualityGap.bucket_time < end,
            QualityGap.status.in_(("unresolved", "confirmed", "suspected", "partial")),
        )
        .values(last_attempt_at=attempted_at)
    )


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
    conflict_kind: str | None = None,
    attempted_at: datetime | None = None,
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
            last_attempt_at=attempted_at,
            conflict_kind=conflict_kind,
            resolved_at=resolved_at,
        )
        session.add(row)
        session.flush()
        return row
    if kind == "candle":
        # A weaker observation cannot clear an audited conflict.
        if existing.status == "conflict" and conflict_kind != "ohlcv":
            return existing
        if attempted_at is not None:
            if existing.status == "empty":
                return existing
            existing.last_attempt_at = attempted_at
            if existing.status in {"unresolved", "confirmed", "suspected", "partial"}:
                return existing
        existing.conflict_kind = conflict_kind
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
