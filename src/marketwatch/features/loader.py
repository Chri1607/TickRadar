"""Read feature inputs from PostgreSQL. Read-only: nothing is written or committed.

Candle rows are selected from the existing ``candles`` table rather than
through :func:`marketwatch.database.repository.query_candles`. That function
returns :class:`~marketwatch.ingestion.candles.Candle` objects, which reject
the ``estimated`` and ``synthetic`` provenance values the database check
still allows. Such a row must reach the feature pipeline so it can be
flagged, not crash the load.
"""

from __future__ import annotations

from datetime import datetime

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from marketwatch.database.models import CandleRow, Market, QualityGap
from marketwatch.database.repository import get_checkpoint
from marketwatch.features.config import DatasetRequest, FeatureConfig
from marketwatch.features.dataset import SourceData
from marketwatch.features.prepare import OPEN_NOTE_STATUSES, CandleNote, candles_frame
from marketwatch.ingestion.candles import format_utc

# Notes that matter to a feature row. ``resolved`` notes are history only.
_NOTE_STATUSES = (*sorted(OPEN_NOTE_STATUSES), "conflict", "empty")


def load_source(
    session: Session, request: DatasetRequest, config: FeatureConfig | None = None
) -> SourceData:
    """Load candles, candle notes, checkpoints, and trade-gap counts for the request."""
    config = config or FeatureConfig()
    start = request.load_start(config)
    end = request.effective_end
    rows = []
    for product, bucket, open_, high, low, close, volume, provenance in session.execute(
        select(
            Market.product_id,
            CandleRow.bucket_time,
            CandleRow.open,
            CandleRow.high,
            CandleRow.low,
            CandleRow.close,
            CandleRow.volume,
            CandleRow.provenance,
        )
        .select_from(CandleRow)
        .join(Market)
        .where(
            Market.product_id.in_(request.products),
            CandleRow.granularity_seconds == request.granularity,
            CandleRow.bucket_time >= start,
            CandleRow.bucket_time < end,
        )
        .order_by(Market.product_id.asc(), CandleRow.bucket_time.asc())
    ):
        rows.append(
            {
                "product_id": product,
                "bucket_start": bucket,
                "open": open_,
                "high": high,
                "low": low,
                "close": close,
                "volume": volume,
                "provenance": provenance,
            }
        )
    return SourceData(
        candles=candles_frame(rows),
        notes=tuple(_candle_notes(session, request, start, end)),
        open_trade_gaps=_open_trade_gaps(session, request.products),
        checkpoints=_checkpoints(session, request),
    )


def _candle_notes(
    session: Session, request: DatasetRequest, start: datetime, end: datetime
) -> list[CandleNote]:
    """Read currently stored note states, including changes after the as-of time."""
    result = session.execute(
        select(
            Market.product_id,
            QualityGap.bucket_time,
            QualityGap.status,
            QualityGap.conflict_kind,
        )
        .select_from(QualityGap)
        .join(Market)
        .where(
            Market.product_id.in_(request.products),
            QualityGap.kind == "candle",
            QualityGap.granularity_seconds == request.granularity,
            QualityGap.bucket_time.is_not(None),
            QualityGap.bucket_time >= start,
            QualityGap.bucket_time < end,
            QualityGap.status.in_(_NOTE_STATUSES),
        )
        .order_by(Market.product_id.asc(), QualityGap.bucket_time.asc(), QualityGap.id.asc())
    )
    return [CandleNote(product, bucket, status, kind) for product, bucket, status, kind in result]


def _open_trade_gaps(session: Session, products: tuple[str, ...]) -> dict[str, int]:
    """Trade-id notes have no bucket, so they are reported, not mapped to rows."""
    counts = dict(
        session.execute(
            select(Market.product_id, func.count())
            .select_from(QualityGap)
            .join(Market)
            .where(
                Market.product_id.in_(products),
                QualityGap.kind == "trade_id",
                QualityGap.status.in_(sorted(OPEN_NOTE_STATUSES)),
            )
            .group_by(Market.product_id)
        ).all()
    )
    return {product: int(counts.get(product, 0)) for product in products}


def _checkpoints(session: Session, request: DatasetRequest) -> dict[str, str | None]:
    result = {}
    for product in request.products:
        value = get_checkpoint(session, product, request.granularity)
        result[product] = format_utc(value) if value else None
    return result
