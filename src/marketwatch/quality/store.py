"""Persist reconciled candles and quality notes in one transaction.

The caller commits. A conflict while inserting candles rolls the quality
notes back with them, so a failed repair does not leave a partial batch.
Partial live candles are not inserted. An empty minute is a quality note,
not a fabricated candle.
"""

from __future__ import annotations

from datetime import UTC, datetime

from sqlalchemy.orm import Session

from marketwatch.database.repository import insert_candles, upsert_quality_gap
from marketwatch.ingestion.candles import Candle
from marketwatch.quality.report import QualityReport


def record_persist_failure(
    session: Session,
    report: QualityReport,
    message: str,
    *,
    detected_at: datetime | None = None,
) -> None:
    """Store a conflict note after a candle transaction has rolled back.

    This write is its own transaction. It does not insert candles, so a
    provenance mismatch remains visible after the failed batch is gone.
    """
    moment = detected_at or datetime.now(UTC)
    targets = [
        decision
        for decision in report.decisions
        if decision.action in {"store", "conflict"} and decision.candle is not None
    ]
    if not targets:
        upsert_quality_gap(
            session,
            report.products[0] if report.products else "BTC-USD",
            kind="candle",
            status="conflict",
            detected_at=moment,
            detail=message,
        )
        return
    for decision in targets:
        candle = decision.candle
        if candle is None:
            continue
        upsert_quality_gap(
            session,
            candle.product_id,
            kind="candle",
            status="conflict",
            detected_at=moment,
            granularity=candle.granularity,
            bucket_time=candle.timestamp,
            detail=message,
        )


def save_quality(
    session: Session, report: QualityReport, *, detected_at: datetime | None = None
) -> None:
    """Write one report. Does not commit."""
    moment = detected_at or datetime.now(UTC)
    for gap in report.gaps:
        upsert_quality_gap(
            session,
            gap.product_id,
            kind="trade_id",
            status=gap.status,
            detected_at=moment,
            from_trade_id=gap.start_id,
            to_trade_id=gap.end_id,
            detail=gap.detail,
            resolved_at=moment if gap.status == "resolved" else None,
        )
    for decision in report.decisions:
        record = decision.record
        if decision.action == "unresolved" or record.kind in {"empty", "conflict"}:
            upsert_quality_gap(
                session,
                record.product_id,
                kind="candle",
                status=record.kind if record.kind in {"empty", "conflict"} else "unresolved",
                detected_at=moment,
                granularity=record.granularity,
                bucket_time=record.bucket,
                detail=decision.reason,
                resolved_at=None,
            )
    grouped: dict[tuple[str, int], list[Candle]] = {}
    for decision in report.decisions:
        if decision.action in {"store", "conflict"} and decision.candle is not None:
            candle = decision.candle
            grouped.setdefault((candle.product_id, candle.granularity), []).append(candle)
    for batch in grouped.values():
        insert_candles(session, batch)
