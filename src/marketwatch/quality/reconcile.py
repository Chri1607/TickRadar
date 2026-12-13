"""Choose one candle when live, recovered, and REST views overlap.

Precedence:

1. A complete live bucket with no confirmed trade-id hole is kept.
   If the REST candle differs, the difference is recorded and the live
   row is not replaced. A complete observation is direct evidence.
2. A recovered candle is kept when the remembered prints for that bucket
   have no id hole. REST is compared and a difference is a conflict.
   The recovered row is not replaced, because the prints are the repair.
3. A partial, interrupted, incomplete, or missing bucket is replaced by
   the REST candle when that request returns one. The partial live candle
   is not stored as history. Provenance stays ``backfill``.
4. If none of those sources can fill the bucket, it stays unresolved.
   No price or volume is invented.

Identical values, including provenance, are one row. A second write is a
no-op at the database. The same OHLC with a different provenance is a
conflict. The stored row stays. The repository is not relaxed to treat
those rows as identical.
"""

from __future__ import annotations

from dataclasses import dataclass

from marketwatch.ingestion.candles import Candle
from marketwatch.quality.gaps import (
    COMPLETE,
    CONFLICT,
    EMPTY,
    INCOMPLETE,
    INTERRUPTED,
    MISSING,
    PARTIAL,
    IntervalRecord,
)

STORE = "store"
SKIP = "skip"
UNRESOLVED_ACTION = "unresolved"
CONFLICT_ACTION = "conflict"
_REPAIRABLE = frozenset({PARTIAL, INCOMPLETE, INTERRUPTED, MISSING})


@dataclass(frozen=True, slots=True)
class Decision:
    """What to persist for one bucket. ``candle`` is None when nothing is stored."""

    action: str
    candle: Candle | None
    reason: str
    record: IntervalRecord


def reconcile(
    record: IntervalRecord,
    live: Candle | None,
    recovered: Candle | None,
    historical: Candle | None,
) -> Decision:
    """Return the storage decision for one classified bucket."""
    if record.kind == EMPTY:
        return Decision(SKIP, None, "legitimate empty interval", record)
    if record.kind == COMPLETE and live is not None:
        return _keep(record, live, historical, "complete live observation")
    if recovered is not None and record.kind in {COMPLETE, INCOMPLETE}:
        return _keep(record, recovered, historical, "recovered prints cover the bucket")
    if record.kind in _REPAIRABLE and historical is not None:
        return Decision(
            STORE,
            historical,
            "REST candle replaces an incomplete observation",
            record,
        )
    if record.kind in _REPAIRABLE:
        return Decision(UNRESOLVED_ACTION, None, "exact recovery is unavailable", record)
    if live is not None:
        return _keep(record, live, historical, "live observation")
    return Decision(SKIP, None, "nothing to store", record)


def _keep(
    record: IntervalRecord,
    chosen: Candle,
    historical: Candle | None,
    reason: str,
) -> Decision:
    if historical is not None and not _same_ohlcv(chosen, historical):
        conflict = IntervalRecord(
            record.product_id,
            record.granularity,
            record.bucket,
            CONFLICT,
            f"{reason}; REST candle differs and was not written",
        )
        return Decision(CONFLICT_ACTION, chosen, conflict.detail, conflict)
    return Decision(STORE, chosen, reason, record)


def _same_ohlcv(left: Candle, right: Candle) -> bool:
    return (
        left.open == right.open
        and left.high == right.high
        and left.low == right.low
        and left.close == right.close
        and left.volume == right.volume
    )
