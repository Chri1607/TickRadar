"""Bounded REST repair. This is not a second WebSocket client.

The public trades route returns the latest prints, newest first, in pages
of at most 1000. ``CB-AFTER`` asks for the older page. Paging stops at
``max_pages``. Older holes that those pages do not contain stay unresolved.

A fetched print is folded into a bucket only while that bucket is still
open and the deduplicator accepts it. A closed bucket is not patched.
Historical candles can replace that bucket. They cannot recreate the
missing prints.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta

from marketwatch.aggregation.engine import CandleObservation, TradeAggregator, bucket_start
from marketwatch.ingestion.candles import PROVENANCE_RECOVERED, Candle
from marketwatch.ingestion.client import CoinbaseRestClient
from marketwatch.ingestion.history import fetch_historical_candles
from marketwatch.ingestion.trades import Trade
from marketwatch.quality.dedup import ACCEPTED, CONFLICT, DUPLICATE, TradeDeduper

DEFAULT_MAX_TRADE_PAGES = 3
DEFAULT_TRADE_PAGE_LIMIT = 100
DEFAULT_MAX_CANDLE_REQUESTS = 2
DEFAULT_TRADE_PAGE_BUDGET = 6
DEFAULT_CANDLE_REQUEST_BUDGET = 4


def fetch_missing_trades(
    client: CoinbaseRestClient,
    product_id: str,
    missing_ids: set[int],
    *,
    max_pages: int = DEFAULT_MAX_TRADE_PAGES,
    limit: int = DEFAULT_TRADE_PAGE_LIMIT,
) -> tuple[tuple[Trade, ...], int]:
    """Page backward until the ids are found, the cursor stops, or the cap is hit."""
    if max_pages < 1:
        raise ValueError("max_pages must be at least 1.")
    wanted = set(missing_ids)
    found: list[Trade] = []
    cursor: str | None = None
    pages = 0
    while wanted and pages < max_pages:
        page = client.fetch_trade_page(product_id, after=cursor, limit=limit)
        pages += 1
        for trade in page.trades:
            if trade.trade_id in wanted:
                found.append(trade)
                wanted.discard(trade.trade_id)
        if not page.trades or not page.after_cursor or page.after_cursor == cursor:
            break
        cursor = page.after_cursor
    return tuple(found), pages


@dataclass(frozen=True, slots=True)
class FoldResult:
    """What a recovery fold did with one batch of prints."""

    applied: tuple[Trade, ...]
    observations: tuple[CandleObservation, ...]
    duplicates: int
    conflicts: int
    closed: int


def fold_available(
    aggregator: TradeAggregator,
    deduper: TradeDeduper,
    trades: tuple[Trade, ...] | list[Trade],
) -> FoldResult:
    """Apply recovered prints that the open buckets can still accept.

    Prints are applied in ``(exchange_time, trade_id)`` order. Observations
    emitted by ``add`` are returned to the caller. A print for a closed
    bucket is counted and not applied, so it cannot change provenance.
    """
    ordered = sorted(trades, key=lambda trade: (trade.exchange_time, trade.trade_id))
    applied: list[Trade] = []
    observations: list[CandleObservation] = []
    duplicates = 0
    conflicts = 0
    closed = 0
    for trade in ordered:
        decision = deduper.consider(trade)
        if decision == DUPLICATE:
            duplicates += 1
            continue
        if decision == CONFLICT:
            conflicts += 1
            continue
        if decision != ACCEPTED:
            continue
        if not aggregator.would_accept(trade):
            closed += 1
            continue
        observations.extend(aggregator.add(trade))
        applied.append(trade)
    return FoldResult(tuple(applied), tuple(observations), duplicates, conflicts, closed)


def candle_from_prints(
    product_id: str,
    granularity: int,
    bucket: datetime,
    trades: tuple[Trade, ...],
    *,
    preceding: Trade | None = None,
    following: Trade | None = None,
    announced_last_id: int | None = None,
) -> Candle | None:
    """Rebuild one bucket only when the prints prove the whole bucket.

    Contiguous ids inside the cache are not enough. The id just before
    the first print must be known and must fall before the bucket, and
    the id just after the last print must fall at or after the bucket
    end. A heartbeat ``last_trade_id`` equal to the last print is enough
    trailing evidence when no later id exists. Identical repeats are
    collapsed. A conflicting repeat, an internal hole, a missing edge,
    or an evicted neighbor returns None. Nothing is invented.
    """
    inside = _unique_prints(product_id, granularity, bucket, trades)
    if inside is None or not inside:
        return None
    ids = sorted(inside)
    if ids[-1] - ids[0] + 1 != len(ids):
        return None
    if not _leading_is_proven(preceding, product_id, granularity, bucket, ids[0]):
        return None
    bucket_end = bucket + timedelta(seconds=granularity)
    if not _trailing_is_proven(following, product_id, bucket_end, ids[-1], announced_last_id):
        return None
    fresh = TradeAggregator([product_id], [granularity], observed_from=bucket)
    emitted: list[Candle] = []
    for trade_id in ids:
        for observation in fresh.add(inside[trade_id]):
            emitted.append(observation.candle)
    for observation in fresh.close(bucket + timedelta(seconds=granularity)):
        emitted.append(observation.candle)
    matched = [candle for candle in emitted if candle.timestamp == bucket]
    if len(matched) != 1 or fresh.stats.late:
        return None
    candle = matched[0]
    return Candle(
        product_id=candle.product_id,
        timestamp=candle.timestamp,
        open=candle.open,
        high=candle.high,
        low=candle.low,
        close=candle.close,
        volume=candle.volume,
        granularity=candle.granularity,
        provenance=PROVENANCE_RECOVERED,
    )


def fetch_repair_candles(
    client: CoinbaseRestClient,
    product_id: str,
    granularity: int,
    buckets: tuple[datetime, ...] | list[datetime],
    *,
    max_requests: int = DEFAULT_MAX_CANDLE_REQUESTS,
) -> tuple[Candle, ...]:
    """Download REST candles for specific closed buckets, within a request cap."""
    if not buckets:
        return ()
    start = min(buckets)
    end = max(buckets) + timedelta(seconds=granularity)
    download = fetch_historical_candles(
        client,
        product_id,
        start,
        end,
        granularity,
        max_requests=max_requests,
        page_delay_seconds=0,
        sleep=lambda _seconds: None,
    )
    wanted = set(buckets)
    return tuple(candle for candle in download.candles if candle.timestamp in wanted)


def _unique_prints(
    product_id: str,
    granularity: int,
    bucket: datetime,
    trades: tuple[Trade, ...],
) -> dict[int, Trade] | None:
    found: dict[int, Trade] = {}
    for trade in trades:
        if trade.product_id != product_id:
            continue
        if bucket_start(trade.exchange_time, granularity) != bucket:
            continue
        current = found.get(trade.trade_id)
        if current is None:
            found[trade.trade_id] = trade
            continue
        if _same_print(current, trade):
            continue
        return None
    return found


def _same_print(left: Trade, right: Trade) -> bool:
    return (
        left.price == right.price
        and left.size == right.size
        and left.exchange_time == right.exchange_time
        and left.side == right.side
    )


def _leading_is_proven(
    preceding: Trade | None,
    product_id: str,
    granularity: int,
    bucket: datetime,
    first_id: int,
) -> bool:
    if preceding is None or preceding.product_id != product_id:
        return False
    if preceding.trade_id != first_id - 1:
        return False
    return (
        preceding.exchange_time < bucket
        and bucket_start(preceding.exchange_time, granularity) < bucket
    )


def _trailing_is_proven(
    following: Trade | None,
    product_id: str,
    bucket_end: datetime,
    last_id: int,
    announced_last_id: int | None,
) -> bool:
    if (
        following is not None
        and following.product_id == product_id
        and following.trade_id == last_id + 1
        and following.exchange_time >= bucket_end
    ):
        return True
    return announced_last_id == last_id
