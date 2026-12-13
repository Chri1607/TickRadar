"""Run deduplication, gap notes, and one bounded repair pass.

The WebSocket reconnect stays in ``CoinbaseTradeFeed``. This module only
decides which prints to keep and when to call REST. It does not open a
second socket and it does not schedule a later job.

REST calls run in a worker thread via ``asyncio.to_thread``. The event
loop keeps running, so a slow response does not freeze every task.
Cancelling the await does not cancel the underlying HTTP call. The
client must not be closed until that call returns. State changes to the
aggregator and the gap tracker happen on the event-loop thread, after
the thread has returned, and before the next trade is applied.

One run keeps the emitted observations and the classified intervals.
That is bounded by the collection limit and the gap-range cap. It is
not a raw-trade archive. The deduplicator still forgets identities
beyond its capacity. Recovered provenance is recorded on the buckets a
recovered print was actually applied to, so eviction cannot relabel a
candle or leave a label behind for a print that was not applied.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable
from datetime import datetime, timedelta

from marketwatch.aggregation.engine import CandleObservation, TradeAggregator, bucket_start
from marketwatch.aggregation.stream import aggregate_feed
from marketwatch.ingestion.candles import PROVENANCE_RECOVERED, Candle
from marketwatch.ingestion.client import CoinbaseRestClient
from marketwatch.ingestion.errors import IngestionError
from marketwatch.ingestion.feed import CoinbaseTradeFeed
from marketwatch.ingestion.trades import Heartbeat, Trade
from marketwatch.quality.dedup import ACCEPTED, TradeDeduper
from marketwatch.quality.gaps import (
    RESOLVED,
    UNRESOLVED,
    GapTracker,
    IntervalRecord,
    classify_intervals,
)
from marketwatch.quality.reconcile import Decision, reconcile
from marketwatch.quality.recover import (
    DEFAULT_CANDLE_REQUEST_BUDGET,
    DEFAULT_TRADE_PAGE_BUDGET,
    candle_from_prints,
    fetch_missing_trades,
    fetch_repair_candles,
    fold_available,
)
from marketwatch.quality.report import QualityReport, summarize

_REPAIR = frozenset({"partial", "incomplete", "interrupted", "missing"})


async def watch_quality(
    feed: CoinbaseTradeFeed,
    aggregator: TradeAggregator,
    *,
    clock: Callable[[], datetime],
    max_events: int | None = None,
    duration: float | None = None,
    deduper: TradeDeduper | None = None,
    tracker: GapTracker | None = None,
    client: CoinbaseRestClient | None = None,
    recover: bool = True,
    max_trade_pages: int = 3,
    trade_page_limit: int = 100,
    trade_page_budget: int = DEFAULT_TRADE_PAGE_BUDGET,
    candle_request_budget: int = DEFAULT_CANDLE_REQUEST_BUDGET,
    on_candle: Callable[[CandleObservation], None] | None = None,
) -> QualityReport:
    """Aggregate a bounded feed and, when asked, repair holes within a budget."""
    if max_events is None and duration is None:
        raise ValueError("Pass max_events or duration. A quality run needs a bound.")
    memory = deduper or TradeDeduper()
    gaps = tracker or GapTracker()
    observations: list[CandleObservation] = []
    pages = {"used": 0}
    candle_requests = {"used": 0}
    live_accepted = {"count": 0}
    recovered_applied = {"count": 0}
    recovered_closed = {"count": 0}
    requested: dict[str, set[int]] = {}
    errors: list[str] = []
    recovered_buckets: set[tuple[str, int, datetime]] = set()
    pending: list[str] = []

    def remember(observation: CandleObservation) -> None:
        observations.append(observation)
        if on_candle is not None:
            on_candle(observation)

    def sync_session() -> None:
        generation = feed.stats.reconnects
        if generation > 0:
            ended = feed.stats.disconnected_at or clock()
            gaps.note_interruption(ended, generation=generation)
        if feed.stats.subscribed_at is not None:
            gaps.note_subscription(feed.stats.subscribed_at)

    def queue_confirmed() -> None:
        for gap in gaps.newly_confirmed:
            pending.append(gap.product_id)
        gaps.newly_confirmed.clear()

    async def drain() -> None:
        sync_session()
        if not recover or client is None:
            pending.clear()
            gaps.newly_confirmed.clear()
            return
        products = list(dict.fromkeys(pending))
        pending.clear()
        for product_id in products:
            missing = gaps.confirmed_ids(product_id) - requested.setdefault(product_id, set())
            if not missing:
                continue
            room = trade_page_budget - pages["used"]
            if room < 1:
                errors.append(f"{product_id}: recovery page budget exhausted")
                continue
            try:
                found, used = await asyncio.to_thread(
                    fetch_missing_trades,
                    client,
                    product_id,
                    missing,
                    max_pages=min(max_trade_pages, room),
                    limit=trade_page_limit,
                )
            except IngestionError as exc:
                errors.append(f"{product_id}: {exc}")
                requested[product_id].update(missing)
                continue
            pages["used"] += used
            requested[product_id].update(missing)
            folded = fold_available(aggregator, memory, found)
            recovered_applied["count"] += len(folded.applied)
            recovered_closed["count"] += folded.closed
            for observation in folded.observations:
                remember(observation)
            for trade in folded.applied:
                if trade.provenance == PROVENANCE_RECOVERED:
                    for granularity in aggregator.granularities:
                        recovered_buckets.add(
                            (
                                trade.product_id,
                                granularity,
                                bucket_start(trade.exchange_time, granularity),
                            )
                        )
                gaps.mark(
                    product_id,
                    trade.trade_id,
                    RESOLVED,
                    "folded into an open bucket",
                )

    def accept(trade: Trade) -> bool:
        sync_session()
        if memory.consider(trade) != ACCEPTED:
            return False
        live_accepted["count"] += 1
        gaps.observe_trade(trade)
        queue_confirmed()
        return True

    def on_heartbeat(beat: Heartbeat) -> None:
        sync_session()
        gaps.observe_heartbeat(beat)
        queue_confirmed()

    feed.on_heartbeat = on_heartbeat
    feed.after_frame = drain
    await aggregate_feed(
        feed,
        aggregator,
        max_events=max_events,
        duration=duration,
        clock=clock,
        on_candle=remember,
        accept_trade=accept,
        on_reconnect=sync_session,
        after_trade=drain,
    )
    await drain()
    cutoff = feed.stats.observation_ended_at or clock()
    gaps.close(cutoff)
    intervals = _intervals(gaps, observations, aggregator, cutoff)
    recovered = _recovered_candles(memory, gaps, intervals)
    historical = await _historical_candles(
        client if recover else None,
        intervals,
        recovered,
        candle_requests,
        candle_request_budget,
        errors,
    )
    decisions = _decisions(intervals, observations, recovered, historical, recovered_buckets)
    _settle_trade_gaps(gaps)
    late = aggregator.stats.late
    return summarize(
        products=aggregator.products,
        granularities=aggregator.granularities,
        received=feed.stats.trades,
        accepted=live_accepted["count"],
        applied=live_accepted["count"] - late,
        rejected=feed.stats.rejected,
        duplicates=memory.duplicates,
        trade_conflicts=memory.conflicts,
        late=late,
        recovered_trades=recovered_applied["count"],
        closed_recovered=recovered_closed["count"],
        gaps=gaps.gaps,
        intervals=intervals,
        decisions=decisions,
        recovery_attempts=pages["used"] + candle_requests["used"],
        recovery_errors=errors,
        final=aggregator.stats.final,
        partial=aggregator.stats.partial,
        shutdown=aggregator.stats.shutdown,
    )


def _intervals(
    gaps: GapTracker,
    observations: list[CandleObservation],
    aggregator: TradeAggregator,
    cutoff: datetime,
) -> list[IntervalRecord]:
    if not gaps.windows:
        return []
    start = min(window.started for window in gaps.windows)
    if cutoff <= start:
        return []
    return classify_intervals(
        gaps,
        observations,
        aggregator.products,
        aggregator.granularities,
        start=start,
        end=cutoff,
    )


def _recovered_candles(
    memory: TradeDeduper,
    gaps: GapTracker,
    intervals: list[IntervalRecord],
) -> dict[tuple[str, int, datetime], Candle]:
    found: dict[tuple[str, int, datetime], Candle] = {}
    for record in intervals:
        if record.kind != "incomplete":
            continue
        start = record.bucket
        end = record.bucket + timedelta(seconds=record.granularity)
        prints = memory.trades_in(record.product_id, start, end)
        if not prints:
            continue
        ids = [trade.trade_id for trade in prints]
        candle = candle_from_prints(
            record.product_id,
            record.granularity,
            record.bucket,
            prints,
            preceding=memory.get(record.product_id, min(ids) - 1),
            following=memory.get(record.product_id, max(ids) + 1),
            announced_last_id=gaps.announced_id(record.product_id),
        )
        if candle is not None:
            found[(record.product_id, record.granularity, record.bucket)] = candle
    return found


async def _historical_candles(
    client: CoinbaseRestClient | None,
    intervals: list[IntervalRecord],
    recovered: dict[tuple[str, int, datetime], Candle],
    attempts: dict[str, int],
    budget: int,
    errors: list[str],
) -> dict[tuple[str, int, datetime], Candle]:
    if client is None:
        return {}
    grouped: dict[tuple[str, int], list[datetime]] = {}
    for record in intervals:
        key = (record.product_id, record.granularity, record.bucket)
        if record.kind not in _REPAIR or key in recovered:
            continue
        grouped.setdefault((record.product_id, record.granularity), []).append(record.bucket)
    found: dict[tuple[str, int, datetime], Candle] = {}
    for (product_id, granularity), buckets in grouped.items():
        if attempts["used"] >= budget:
            errors.append(f"{product_id}: candle recovery budget exhausted")
            break
        try:
            rows = await asyncio.to_thread(
                fetch_repair_candles,
                client,
                product_id,
                granularity,
                buckets,
            )
        except IngestionError as exc:
            attempts["used"] += 1
            errors.append(f"{product_id} candles: {exc}")
            continue
        attempts["used"] += 1
        for candle in rows:
            found[(product_id, granularity, candle.timestamp)] = candle
    return found


def _decisions(
    intervals: list[IntervalRecord],
    observations: list[CandleObservation],
    recovered: dict[tuple[str, int, datetime], Candle],
    historical: dict[tuple[str, int, datetime], Candle],
    recovered_buckets: set[tuple[str, int, datetime]],
) -> list[Decision]:
    live = {
        (item.candle.product_id, item.candle.granularity, item.candle.timestamp): item.candle
        for item in observations
    }
    decisions: list[Decision] = []
    for record in intervals:
        key = (record.product_id, record.granularity, record.bucket)
        candle = live.get(key)
        if candle is not None and key in recovered_buckets:
            candle = _as_recovered(candle)
        decisions.append(reconcile(record, candle, recovered.get(key), historical.get(key)))
    return decisions


def _as_recovered(candle: Candle) -> Candle:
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


def _settle_trade_gaps(gaps: GapTracker) -> None:
    """Leave unrecovered trade ids unresolved. A candle repair does not close them."""
    for gap in gaps.gaps:
        if gap.status != "confirmed":
            continue
        gap.status = UNRESOLVED
        if (
            not gap.detail
            or gap.detail.startswith("heartbeat")
            or gap.detail.startswith("trade id")
        ):
            gap.detail = (
                "prints were not found inside the REST page cap; "
                "a candle backfill does not recover trade ids"
            )
