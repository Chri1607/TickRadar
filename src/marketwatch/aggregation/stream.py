"""Connect the live trade feed to the candle aggregator.

The aggregator stays synchronous. This module owns the async iteration,
the duration deadline, and the shutdown call that closes open buckets.

Emitted candles are delivered through ``on_candle``. They are not kept
unless ``retain`` is a positive number, in which case only the last
``retain`` observations are returned. Long-running collection therefore
does not store the full candle history in this function.
"""

from __future__ import annotations

import asyncio
import math
import time
from collections import deque
from collections.abc import Awaitable, Callable
from contextlib import aclosing
from datetime import datetime

from marketwatch.aggregation.engine import (
    AggregationStats,
    CandleObservation,
    TradeAggregator,
)
from marketwatch.ingestion.errors import FeedConfigError
from marketwatch.ingestion.feed import CoinbaseTradeFeed
from marketwatch.ingestion.trades import Trade


async def aggregate_feed(
    feed: CoinbaseTradeFeed,
    aggregator: TradeAggregator,
    *,
    max_events: int | None = None,
    duration: float | None = None,
    clock: Callable[[], datetime],
    on_candle: Callable[[CandleObservation], None] | None = None,
    retain: int | None = None,
    accept_trade: Callable[[Trade], bool] | None = None,
    on_reconnect: Callable[[], None] | None = None,
    after_trade: Callable[[], Awaitable[None]] | None = None,
) -> tuple[AggregationStats, tuple[CandleObservation, ...]]:
    """Read the feed until a bound is reached, then close every open bucket.

    The observation cutoff is taken when collection stops, before the
    socket close. A bucket does not become final because the close
    handshake crosses its end. ``on_candle`` sees every observation.
    The returned tuple is empty unless ``retain`` is positive.
    """
    _require_bounds(max_events, duration)
    _require_retain(retain)
    deadline = None if duration is None else time.monotonic() + duration
    retained: deque[CandleObservation] | None = deque(maxlen=retain) if retain else None
    seen_reconnects = feed.stats.reconnects
    loop_error: BaseException | None = None

    def should_stop() -> bool:
        if max_events is not None and feed.stats.trades >= max_events:
            return True
        return deadline is not None and time.monotonic() >= deadline

    def publish(batch: tuple[CandleObservation, ...] | list[CandleObservation]) -> None:
        for observation in batch:
            if retained is not None:
                retained.append(observation)
            if on_candle is not None:
                on_candle(observation)

    try:
        async with aclosing(feed.trades(deadline=deadline, should_stop=should_stop)) as trades:
            try:
                async for trade in trades:
                    _sync_coverage(feed, aggregator, seen_reconnects, on_reconnect)
                    seen_reconnects = feed.stats.reconnects
                    now = clock()
                    aggregator.note_time(now)
                    if accept_trade is None or accept_trade(trade):
                        publish(aggregator.add(trade))
                    if after_trade is not None:
                        await after_trade()
                    publish(aggregator.advance(now))
                    if should_stop():
                        break
            except BaseException as exc:
                loop_error = exc
                raise
            finally:
                try:
                    cutoff = feed.stats.observation_ended_at
                    if cutoff is None:
                        cutoff = clock()
                    _sync_coverage(feed, aggregator, seen_reconnects, on_reconnect)
                    aggregator.note_time(cutoff)
                    publish(aggregator.advance(cutoff))
                    publish(aggregator.close(cutoff))
                except Exception:
                    if loop_error is None:
                        raise
    except (asyncio.CancelledError, KeyboardInterrupt):
        _assign_shutdown(feed, aggregator, "interrupted")
        raise
    except Exception:
        if feed.stats.shutdown == "running":
            feed.stats.shutdown = "failed"
        aggregator.stats.shutdown = feed.stats.shutdown
        raise
    else:
        if feed.stats.shutdown == "running":
            feed.stats.shutdown = "completed"
        aggregator.stats.shutdown = feed.stats.shutdown
    return aggregator.stats, tuple(retained) if retained is not None else ()


def _sync_coverage(
    feed: CoinbaseTradeFeed,
    aggregator: TradeAggregator,
    seen_reconnects: int,
    on_reconnect: Callable[[], None] | None = None,
) -> None:
    """Copy the socket session into the aggregator before applying trades.

    A change in the reconnect count is a gap: open buckets stay partial,
    and a bucket opened after the new session starts is covered only from
    that session. Process start is not observation coverage.
    """
    if feed.stats.reconnects != seen_reconnects:
        aggregator.note_gap()
        if on_reconnect is not None:
            on_reconnect()
    if feed.stats.session_started_at is not None:
        aggregator.note_session(feed.stats.session_started_at, feed.stats.subscribed_at)


def _assign_shutdown(feed: CoinbaseTradeFeed, aggregator: TradeAggregator, status: str) -> None:
    if feed.stats.shutdown == "running":
        feed.stats.shutdown = status
    aggregator.stats.shutdown = feed.stats.shutdown


def _require_retain(retain: int | None) -> None:
    if retain is None:
        return
    if isinstance(retain, bool) or not isinstance(retain, int) or retain < 0:
        raise FeedConfigError("retain must be a non-negative whole number.")


def _require_bounds(max_events: int | None, duration: float | None) -> None:
    if isinstance(max_events, bool) or (max_events is not None and not isinstance(max_events, int)):
        raise FeedConfigError("max_events must be a whole number.")
    if max_events is not None and max_events < 1:
        raise FeedConfigError("max_events must be at least 1.")
    if duration is None:
        return
    if (
        isinstance(duration, bool)
        or not isinstance(duration, (int, float))
        or not math.isfinite(duration)
    ):
        raise FeedConfigError("duration must be a finite number.")
    if duration <= 0:
        raise FeedConfigError("duration must be greater than zero seconds.")
