"""Streaming OHLCV aggregation.

This module does not open a socket, parse exchange frames, or write
PostgreSQL. It folds validated :class:`Trade` events into the existing
:class:`Candle` model.

Bucket assignment uses the trade's exchange timestamp, not the local
receive time. Buckets are half-open and aligned to UTC: a 60-second
bucket starts on a minute boundary, and a 300-second bucket starts on
a five-minute boundary. A trade at the exact end of a bucket belongs
to the next one.

Each product and granularity keeps its own open bucket. The bucket
stores the open and close keys, the high, the low, and the running
volume. It does not keep the trades.

Event order inside a bucket is ``(exchange_time, trade_id)``. The open
is the price of the earliest key. The close is the price of the latest
key. The high and low are the extreme prices. Volume is the sum of
sizes. Decimal values are added as ``Decimal``, not as binary floats.
Two trades with the same exchange timestamp are ordered by ``trade_id``.

A bucket leaves the open state in one of three ways:

- A trade arrives in a later bucket. The open bucket is closed first.
- ``advance(now)`` sees that ``now`` is at or past the bucket end.
  The bucket that contains ``now`` stays open. Closing one product
  does not mark another product's current bucket as finished.
- ``close(now)`` runs at shutdown and emits whatever is still open.

``final`` means one connected and subscribed session covered the bucket
from its start, that session did not drop while the bucket was open,
and the bucket end was reached on the observation clock. ``final`` is
an uninterrupted local observation window. It is not a promise that
the exchange delivered every print. ``partial`` means the socket came
up after the bucket began, the subscription was confirmed after it
began, a reconnect interrupted it, a ``last_match`` predates the
session, or the run stopped before the end.

``note_time(now)`` moves every product and granularity watermark to the
latest bucket that has already ended, including series with no open
candle. The bucket that contains ``now`` stays eligible. An empty
bucket is not emitted. A trade for an ended bucket is late. The local
clock can close a bucket before a delayed exchange event arrives, and
that event is then late. Nothing is fetched to repair it.

A trade is applied to every requested granularity or to none. If any
series would reject it as late, the trade is not applied to the series
that are still open. ``late`` counts those trades once.
``series_rejections`` counts how many series classified the trade as
late. Emitted candles are not reopened. A repeated trade id inside an
open bucket still counts again. Deduplication and REST repair live in
``marketwatch.quality`` and are not applied by this engine.

There is no second timer. A quiet bucket is emitted when the next trade
arrives or when the run stops with the cutoff captured before the
socket close.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal

from marketwatch.ingestion.candles import (
    Candle,
    require_granularity,
    require_utc,
)
from marketwatch.ingestion.errors import IngestionError
from marketwatch.ingestion.trades import PROVENANCE_LIVE, Trade, normalize_products


class AggregationError(IngestionError):
    """A trade could not be applied to the configured aggregations."""


@dataclass(frozen=True, slots=True)
class CandleObservation:
    """One candle and the lifecycle state it was emitted in.

    ``status`` is ``active`` for a bucket that can still change,
    ``final`` for a closed bucket the process observed from its start,
    and ``partial`` for a closed bucket that must not be stored as a
    complete historical candle.
    """

    candle: Candle
    status: str
    trade_count: int


@dataclass
class AggregationStats:
    """Counters for one aggregation run. The trades themselves are not stored."""

    trades: int = 0
    final: int = 0
    partial: int = 0
    late: int = 0
    series_rejections: int = 0
    shutdown: str = "running"


@dataclass(slots=True)
class _OpenBucket:
    start: datetime
    open_key: tuple[datetime, int]
    open_price: Decimal
    close_key: tuple[datetime, int]
    close_price: Decimal
    high: Decimal
    low: Decimal
    volume: Decimal
    trades: int
    joined_late: bool
    interrupted: bool

    def include(self, trade: Trade) -> None:
        key = (trade.exchange_time, trade.trade_id)
        if key < self.open_key:
            self.open_key = key
            self.open_price = trade.price
        if key > self.close_key:
            self.close_key = key
            self.close_price = trade.price
        if trade.price > self.high:
            self.high = trade.price
        if trade.price < self.low:
            self.low = trade.price
        self.volume += trade.size
        self.trades += 1

    def observation(self, product_id: str, granularity: int, status: str) -> CandleObservation:
        candle = Candle(
            product_id=product_id,
            timestamp=self.start,
            open=self.open_price,
            high=self.high,
            low=self.low,
            close=self.close_price,
            volume=self.volume,
            granularity=granularity,
            provenance=PROVENANCE_LIVE,
        )
        return CandleObservation(candle=candle, status=status, trade_count=self.trades)


def bucket_start(instant: datetime, granularity: int) -> datetime:
    """Return the UTC start of the half-open bucket that contains ``instant``."""
    seconds = require_granularity(granularity)
    utc = require_utc(instant, "timestamp")
    delta = utc - datetime(1970, 1, 1, tzinfo=utc.tzinfo)
    whole = delta.days * 86400 + delta.seconds
    aligned = whole - (whole % seconds)
    return datetime(1970, 1, 1, tzinfo=utc.tzinfo) + timedelta(seconds=aligned)


class TradeAggregator:
    """Fold trades into one open candle per product and granularity."""

    def __init__(
        self,
        products: Sequence[str],
        granularities: Sequence[int],
        *,
        observed_from: datetime | None = None,
    ) -> None:
        self.products = normalize_products(products)
        selected: list[int] = []
        for granularity in granularities:
            seconds = require_granularity(granularity)
            if seconds not in selected:
                selected.append(seconds)
        if not selected:
            raise AggregationError("Select at least one granularity, 60 or 300 seconds.")
        self.granularities = tuple(selected)
        self._coverage_from: datetime | None = None
        self._subscribed_from: datetime | None = None
        if observed_from is not None:
            covered = require_utc(observed_from, "observed_from")
            self._coverage_from = covered
            self._subscribed_from = covered
        self.stats = AggregationStats()
        self._open: dict[tuple[str, int], _OpenBucket] = {}
        self._watermark: dict[tuple[str, int], datetime] = {}

    def would_accept(self, trade: Trade) -> bool:
        """Return whether ``trade`` would be applied to every granularity.

        This does not change the open buckets. Recovery uses it so a print
        for an already closed bucket is not forced into the late-trade path.
        """
        if trade.product_id not in self.products:
            return False
        return not any(self._is_late(trade, granularity) for granularity in self.granularities)

    def add(self, trade: Trade) -> tuple[CandleObservation, ...]:
        """Apply one validated trade, or reject it for every granularity.

        A trade that is late for any requested series is not applied to
        the others. Emitted candles stay as they were.
        """
        if trade.product_id not in self.products:
            raise AggregationError(f"Product {trade.product_id} is not aggregated by this engine.")
        self.stats.trades += 1
        late_series = [
            granularity for granularity in self.granularities if self._is_late(trade, granularity)
        ]
        if late_series:
            self.stats.late += 1
            self.stats.series_rejections += len(late_series)
            return ()
        emitted: list[CandleObservation] = []
        for granularity in self.granularities:
            emitted.extend(self._apply(trade, granularity))
        return tuple(emitted)

    def note_time(self, now: datetime) -> None:
        """Move every series watermark forward without emitting candles."""
        moment = require_utc(now, "now")
        for key in self._series_keys():
            self._remember_elapsed(key, moment)

    def advance(self, now: datetime) -> tuple[CandleObservation, ...]:
        """Close open buckets whose end is at or before ``now``."""
        moment = require_utc(now, "now")
        emitted: list[CandleObservation] = []
        for key in self._series_keys():
            self._remember_elapsed(key, moment)
            bucket = self._open.get(key)
            if bucket is None:
                continue
            if moment >= bucket.start + timedelta(seconds=key[1]):
                emitted.append(self._emit(key, bucket, end_reached=True))
        return tuple(emitted)

    def close(self, now: datetime) -> tuple[CandleObservation, ...]:
        """Emit every bucket that is still open. Shutdown calls this once."""
        moment = require_utc(now, "now")
        emitted: list[CandleObservation] = []
        for key in self._series_keys():
            self._remember_elapsed(key, moment)
            bucket = self._open.get(key)
            if bucket is None:
                continue
            end_reached = moment >= bucket.start + timedelta(seconds=key[1])
            emitted.append(self._emit(key, bucket, end_reached=end_reached))
        return tuple(emitted)

    def note_session(self, connected_at: datetime, subscribed_at: datetime | None = None) -> None:
        """Record when this socket session can observe trades.

        ``connected_at`` is when the subscribe frame was sent.
        ``subscribed_at`` is when Coinbase confirmed it. Open buckets are
        left as they are; a gap is recorded with :meth:`note_gap`.
        """
        connected = require_utc(connected_at, "connected_at")
        if self._coverage_from != connected:
            self._coverage_from = connected
            self._subscribed_from = None
        if subscribed_at is not None:
            self._subscribed_from = require_utc(subscribed_at, "subscribed_at")

    def note_gap(self) -> None:
        """The socket dropped. Open buckets cannot become final."""
        self.note_interruption()
        self._coverage_from = None
        self._subscribed_from = None

    def note_interruption(self) -> None:
        """Mark open buckets partial because the trade stream disconnected."""
        for bucket in self._open.values():
            bucket.interrupted = True

    def active(self) -> tuple[CandleObservation, ...]:
        """Return the open buckets without closing them."""
        return tuple(
            bucket.observation(product_id, granularity, "active")
            for product_id in self.products
            for granularity in self.granularities
            if (bucket := self._open.get((product_id, granularity))) is not None
        )

    def _series_keys(self) -> tuple[tuple[str, int], ...]:
        return tuple(
            (product_id, granularity)
            for product_id in self.products
            for granularity in self.granularities
        )

    def _is_late(self, trade: Trade, granularity: int) -> bool:
        key = (trade.product_id, granularity)
        start = bucket_start(trade.exchange_time, granularity)
        current = self._open.get(key)
        if current is not None:
            return start < current.start
        watermark = self._watermark.get(key)
        return watermark is not None and start <= watermark

    def _apply(self, trade: Trade, granularity: int) -> list[CandleObservation]:
        key = (trade.product_id, granularity)
        start = bucket_start(trade.exchange_time, granularity)
        current = self._open.get(key)
        if current is None:
            self._open[key] = self._new_bucket(start, trade)
            self._remember(key, start)
            return []
        if start == current.start:
            current.include(trade)
            if self._predates_session(trade):
                current.joined_late = True
            return []
        closed = self._emit(key, current, end_reached=True)
        self._open[key] = self._new_bucket(start, trade)
        self._remember(key, start)
        return [closed]

    def _new_bucket(self, start: datetime, trade: Trade) -> _OpenBucket:
        key = (trade.exchange_time, trade.trade_id)
        return _OpenBucket(
            start=start,
            open_key=key,
            open_price=trade.price,
            close_key=key,
            close_price=trade.price,
            high=trade.price,
            low=trade.price,
            volume=trade.size,
            trades=1,
            joined_late=not self._covered(start) or self._predates_session(trade),
            interrupted=False,
        )

    def _covered(self, start: datetime) -> bool:
        if self._coverage_from is None or self._coverage_from > start:
            return False
        if self._subscribed_from is None or self._subscribed_from > start:
            return False
        return True

    def _predates_session(self, trade: Trade) -> bool:
        if trade.message_type != "last_match":
            return False
        if self._coverage_from is None:
            return True
        return trade.exchange_time < self._coverage_from

    def _remember(self, key: tuple[str, int], start: datetime) -> None:
        previous = self._watermark.get(key)
        if previous is None or start > previous:
            self._watermark[key] = start

    def _remember_elapsed(self, key: tuple[str, int], now: datetime) -> None:
        """Remember the latest bucket that has fully ended at ``now``.

        The bucket that contains ``now`` is still open. Marking it finished
        would drop the other product's trades for the minute that is in
        progress. A later trade for an ended bucket is late, including a
        minute that never opened because no trade arrived while it was current.
        """
        granularity = key[1]
        ended = bucket_start(now, granularity) - timedelta(seconds=granularity)
        self._remember(key, ended)

    def _emit(
        self,
        key: tuple[str, int],
        bucket: _OpenBucket,
        *,
        end_reached: bool,
    ) -> CandleObservation:
        product_id, granularity = key
        self._remember(key, bucket.start)
        if bucket.joined_late or bucket.interrupted or not end_reached:
            status = "partial"
            self.stats.partial += 1
        else:
            status = "final"
            self.stats.final += 1
        del self._open[key]
        return bucket.observation(product_id, granularity, status)
