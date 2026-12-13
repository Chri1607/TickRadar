"""Streaming OHLCV aggregation from validated trades.

The engine builds 60-second and 300-second candles in memory. It does not
open a socket and it does not write PostgreSQL. ``marketwatch-aggregate``
connects that engine to the live trade feed.
"""

from marketwatch.aggregation.engine import (
    AggregationError,
    AggregationStats,
    CandleObservation,
    TradeAggregator,
    bucket_start,
)
from marketwatch.aggregation.stream import aggregate_feed

__all__ = [
    "AggregationError",
    "AggregationStats",
    "CandleObservation",
    "TradeAggregator",
    "aggregate_feed",
    "bucket_start",
]
