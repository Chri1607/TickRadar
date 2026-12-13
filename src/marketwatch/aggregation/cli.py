"""Command-line demonstration of trade-to-candle aggregation.

The command reuses the public Coinbase trade feed. It prints candle
observations and a short summary. It does not write PostgreSQL.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import random
import sys
from collections.abc import Callable
from datetime import UTC, datetime

from marketwatch.aggregation.engine import (
    AggregationStats,
    CandleObservation,
    TradeAggregator,
)
from marketwatch.aggregation.stream import aggregate_feed
from marketwatch.ingestion.candles import SUPPORTED_GRANULARITIES, format_utc
from marketwatch.ingestion.errors import IngestionError
from marketwatch.ingestion.feed import (
    DEFAULT_MAX_RECONNECTS,
    DEFAULT_WS_URL,
    AsyncSleep,
    CoinbaseTradeFeed,
    Connect,
)
from marketwatch.ingestion.trades import PROVENANCE_LIVE


def build_parser() -> argparse.ArgumentParser:
    """Return the aggregation command parser."""
    parser = argparse.ArgumentParser(
        prog="marketwatch-aggregate",
        description=(
            "Build 1-minute and 5-minute candles from public Coinbase trades. "
            "Candles stay in memory. Partial candles are not written as complete history."
        ),
    )
    parser.add_argument(
        "--product",
        action="append",
        required=True,
        choices=("BTC-USD", "ETH-USD"),
        help="Product to aggregate. Repeat the flag for both markets.",
    )
    parser.add_argument(
        "--granularity",
        action="append",
        type=int,
        choices=tuple(sorted(SUPPORTED_GRANULARITIES)),
        help="Bucket size in seconds. Repeat for 60 and 300. The default is both.",
    )
    parser.add_argument("--max-events", type=int, default=None, help="Stop after this many trades.")
    parser.add_argument(
        "--duration",
        type=float,
        default=None,
        help="Stop after this many seconds. Closing the socket can take a few seconds more.",
    )
    parser.add_argument(
        "--max-reconnects",
        type=int,
        default=DEFAULT_MAX_RECONNECTS,
        help="How many times to reconnect after the first session drops. The default is 5.",
    )
    parser.add_argument("--url", default=DEFAULT_WS_URL, help=argparse.SUPPRESS)
    return parser


def run(
    argv: list[str] | None = None,
    *,
    connect: Connect | None = None,
    clock: Callable[[], datetime] | None = None,
    sleep: AsyncSleep | None = None,
    rng: random.Random | None = None,
) -> int:
    """Aggregate a bounded trade stream and print the candle summary."""
    args = build_parser().parse_args(argv)
    now = clock or (lambda: datetime.now(UTC))
    aggregator = TradeAggregator(args.product, args.granularity or (60, 300))
    feed = CoinbaseTradeFeed(
        args.product,
        url=args.url,
        max_reconnects=args.max_reconnects,
        connect=connect,
        clock=now,
        sleep=sleep,
        rng=rng,
    )
    try:
        asyncio.run(
            aggregate_feed(
                feed,
                aggregator,
                max_events=args.max_events,
                duration=args.duration,
                clock=now,
                on_candle=print_candle,
            )
        )
    except KeyboardInterrupt:
        aggregator.stats.shutdown = "interrupted"
        print_summary(aggregator, feed.stats.subscribed)
        return 130
    except IngestionError:
        if aggregator.stats.shutdown == "running":
            aggregator.stats.shutdown = "failed"
        print_summary(aggregator, feed.stats.subscribed)
        raise
    print_summary(aggregator, feed.stats.subscribed)
    return 0


def main(argv: list[str] | None = None) -> None:
    """CLI entry point. Feed and aggregation failures exit non-zero."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
        datefmt="%H:%M:%S",
    )
    try:
        code = run(argv)
    except IngestionError as exc:
        print(f"error: {exc}", file=sys.stderr)
        code = 1
    raise SystemExit(code)


def print_candle(observation: CandleObservation) -> None:
    """Print one closed candle. Active updates are not printed trade by trade."""
    candle = observation.candle
    print(
        "Candle: "
        f"{candle.product_id} granularity={candle.granularity} "
        f"bucket={format_utc(candle.timestamp)} status={observation.status} "
        f"open={format(candle.open, 'f')} high={format(candle.high, 'f')} "
        f"low={format(candle.low, 'f')} close={format(candle.close, 'f')} "
        f"volume={format(candle.volume, 'f')} trades={observation.trade_count} "
        f"provenance={candle.provenance}"
    )


def print_summary(aggregator: TradeAggregator, subscribed: bool) -> None:
    """Print run counters. Individual trades are not listed."""
    stats: AggregationStats = aggregator.stats
    subscription = "confirmed" if subscribed else "not confirmed"
    granularities = ", ".join(str(value) for value in aggregator.granularities)
    print(f"Products: {', '.join(aggregator.products)}")
    print(f"Granularities: {granularities}")
    print(f"Subscription: {subscription}")
    print(f"Trades: {stats.trades}")
    print(f"Final candles: {stats.final}")
    print(f"Partial candles: {stats.partial}")
    print(f"Active candles: {len(aggregator.active())}")
    print(f"Late trades: {stats.late}")
    print(f"Series rejections: {stats.series_rejections}")
    print(f"Provenance: {PROVENANCE_LIVE}")
    print(f"Shutdown: {stats.shutdown}")


if __name__ == "__main__":
    main()
