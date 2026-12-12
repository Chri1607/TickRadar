"""Command-line collector for the public Coinbase trade feed."""

from __future__ import annotations

import argparse
import asyncio
import logging
import random
import sys
from collections.abc import Callable
from datetime import datetime

from marketwatch.ingestion.candles import SUPPORTED_PRODUCTS
from marketwatch.ingestion.errors import IngestionError
from marketwatch.ingestion.feed import (
    DEFAULT_MAX_RECONNECTS,
    DEFAULT_WS_URL,
    AsyncSleep,
    CoinbaseTradeFeed,
    Connect,
    FeedStats,
    collect_trades,
)
from marketwatch.ingestion.trades import Trade

_SAMPLE_LIMIT = 3


def build_parser() -> argparse.ArgumentParser:
    """Return the live-collector argument parser."""
    parser = argparse.ArgumentParser(
        prog="marketwatch-live",
        description=(
            "Stream public Coinbase Exchange trades for BTC-USD or ETH-USD. "
            "Trades are validated in memory. This command does not write PostgreSQL "
            "and it does not rebuild candles."
        ),
    )
    parser.add_argument(
        "--product",
        action="append",
        required=True,
        choices=sorted(SUPPORTED_PRODUCTS),
        help="Product to collect. Repeat the flag for both markets.",
    )
    parser.add_argument(
        "--max-events",
        type=int,
        default=None,
        help="Stop after this many validated trades.",
    )
    parser.add_argument(
        "--duration",
        type=float,
        default=None,
        help="Stop after this many seconds, even if fewer trades arrived.",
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
    """Collect a bounded or open-ended trade stream and print a summary."""
    args = build_parser().parse_args(argv)
    feed = CoinbaseTradeFeed(
        args.product,
        url=args.url,
        max_reconnects=args.max_reconnects,
        connect=connect,
        clock=clock,
        sleep=sleep,
        rng=rng,
    )
    try:
        stats, sample = asyncio.run(
            collect_trades(feed, max_events=args.max_events, duration=args.duration)
        )
    except KeyboardInterrupt:
        feed.stats.shutdown = "interrupted"
        print_summary(feed.stats, ())
        return 130
    except IngestionError:
        if feed.stats.shutdown == "running":
            feed.stats.shutdown = "failed"
        print_summary(feed.stats, ())
        raise
    print_summary(stats, sample)
    return 0


def main(argv: list[str] | None = None) -> None:
    """CLI entry point. Feed failures exit non-zero."""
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


def print_summary(stats: FeedStats, sample: tuple[Trade, ...]) -> None:
    """Print connection counters. Individual trades are not logged one by one."""
    subscription = "confirmed" if stats.subscribed else "not confirmed"
    print(f"Products: {', '.join(stats.products)}")
    print(f"Subscription: {subscription}")
    print(f"Trades: {stats.trades}")
    print(f"Ignored: {stats.ignored}")
    print(f"Rejected: {stats.rejected}")
    print(f"Reconnects: {stats.reconnects}")
    print(f"Trade id gaps: {stats.trade_id_gaps}")
    print(f"Out of order: {stats.out_of_order}")
    print(f"Shutdown: {stats.shutdown}")
    for trade in sample[:_SAMPLE_LIMIT]:
        print(
            "Example: "
            f"{trade.product_id} trade_id={trade.trade_id} "
            f"price={format(trade.price, 'f')} size={format(trade.size, 'f')} side={trade.side} "
            f"sequence={trade.sequence} type={trade.message_type} "
            f"exchange_time={trade.exchange_time.isoformat()} "
            f"received_at={trade.received_at.isoformat()} "
            f"provenance={trade.provenance}"
        )


if __name__ == "__main__":
    main()
