"""Command-line data-quality check and one bounded repair pass.

The command reuses the public trade feed. ``--recover`` asks the REST
trades and candle routes to fill holes found in this run. It does not
start a schedule. ``--persist`` writes reconciled candles and quality
notes. Partial candles are not stored as complete history.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import sys
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path

from marketwatch.aggregation.engine import TradeAggregator
from marketwatch.database.errors import CandleConflictError
from marketwatch.database.session import create_db_engine, create_session_factory
from marketwatch.ingestion.candles import SUPPORTED_GRANULARITIES
from marketwatch.ingestion.client import CoinbaseRestClient
from marketwatch.ingestion.errors import IngestionError
from marketwatch.ingestion.feed import DEFAULT_MAX_RECONNECTS, DEFAULT_WS_URL, CoinbaseTradeFeed
from marketwatch.quality.pipeline import watch_quality
from marketwatch.quality.report import dump_report, format_report
from marketwatch.quality.store import record_persist_failure, save_quality


def build_parser() -> argparse.ArgumentParser:
    """Return the quality command parser."""
    parser = argparse.ArgumentParser(
        prog="marketwatch-quality",
        description=(
            "Check live trades for duplicates and gaps, then optionally "
            "repair closed holes from Coinbase REST."
        ),
    )
    parser.add_argument(
        "--product",
        action="append",
        required=True,
        choices=("BTC-USD", "ETH-USD"),
        help="Product to watch. Repeat the flag for both markets.",
    )
    parser.add_argument(
        "--granularity",
        action="append",
        type=int,
        choices=tuple(sorted(SUPPORTED_GRANULARITIES)),
        help="Bucket size in seconds. Repeat for 60 and 300. The default is 60.",
    )
    parser.add_argument("--max-events", type=int, default=None, help="Stop after this many trades.")
    parser.add_argument(
        "--duration", type=float, default=None, help="Stop after this many seconds."
    )
    parser.add_argument("--max-reconnects", type=int, default=DEFAULT_MAX_RECONNECTS)
    parser.add_argument(
        "--recover",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Repair closed holes from REST. --no-recover only reports them.",
    )
    parser.add_argument(
        "--persist",
        action="store_true",
        help="Write reconciled candles and quality notes to PostgreSQL.",
    )
    parser.add_argument("--report", type=Path, default=None, help="Write the JSON report here.")
    parser.add_argument("--url", default=DEFAULT_WS_URL, help=argparse.SUPPRESS)
    return parser


def run(
    argv: list[str] | None = None,
    *,
    connect: object | None = None,
    clock: Callable[[], datetime] | None = None,
    client: CoinbaseRestClient | None = None,
    database_url: str | None = None,
) -> int:
    """Watch a bounded stream and print the quality summary."""
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.max_events is None and args.duration is None:
        parser.error("Pass --max-events or --duration. The quality command does not run unbounded.")
    now = clock or (lambda: datetime.now(UTC))
    aggregator = TradeAggregator(args.product, args.granularity or (60,))
    feed = CoinbaseTradeFeed(
        args.product,
        url=args.url,
        max_reconnects=args.max_reconnects,
        connect=connect,  # type: ignore[arg-type]
        clock=now,
    )
    owns_client = client is None and args.recover
    rest = client or (CoinbaseRestClient() if args.recover else None)
    try:
        report = asyncio.run(
            watch_quality(
                feed,
                aggregator,
                clock=now,
                max_events=args.max_events,
                duration=args.duration,
                client=rest,
                recover=args.recover,
            )
        )
    except KeyboardInterrupt:
        print("Shutdown: interrupted")
        return 130
    finally:
        if owns_client and rest is not None:
            rest.close()
    if args.persist:
        try:
            _persist(report, database_url)
        except CandleConflictError as exc:
            report.persist_error = str(exc)
            _persist_failure(report, database_url, str(exc))
    text = format_report(report)
    print(text)
    if args.report is not None:
        args.report.write_text(dump_report(report), encoding="utf-8")
    return 0 if report.shutdown == "completed" else 1


def main(argv: list[str] | None = None) -> None:
    """CLI entry point."""
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", datefmt="%H:%M:%S"
    )
    try:
        code = run(argv)
    except IngestionError as exc:
        print(f"error: {exc}", file=sys.stderr)
        code = 1
    raise SystemExit(code)


def _persist_failure(report: object, database_url: str | None, message: str) -> None:
    from marketwatch.quality.report import QualityReport

    if not isinstance(report, QualityReport):
        return
    engine = create_db_engine(database_url)
    try:
        factory = create_session_factory(engine)
        with factory() as session:
            with session.begin():
                record_persist_failure(session, report, message)
    finally:
        engine.dispose()


def _persist(report: object, database_url: str | None) -> None:
    from marketwatch.quality.report import QualityReport

    if not isinstance(report, QualityReport):
        return
    engine = create_db_engine(database_url)
    try:
        factory = create_session_factory(engine)
        with factory() as session:
            with session.begin():
                save_quality(session, report)
    finally:
        engine.dispose()


if __name__ == "__main__":
    main()
