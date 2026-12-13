"""Incremental sync commands.

``marketwatch-sync`` runs one pass or a bounded schedule. Importing this
module does not connect to PostgreSQL and does not start the scheduler.

Concurrency: the loop is one thread, so cycles in this process cannot
overlap. A PostgreSQL advisory lock stops a second process from starting
the same sync. A leftover ``running`` job from a crashed process is not
marked failed when this process starts. The lock disappears with the
crashed connection, so a new process may run while that old row stays
visible for inspection.
"""

from __future__ import annotations

import argparse
import logging
import math
import signal
import threading
import time
from collections.abc import Callable
from datetime import UTC, datetime

from marketwatch.database.errors import DatabaseConfigError
from marketwatch.database.session import create_db_engine, create_session_factory
from marketwatch.ingestion.candles import SUPPORTED_GRANULARITIES, SUPPORTED_PRODUCTS
from marketwatch.ingestion.client import DEFAULT_BASE_URL, CoinbaseRestClient
from marketwatch.ingestion.history import DEFAULT_MAX_REQUESTS
from marketwatch.services.policy import sync_lock
from marketwatch.services.schedule import run_schedule
from marketwatch.services.sync import (
    DEFAULT_GAP_RETRY_SECONDS,
    DEFAULT_LOOKBACK_MINUTES,
    DEFAULT_MAX_RETRIES,
    DEFAULT_OVERLAP_BUCKETS,
    MAX_RETRIES,
    SyncOutcome,
    SyncRequest,
    run_once,
)

logger = logging.getLogger("marketwatch.sync")


def build_parser() -> argparse.ArgumentParser:
    """Return the incremental sync parser."""
    parser = argparse.ArgumentParser(
        prog="marketwatch-sync",
        description=(
            "Download only the closed candles PostgreSQL does not yet cover. "
            "An empty database uses --since or --lookback-minutes. "
            "The current unfinished candle is not stored."
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "Examples:\n"
            "  uv run marketwatch-sync --product BTC-USD --granularity 60 "
            "--since 2026-12-13T14:00:00Z\n"
            "  uv run marketwatch-sync --product BTC-USD --granularity 60 "
            "--lookback-minutes 120\n"
            "  uv run marketwatch-sync --product BTC-USD --product ETH-USD "
            "--granularity 60 --granularity 300 --schedule --interval 60 --max-cycles 2\n"
        ),
    )
    parser.add_argument(
        "--product",
        action="append",
        required=True,
        choices=tuple(sorted(SUPPORTED_PRODUCTS)),
        help="Product to sync. Repeat for BTC-USD and ETH-USD.",
    )
    parser.add_argument(
        "--granularity",
        action="append",
        type=int,
        choices=tuple(sorted(SUPPORTED_GRANULARITIES)),
        help="Bucket size in seconds. Repeat for 60 and 300. The default is 60.",
    )
    parser.add_argument(
        "--since",
        default=None,
        help="UTC start for the first run when no checkpoint exists. Ignored after that.",
    )
    parser.add_argument(
        "--lookback-minutes",
        type=int,
        default=DEFAULT_LOOKBACK_MINUTES,
        help=(
            "Bounded history used when no checkpoint and no --since are set. "
            f"Default {DEFAULT_LOOKBACK_MINUTES}. Maximum 1440. Zero is rejected."
        ),
    )
    parser.add_argument(
        "--overlap",
        type=int,
        default=DEFAULT_OVERLAP_BUCKETS,
        help="Closed buckets to re-read behind the checkpoint. Default 2.",
    )
    parser.add_argument(
        "--gap-retry-seconds",
        type=int,
        default=DEFAULT_GAP_RETRY_SECONDS,
        help="Minimum wait before an unresolved candle bucket is requested again. Default 900.",
    )
    parser.add_argument("--max-requests", type=int, default=DEFAULT_MAX_REQUESTS)
    parser.add_argument(
        "--max-retries",
        type=int,
        default=DEFAULT_MAX_RETRIES,
        help="Extra attempts after a transient Coinbase or database error. Default 2.",
    )
    parser.add_argument(
        "--schedule",
        action="store_true",
        help="Repeat until interrupted or --max-cycles is reached.",
    )
    parser.add_argument(
        "--interval",
        type=float,
        default=60.0,
        help="Seconds between scheduled cycles, measured with a monotonic clock. Default 60.",
    )
    parser.add_argument(
        "--max-cycles",
        type=int,
        default=None,
        help="Stop the scheduler after this many cycles. One-shot mode ignores it.",
    )
    parser.add_argument("--base-url", default=DEFAULT_BASE_URL)
    parser.add_argument("--json", action="store_true", help="Print outcomes as JSON.")
    return parser


def run(
    argv: list[str] | None = None,
    *,
    client: CoinbaseRestClient | None = None,
    clock: Callable[[], datetime] | None = None,
    sleep: Callable[[float], None] | None = None,
    monotonic: Callable[[], float] | None = None,
    database_url: str | None = None,
    stop: Callable[[], bool] | None = None,
) -> int:
    """Sync the requested series. Return 0, 1, 2, or 130."""
    parser = build_parser()
    args = parser.parse_args(argv)
    if not 0 <= args.max_retries <= MAX_RETRIES:
        parser.error(f"--max-retries must be between 0 and {MAX_RETRIES}.")
    if args.schedule:
        if not math.isfinite(args.interval) or args.interval <= 0:
            parser.error("--interval must be finite and positive.")
        if args.max_cycles is not None and args.max_cycles < 1:
            parser.error("--max-cycles must be positive.")
    _configure_logging()
    since = _parse_since(parser, args.since)
    granularities = tuple(args.granularity or (60,))
    requests = [
        SyncRequest(
            product_id=product,
            granularity=granularity,
            since=since,
            lookback_minutes=args.lookback_minutes,
            overlap_buckets=args.overlap,
            gap_retry_seconds=args.gap_retry_seconds,
            max_requests=args.max_requests,
            max_retries=args.max_retries,
            page_delay_seconds=0.0 if sleep is not None else 0.25,
        )
        for product in args.product
        for granularity in granularities
    ]
    now = clock or (lambda: datetime.now(UTC))
    pause = sleep or time.sleep
    clock_mono = monotonic or time.monotonic
    try:
        engine = create_db_engine(database_url)
    except DatabaseConfigError as exc:
        print(exc)
        return 2
    factory = create_session_factory(engine)
    owns_client = client is None
    rest = client or CoinbaseRestClient(base_url=args.base_url, sleep=pause, max_retries=0)
    failed = False
    try:
        with sync_lock(engine) as acquired:
            if not acquired:
                print(
                    "Another sync process holds the lock. "
                    "This process did not start a job and did not change a running job."
                )
                return 2
            if not args.schedule:
                outcomes = run_once(factory, rest, requests, clock=now, sleep=pause)
                _print_outcomes(outcomes, as_json=args.json)
                return 1 if any(item.status != "succeeded" for item in outcomes) else 0
            cycle_lock = threading.Lock()
            state = {"failed": False}

            def execute() -> None:
                if not cycle_lock.acquire(blocking=False):
                    logger.error("sync skipped because this process is already in a cycle")
                    return
                try:
                    outcomes = run_once(factory, rest, requests, clock=now, sleep=pause)
                    _print_outcomes(outcomes, as_json=args.json)
                    if any(item.status != "succeeded" for item in outcomes):
                        state["failed"] = True
                        raise RuntimeError("one or more series failed")
                finally:
                    cycle_lock.release()

            interrupted = False

            def request_stop(_signum, _frame) -> None:
                nonlocal interrupted
                interrupted = True

            previous = None
            if threading.current_thread() is threading.main_thread():
                previous = signal.signal(signal.SIGINT, request_stop)
            try:
                result = run_schedule(
                    execute,
                    interval_seconds=args.interval,
                    stop=lambda: interrupted or (stop is not None and stop()),
                    sleep=pause,
                    monotonic=clock_mono,
                    max_cycles=args.max_cycles,
                )
            finally:
                if previous is not None:
                    signal.signal(signal.SIGINT, previous)
            if interrupted:
                print("Shutdown: interrupted")
                return 130
            print(f"Scheduler stopped after {result.cycles} cycles, {result.failed_cycles} failed.")
            failed = state["failed"] or result.failed_cycles > 0
    finally:
        if owns_client:
            rest.close()
        engine.dispose()
    return 1 if failed else 0


def main(argv: list[str] | None = None) -> None:
    """Console-script entry. A keyboard interrupt exits 130."""
    try:
        raise SystemExit(run(argv))
    except KeyboardInterrupt:
        print("Shutdown: interrupted")
        raise SystemExit(130) from None


def _parse_since(parser: argparse.ArgumentParser, value: str | None) -> datetime | None:
    if value is None:
        return None
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        parser.error("--since must be an ISO-8601 UTC timestamp.")
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        parser.error("--since must include a UTC offset, for example 2026-12-13T14:00:00Z.")
    return parsed.astimezone(UTC)


def _print_outcomes(outcomes: list[SyncOutcome], *, as_json: bool) -> None:
    if as_json:
        import json

        print(json.dumps([_outcome_dict(item) for item in outcomes], indent=2))
        return
    for item in outcomes:
        error = f" error={item.error}" if item.error else ""
        covered = (
            item.covered_until.strftime("%Y-%m-%dT%H:%M:%SZ") if item.covered_until else "none"
        )
        print(
            f"{item.product_id} {item.granularity}s {item.status} "
            f"job={item.job_id} received={item.received} inserted={item.inserted} "
            f"skipped={item.skipped} empty={item.empty} missing={item.missing} "
            f"requests={item.request_count} "
            f"checkpoint={covered}{error}"
        )


def _outcome_dict(item: SyncOutcome) -> dict[str, object]:
    return {
        "job_id": item.job_id,
        "product_id": item.product_id,
        "granularity_seconds": item.granularity,
        "status": item.status,
        "received": item.received,
        "inserted": item.inserted,
        "skipped": item.skipped,
        "empty": item.empty,
        "missing": item.missing,
        "request_count": item.request_count,
        "covered_until": (
            item.covered_until.strftime("%Y-%m-%dT%H:%M:%SZ") if item.covered_until else None
        ),
        "error": item.error,
    }


def _configure_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%SZ",
    )
    logging.Formatter.converter = time.gmtime
