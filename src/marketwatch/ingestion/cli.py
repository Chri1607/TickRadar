"""Command-line download of historical Coinbase candles."""

from __future__ import annotations

import argparse
import sys
from datetime import datetime
from pathlib import Path

from marketwatch.database.errors import DatabaseError
from marketwatch.database.persist import StoredIngestionJob, persist_historical_candles
from marketwatch.ingestion.candles import (
    SUPPORTED_GRANULARITIES,
    SUPPORTED_PRODUCTS,
    format_utc,
    require_utc,
)
from marketwatch.ingestion.client import DEFAULT_BASE_URL, CoinbaseRestClient
from marketwatch.ingestion.errors import IngestionError
from marketwatch.ingestion.history import (
    DEFAULT_MAX_REQUESTS,
    HistoricalCandles,
    fetch_historical_candles,
)
from marketwatch.ingestion.snapshots import save_snapshot


def build_parser() -> argparse.ArgumentParser:
    """Return the historical-download argument parser."""
    parser = argparse.ArgumentParser(
        prog="marketwatch-history",
        description=(
            "Download historical Coinbase Exchange candles for BTC-USD or ETH-USD. "
            "Saved rows are REST backfill, not a live capture."
        ),
    )
    parser.add_argument("--product", required=True, choices=sorted(SUPPORTED_PRODUCTS))
    parser.add_argument(
        "--start",
        required=True,
        help="Inclusive UTC start, for example 2026-12-09T00:00:00Z.",
    )
    parser.add_argument(
        "--end",
        required=True,
        help="Exclusive UTC end, for example 2026-12-09T06:00:00Z.",
    )
    parser.add_argument(
        "--granularity",
        required=True,
        type=int,
        choices=sorted(SUPPORTED_GRANULARITIES),
        help="Bucket size in seconds: 60 or 300.",
    )
    parser.add_argument(
        "--output",
        default="data/raw/coinbase",
        help="Output directory or .json file path. Default: data/raw/coinbase",
    )
    parser.add_argument("--base-url", default=DEFAULT_BASE_URL)
    parser.add_argument("--max-requests", type=int, default=DEFAULT_MAX_REQUESTS)
    parser.add_argument(
        "--persist",
        choices=("json", "database", "both"),
        default="json",
        help=(
            "json writes a local snapshot and does not need PostgreSQL. "
            "database stores candles and an ingestion job. both does both."
        ),
    )
    return parser


def run(argv: list[str] | None = None, *, client: CoinbaseRestClient | None = None) -> int:
    """Download one range and print a short summary. Return a process code.

    Pass ``client`` only from tests. The command-line path opens and closes
    its own client.
    """
    args = build_parser().parse_args(argv)
    start = parse_cli_timestamp(args.start, "start")
    end = parse_cli_timestamp(args.end, "end")
    if client is None:
        with CoinbaseRestClient(base_url=args.base_url) as owned:
            download = _download(
                owned, args.product, start, end, args.granularity, args.max_requests
            )
    else:
        download = _download(client, args.product, start, end, args.granularity, args.max_requests)
    snapshot_path = None
    job = None
    if args.persist in {"json", "both"}:
        snapshot_path = save_snapshot(download, Path(args.output))
    if args.persist in {"database", "both"}:
        job = persist_historical_candles(download)
    print_summary(download, snapshot_path, job)
    return 0


def _download(
    client: CoinbaseRestClient,
    product: str,
    start: datetime,
    end: datetime,
    granularity: int,
    max_requests: int,
) -> HistoricalCandles:
    return fetch_historical_candles(
        client,
        product,
        start,
        end,
        granularity,
        max_requests=max_requests,
        page_delay_seconds=0.25,
    )


def main(argv: list[str] | None = None) -> None:
    """CLI entry point. Validation and HTTP failures exit non-zero."""
    try:
        code = run(argv)
    except (IngestionError, DatabaseError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        code = 1
    raise SystemExit(code)


def parse_cli_timestamp(text: str, name: str) -> datetime:
    """Parse an ISO-8601 UTC timestamp from the command line."""
    raw = text.strip()
    if raw.endswith(("Z", "z")):
        raw = raw[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(raw)
    except ValueError as exc:
        raise IngestionError(
            f"{name} must be an ISO-8601 UTC timestamp, for example 2026-12-09T12:00:00Z."
        ) from exc
    return require_utc(parsed, name)


def print_summary(
    download: HistoricalCandles,
    path: Path | None,
    job: StoredIngestionJob | None = None,
) -> None:
    """Print the download result. This does not invent missing prices."""
    if download.candles:
        first = format_utc(download.candles[0].timestamp)
        last = format_utc(download.candles[-1].timestamp)
    else:
        first = "none"
        last = "none"
    print(f"Product: {download.product_id}")
    print(f"Candles: {len(download.candles)}")
    print(f"Granularity: {download.granularity} seconds")
    print(f"First: {first}")
    print(f"Last: {last}")
    print(f"Missing intervals: {len(download.missing_timestamps)}")
    if download.missing_timestamps:
        preview = [format_utc(ts) for ts in download.missing_timestamps[:5]]
        extra = len(download.missing_timestamps) - len(preview)
        shown = ", ".join(preview)
        if extra:
            shown = f"{shown} (+{extra} more)"
        print(f"Missing example: {shown}")
    if download.dropped_out_of_range:
        print(f"Dropped out-of-range candles: {download.dropped_out_of_range}")
    print("Provenance: backfill")
    if path is not None:
        print(f"Output: {path}")
    if job is not None:
        already_stored = job.received_count - job.persisted_count
        print(f"Database job: {job.id} {job.status}")
        print(f"Inserted: {job.persisted_count}")
        print(f"Already stored: {already_stored}")


if __name__ == "__main__":
    main()
