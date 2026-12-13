"""Read-only sync status from PostgreSQL.

``marketwatch-status`` does not start a scheduler and does not call Coinbase.
Exit 0 means the report was read. It does not mean the data is complete.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Callable
from datetime import UTC, datetime

from sqlalchemy.exc import SQLAlchemyError

from marketwatch.database.errors import DatabaseConfigError
from marketwatch.database.session import create_db_engine, create_session_factory
from marketwatch.ingestion.candles import SUPPORTED_GRANULARITIES, SUPPORTED_PRODUCTS
from marketwatch.services.monitor import build_report, format_report


def build_parser() -> argparse.ArgumentParser:
    """Return the status command parser."""
    parser = argparse.ArgumentParser(
        prog="marketwatch-status",
        description=(
            "Show checkpoints, recent jobs, freshness, and unresolved quality gaps. "
            "A successful job is not the same as complete history."
        ),
    )
    parser.add_argument(
        "--product",
        action="append",
        choices=tuple(sorted(SUPPORTED_PRODUCTS)),
        help="Limit the missing-checkpoint check to this product. Repeat as needed.",
    )
    parser.add_argument(
        "--granularity",
        action="append",
        type=int,
        choices=tuple(sorted(SUPPORTED_GRANULARITIES)),
        help="Limit the missing-checkpoint check to this bucket size.",
    )
    parser.add_argument("--limit", type=int, default=20, help="How many recent jobs to include.")
    parser.add_argument("--json", action="store_true", help="Print the report as JSON.")
    return parser


def run(
    argv: list[str] | None = None,
    *,
    clock: Callable[[], datetime] | None = None,
    database_url: str | None = None,
) -> int:
    """Print the persistent status. Return 0 when the database can be read."""
    parser = build_parser()
    args = parser.parse_args(argv)
    if not 1 <= args.limit <= 1000:
        parser.error("--limit must be between 1 and 1000.")
    now = clock or (lambda: datetime.now(UTC))
    try:
        engine = create_db_engine(database_url)
        try:
            factory = create_session_factory(engine)
            with factory() as session:
                report = build_report(
                    session,
                    now=now(),
                    job_limit=args.limit,
                    products=tuple(args.product or ()),
                    granularities=tuple(args.granularity or ()),
                )
        finally:
            engine.dispose()
    except DatabaseConfigError:
        print("Check DATABASE_URL. A valid PostgreSQL database URL is required.", file=sys.stderr)
        return 2
    except (SQLAlchemyError, OSError):
        print("Cannot read PostgreSQL status. Check connectivity and migrations.", file=sys.stderr)
        return 1
    if args.json:
        print(json.dumps(report, indent=2))
    else:
        print(format_report(report))
    return 0


def main(argv: list[str] | None = None) -> None:
    """Console-script entry."""
    raise SystemExit(run(argv))
