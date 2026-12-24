"""``marketwatch-features``: reconstruct a causal feature dataset from stored candles.

The command reads the current PostgreSQL state and writes two files. It does
not call Coinbase, write to the database, or fit a model. Its ``--as-of``
filter applies to theoretical candle closing times, not historical database
availability. Use ``marketwatch-sync`` first when the requested range lacks
candles.
"""

from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path

from sqlalchemy.exc import SQLAlchemyError

from marketwatch.database.errors import DatabaseConfigError
from marketwatch.database.session import create_db_engine, create_session_factory
from marketwatch.features.config import PRIMARY_GRANULARITY, DatasetRequest, FeatureConfig
from marketwatch.features.dataset import FeatureDataset, build_feature_dataset, write_dataset
from marketwatch.features.loader import load_source
from marketwatch.ingestion.candles import SUPPORTED_GRANULARITIES, SUPPORTED_PRODUCTS
from marketwatch.ingestion.cli import parse_cli_timestamp
from marketwatch.ingestion.errors import IngestionError

DEFAULT_OUTPUT_DIR = Path("data") / "features"


def build_parser() -> argparse.ArgumentParser:
    """Return the feature command parser."""
    parser = argparse.ArgumentParser(
        prog="marketwatch-features",
        description=(
            "Retrospectively reconstruct causal price, volatility, volume, and cross-asset "
            "features from the currently stored candles and quality notes, then write a CSV "
            "dataset with JSON metadata."
        ),
    )
    parser.add_argument(
        "--product",
        action="append",
        choices=tuple(sorted(SUPPORTED_PRODUCTS)),
        help="Market to include. Repeat for both. Default: BTC-USD and ETH-USD.",
    )
    parser.add_argument(
        "--granularity",
        type=int,
        default=PRIMARY_GRANULARITY,
        choices=tuple(sorted(SUPPORTED_GRANULARITIES)),
        help="Candle bucket size in seconds. Default: 300.",
    )
    parser.add_argument("--start", required=True, help="First output bucket, UTC, inclusive.")
    parser.add_argument("--end", required=True, help="Output end, UTC, exclusive.")
    parser.add_argument(
        "--as-of",
        help=(
            "Restrict output to buckets whose theoretical candle closing time is at or "
            "before this UTC time. Default: now. This does not recreate the historical "
            "database state or actual receipt/recovery availability."
        ),
    )
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    parser.add_argument("--json", action="store_true", help="Print the summary as JSON.")
    return parser


def run(
    argv: list[str] | None = None,
    *,
    clock: Callable[[], datetime] | None = None,
    database_url: str | None = None,
) -> int:
    """Build and write the dataset. Return 0 on success."""
    parser = build_parser()
    args = parser.parse_args(argv)
    now = (clock or (lambda: datetime.now(UTC)))()
    try:
        request = DatasetRequest(
            products=tuple(args.product or sorted(SUPPORTED_PRODUCTS)),
            granularity=args.granularity,
            start=parse_cli_timestamp(args.start, "--start"),
            end=parse_cli_timestamp(args.end, "--end"),
            as_of=parse_cli_timestamp(args.as_of, "--as-of") if args.as_of else now,
        )
    except (ValueError, IngestionError) as exc:
        parser.error(str(exc))
    config = FeatureConfig()
    try:
        engine = create_db_engine(database_url)
        try:
            factory = create_session_factory(engine)
            with factory() as session:
                source = load_source(session, request, config)
                session.rollback()
        finally:
            engine.dispose()
    except DatabaseConfigError:
        print("Check DATABASE_URL. A valid PostgreSQL database URL is required.", file=sys.stderr)
        return 2
    except (SQLAlchemyError, OSError):
        print(
            "Cannot read candles from PostgreSQL. Check connectivity and migrations.",
            file=sys.stderr,
        )
        return 1
    try:
        dataset = build_feature_dataset(source, request, config, generated_at=now)
    except ValueError as exc:
        print(str(exc), file=sys.stderr)
        return 2
    csv_path, meta_path = write_dataset(dataset, args.output_dir, request)
    summary = summarize(dataset, csv_path, meta_path)
    print(json.dumps(summary, indent=2) if args.json else format_summary(summary))
    return 0


def summarize(dataset: FeatureDataset, csv_path: Path, meta_path: Path) -> dict[str, object]:
    """The printed summary: counts per product, not feature values."""
    meta = dataset.metadata
    quality = meta["quality"]
    return {
        "feature_set_version": meta["feature_set_version"],
        "granularity_seconds": meta["request"]["granularity_seconds"],
        "output_interval": [meta["request"]["start"], meta["request"]["effective_end"]],
        "loaded_interval": [
            meta["source"]["loaded_interval"]["start"],
            meta["source"]["loaded_interval"]["end"],
        ],
        "feature_count": meta["summary"]["feature_count"],
        "rows": meta["summary"]["rows"],
        "eligible_rows": meta["summary"]["eligible_rows"],
        "products": {
            product: {
                "rows": item["rows"],
                "source_candles_loaded": item["source_candles_loaded"],
                "source_candles_in_output": item["source_candles_in_output"],
                "first_eligible": item["first_eligible"],
                "eligibility": {k: v for k, v in item["eligibility"].items() if v},
            }
            for product, item in quality.items()
        },
        "content_sha256": meta["content_sha256"],
        "csv": str(csv_path),
        "metadata": str(meta_path),
    }


def format_summary(summary: dict[str, object]) -> str:
    """Readable summary for the terminal."""
    lines = [
        f"Feature set v{summary['feature_set_version']}, {summary['granularity_seconds']}s buckets",
        f"Output interval: {summary['output_interval'][0]} -> {summary['output_interval'][1]}",
        f"Loaded interval: {summary['loaded_interval'][0]} -> {summary['loaded_interval'][1]}",
        f"Features: {summary['feature_count']}  Rows: {summary['rows']}  "
        f"Eligible: {summary['eligible_rows']}",
    ]
    for product, item in summary["products"].items():
        reasons = ", ".join(f"{key}={value}" for key, value in item["eligibility"].items())
        lines.append(
            f"  {product}: rows={item['rows']} source_loaded={item['source_candles_loaded']} "
            f"first_eligible={item['first_eligible']} [{reasons}]"
        )
    lines += [
        f"SHA-256: {summary['content_sha256']}",
        f"CSV: {summary['csv']}",
        f"Metadata: {summary['metadata']}",
    ]
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> None:
    """Console-script entry."""
    raise SystemExit(run(argv))
