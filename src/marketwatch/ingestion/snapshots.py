"""Local JSON snapshots of historical Coinbase candles.

Files under ``data/raw/coinbase/`` are gitignored. They keep the exchange
rows that passed validation and list missing bucket starts without filling them.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

from marketwatch.ingestion.candles import format_utc, require_utc
from marketwatch.ingestion.history import HistoricalCandles

SNAPSHOT_SCHEMA_VERSION = 1
SNAPSHOT_SOURCE = "Coinbase Exchange REST"
SNAPSHOT_ENDPOINT = "GET /products/{product_id}/candles"


def save_snapshot(
    download: HistoricalCandles,
    output: Path,
    *,
    retrieved_at: datetime | None = None,
) -> Path:
    """Write ``download`` to a ``.json`` file or to a file inside a directory.

    A path that ends in ``.json`` is the file. Any other path is a directory,
    and the file name is derived from the product, granularity, and range.
    """
    retrieved = require_utc(retrieved_at or datetime.now(UTC), "retrieved_at")
    path = _output_path(download, output)
    path.parent.mkdir(parents=True, exist_ok=True)
    document = build_snapshot(download, retrieved_at=retrieved)
    path.write_text(json.dumps(document, indent=2) + "\n", encoding="utf-8")
    return path


def build_snapshot(download: HistoricalCandles, *, retrieved_at: datetime) -> dict[str, object]:
    """Return the snapshot document without writing it."""
    retrieved = require_utc(retrieved_at, "retrieved_at")
    return {
        "schema_version": SNAPSHOT_SCHEMA_VERSION,
        "source": SNAPSHOT_SOURCE,
        "endpoint": SNAPSHOT_ENDPOINT,
        "product_id": download.product_id,
        "granularity_seconds": download.granularity,
        "requested_start": format_utc(download.start),
        "requested_end": format_utc(download.end),
        "interval": "[start, end)",
        "retrieved_at": format_utc(retrieved),
        "provenance": "backfill",
        "candle_count": len(download.candles),
        "missing_count": len(download.missing_timestamps),
        "missing_timestamps": [format_utc(ts) for ts in download.missing_timestamps],
        "dropped_out_of_range": download.dropped_out_of_range,
        "request_count": download.request_count,
        "candles": [candle.to_record() for candle in download.candles],
    }


def snapshot_filename(download: HistoricalCandles) -> str:
    """Return a stable file name for ``download``."""
    start = download.start.strftime("%Y%m%dT%H%M%SZ")
    end = download.end.strftime("%Y%m%dT%H%M%SZ")
    return f"{download.product_id}_{download.granularity}s_{start}_{end}.json"


def _output_path(download: HistoricalCandles, output: Path) -> Path:
    if output.suffix.lower() == ".json":
        return output
    return output / snapshot_filename(download)
