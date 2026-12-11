"""Paginated historical candle downloads.

Requested intervals are half-open: a candle is kept when
``start <= timestamp < end``. Missing buckets are reported and are not
filled with invented prices.
"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from marketwatch.ingestion.candles import (
    PAGE_CANDLE_BUDGET,
    Candle,
    format_utc,
    parse_candle,
    require_granularity,
    require_product,
    require_utc_range,
    unix_seconds,
)
from marketwatch.ingestion.client import CoinbaseRestClient
from marketwatch.ingestion.errors import CandleValidationError, HistoricalRangeError

DEFAULT_MAX_REQUESTS = 8
ABSOLUTE_MAX_REQUESTS = 24
DEFAULT_PAGE_DELAY_SECONDS = 0.25


@dataclass(frozen=True, slots=True)
class HistoricalCandles:
    """Validated candles for one product and one requested interval."""

    product_id: str
    granularity: int
    start: datetime
    end: datetime
    candles: tuple[Candle, ...]
    missing_timestamps: tuple[datetime, ...]
    dropped_out_of_range: int
    request_count: int


def fetch_historical_candles(
    client: CoinbaseRestClient,
    product_id: str,
    start: datetime,
    end: datetime,
    granularity: int,
    *,
    max_requests: int = DEFAULT_MAX_REQUESTS,
    page_candle_budget: int = PAGE_CANDLE_BUDGET,
    page_delay_seconds: float = DEFAULT_PAGE_DELAY_SECONDS,
    sleep: Callable[[float], None] | None = None,
) -> HistoricalCandles:
    """Download and validate candles for ``[start, end)``.

    Each Coinbase request covers at most ``page_candle_budget`` buckets,
    which defaults to 299 so a page stays inside the 300-candle cap.
    ``max_requests`` cannot exceed :data:`ABSOLUTE_MAX_REQUESTS`.
    """
    product = require_product(product_id)
    bucket_seconds = require_granularity(granularity)
    start_utc, end_utc = require_utc_range(start, end)
    budget = _require_page_budget(page_candle_budget)
    request_limit = _require_max_requests(max_requests)
    page_span = timedelta(seconds=bucket_seconds * budget)
    planned = _count_pages(start_utc, end_utc, page_span)
    if planned > request_limit:
        raise HistoricalRangeError(
            f"The range needs {planned} Coinbase requests and the cap is "
            f"{request_limit}. Narrow [start, end) or raise max_requests "
            f"up to {ABSOLUTE_MAX_REQUESTS}."
        )

    if not expected_bucket_starts(start_utc, end_utc, bucket_seconds):
        return HistoricalCandles(
            product_id=product,
            granularity=bucket_seconds,
            start=start_utc,
            end=end_utc,
            candles=(),
            missing_timestamps=(),
            dropped_out_of_range=0,
            request_count=0,
        )

    pause = sleep or time.sleep
    collected: dict[datetime, Candle] = {}
    dropped = 0
    cursor = start_utc
    request_count = 0
    while cursor < end_utc:
        page_end = min(cursor + page_span, end_utc)
        rows = client.fetch_candle_page(product, bucket_seconds, cursor, page_end)
        request_count += 1
        for row in rows:
            candle = parse_candle(product, bucket_seconds, row)
            if candle.timestamp < start_utc or candle.timestamp >= end_utc:
                dropped += 1
                continue
            previous = collected.get(candle.timestamp)
            if previous is not None and previous != candle:
                raise CandleValidationError(
                    f"Conflicting candle rows for {product} at {format_utc(candle.timestamp)}."
                )
            collected[candle.timestamp] = candle
        cursor = page_end
        if cursor < end_utc and page_delay_seconds > 0:
            pause(page_delay_seconds)

    ordered = tuple(sorted(collected.values(), key=lambda candle: candle.timestamp))
    present = {candle.timestamp for candle in ordered}
    missing = tuple(
        bucket
        for bucket in expected_bucket_starts(start_utc, end_utc, bucket_seconds)
        if bucket not in present
    )
    return HistoricalCandles(
        product_id=product,
        granularity=bucket_seconds,
        start=start_utc,
        end=end_utc,
        candles=ordered,
        missing_timestamps=missing,
        dropped_out_of_range=dropped,
        request_count=request_count,
    )


def expected_bucket_starts(
    start: datetime, end: datetime, granularity: int
) -> tuple[datetime, ...]:
    """Return aligned bucket starts inside the half-open interval."""
    start_utc, end_utc = require_utc_range(start, end)
    bucket_seconds = require_granularity(granularity)
    first = _first_bucket_epoch(start_utc, bucket_seconds)
    end_limit = unix_seconds(end_utc)
    bucket = first
    starts: list[datetime] = []
    while bucket < end_limit:
        starts.append(datetime.fromtimestamp(bucket, tz=UTC))
        bucket += bucket_seconds
    return tuple(starts)


def _first_bucket_epoch(start: datetime, granularity: int) -> int:
    epoch = unix_seconds(start)
    remainder = epoch % granularity
    if remainder == 0:
        return epoch
    return epoch - remainder + granularity


def _count_pages(start: datetime, end: datetime, page_span: timedelta) -> int:
    count = 0
    cursor = start
    while cursor < end:
        count += 1
        cursor += page_span
    return count


def _require_page_budget(page_candle_budget: int) -> int:
    if (
        isinstance(page_candle_budget, bool)
        or not isinstance(page_candle_budget, int)
        or not 1 <= page_candle_budget <= PAGE_CANDLE_BUDGET
    ):
        raise HistoricalRangeError(f"page_candle_budget must be from 1 to {PAGE_CANDLE_BUDGET}.")
    return page_candle_budget


def _require_max_requests(max_requests: int) -> int:
    if (
        isinstance(max_requests, bool)
        or not isinstance(max_requests, int)
        or not 1 <= max_requests <= ABSOLUTE_MAX_REQUESTS
    ):
        raise HistoricalRangeError(f"max_requests must be from 1 to {ABSOLUTE_MAX_REQUESTS}.")
    return max_requests
