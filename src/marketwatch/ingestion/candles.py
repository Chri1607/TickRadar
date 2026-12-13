"""Typed historical candles and Coinbase row parsing.

Coinbase Exchange returns each candle as
``[timestamp, low, high, open, close, volume]``.
That is not the conventional open-high-low-close order.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any

from marketwatch.ingestion.errors import CandleValidationError, HistoricalRangeError

SUPPORTED_PRODUCTS = frozenset({"BTC-USD", "ETH-USD"})
SUPPORTED_GRANULARITIES = frozenset({60, 300})
PROVENANCE_BACKFILL = "backfill"
# Coinbase rejects a request that selects more than 300 candles. One extra
# bucket may be returned before ``start``, so each page asks for 299.
MAX_CANDLES_PER_REQUEST = 300
PAGE_CANDLE_BUDGET = MAX_CANDLES_PER_REQUEST - 1


PROVENANCE_LIVE = "live"
PROVENANCE_RECOVERED = "recovered"
CANDLE_PROVENANCE = frozenset({PROVENANCE_BACKFILL, PROVENANCE_LIVE, PROVENANCE_RECOVERED})


@dataclass(frozen=True, slots=True)
class Candle:
    """One OHLCV bucket.

    ``timestamp`` is the bucket start in UTC. The bucket interval is
    ``[timestamp, timestamp + granularity)``. Prices and volume use
    ``Decimal``. ``provenance`` is ``backfill`` for a Coinbase REST candle,
    ``live`` for a candle built only from WebSocket prints, and
    ``recovered`` when recovered prints were folded into the bucket.
    """

    product_id: str
    timestamp: datetime
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: Decimal
    granularity: int
    provenance: str = PROVENANCE_BACKFILL

    def __post_init__(self) -> None:
        if self.provenance not in CANDLE_PROVENANCE:
            raise CandleValidationError(
                "Candle provenance must be 'backfill' for REST history, "
                "'live' for trade aggregation, or 'recovered' for a repaired bucket."
            )

    def to_record(self) -> dict[str, str | int]:
        """Return the JSON object stored in a local snapshot."""
        return {
            "product_id": self.product_id,
            "timestamp": format_utc(self.timestamp),
            "open": _decimal_text(self.open),
            "high": _decimal_text(self.high),
            "low": _decimal_text(self.low),
            "close": _decimal_text(self.close),
            "volume": _decimal_text(self.volume),
            "granularity_seconds": self.granularity,
            "provenance": self.provenance,
        }


def parse_candle(product_id: str, granularity: int, row: Any) -> Candle:
    """Parse one Coinbase candle array into a validated :class:`Candle`."""
    product = require_product(product_id)
    bucket_seconds = require_granularity(granularity)
    if not isinstance(row, (list, tuple)) or len(row) != 6:
        raise CandleValidationError(
            "A Coinbase candle must be [timestamp, low, high, open, close, volume]."
        )

    timestamp_raw, low_raw, high_raw, open_raw, close_raw, volume_raw = row
    timestamp = _timestamp_from_unix(timestamp_raw, bucket_seconds)
    low = _price(low_raw, "low")
    high = _price(high_raw, "high")
    open_ = _price(open_raw, "open")
    close = _price(close_raw, "close")
    volume = _volume(volume_raw)
    if low > open_ or low > close or open_ > high or close > high:
        raise CandleValidationError(
            "OHLC is inconsistent: low must be <= open and close, "
            "and open and close must be <= high."
        )
    return Candle(
        product_id=product,
        timestamp=timestamp,
        open=open_,
        high=high,
        low=low,
        close=close,
        volume=volume,
        granularity=bucket_seconds,
        provenance=PROVENANCE_BACKFILL,
    )


def require_product(product_id: str) -> str:
    """Return ``product_id`` when it is one of the version-1 markets."""
    if product_id not in SUPPORTED_PRODUCTS:
        supported = ", ".join(sorted(SUPPORTED_PRODUCTS))
        raise HistoricalRangeError(
            f"Unsupported product {product_id!r}. Supported products: {supported}."
        )
    return product_id


def require_granularity(granularity: object) -> int:
    """Return the granularity when it is 60 or 300 seconds."""
    if isinstance(granularity, bool) or not isinstance(granularity, int):
        raise HistoricalRangeError("Granularity must be 60 or 300 seconds.")
    if granularity not in SUPPORTED_GRANULARITIES:
        raise HistoricalRangeError(
            "Granularity must be 60 seconds (1 minute) or 300 seconds (5 minutes). "
            "Other Coinbase granularities are outside this milestone."
        )
    return granularity


def require_utc(value: datetime, name: str) -> datetime:
    """Return ``value`` in UTC, rejecting naive or non-UTC datetimes."""
    if not isinstance(value, datetime):
        raise HistoricalRangeError(f"{name} must be a datetime.")
    if value.tzinfo is None or value.utcoffset() is None:
        raise HistoricalRangeError(
            f"{name} must be timezone-aware UTC, for example 2026-12-09T12:00:00Z."
        )
    if value.utcoffset() != timedelta(0):
        raise HistoricalRangeError(
            f"{name} must be UTC. Convert other offsets to UTC before downloading."
        )
    return value.astimezone(UTC)


def require_utc_range(start: datetime, end: datetime) -> tuple[datetime, datetime]:
    """Validate a half-open ``[start, end)`` interval of whole UTC seconds."""
    start_utc = require_utc(start, "start")
    end_utc = require_utc(end, "end")
    if start_utc.microsecond or end_utc.microsecond:
        raise HistoricalRangeError("start and end must be whole UTC seconds.")
    if start_utc >= end_utc:
        raise HistoricalRangeError(
            "start must be earlier than end. The requested interval is half-open [start, end)."
        )
    return start_utc, end_utc


def unix_seconds(value: datetime) -> int:
    """Return whole Unix seconds without going through a binary float."""
    utc = require_utc(value, "timestamp")
    if utc.microsecond:
        raise HistoricalRangeError("timestamp must be a whole UTC second.")
    delta = utc - datetime(1970, 1, 1, tzinfo=UTC)
    return delta.days * 86400 + delta.seconds


def format_utc(value: datetime) -> str:
    """Format an aware datetime as ``YYYY-MM-DDTHH:MM:SSZ``."""
    utc = value.astimezone(UTC)
    return utc.strftime("%Y-%m-%dT%H:%M:%SZ")


def _timestamp_from_unix(value: Any, granularity: int) -> datetime:
    seconds = _whole_seconds(value)
    if seconds % granularity != 0:
        raise CandleValidationError(
            f"timestamp {seconds} is not aligned to a {granularity}-second bucket."
        )
    try:
        return datetime.fromtimestamp(seconds, tz=UTC)
    except (OverflowError, OSError, ValueError) as exc:
        raise CandleValidationError("timestamp is outside the supported range.") from exc


def _whole_seconds(value: Any) -> int:
    number = _decimal(value, "timestamp")
    if number != number.to_integral_value() or number < 0:
        raise CandleValidationError("timestamp must be a non-negative whole Unix second.")
    return int(number)


def _price(value: Any, field: str) -> Decimal:
    number = _decimal(value, field)
    if number <= 0:
        raise CandleValidationError(f"{field} must be a positive price.")
    return number


def _volume(value: Any) -> Decimal:
    number = _decimal(value, "volume")
    if number < 0:
        raise CandleValidationError("volume must be greater than or equal to zero.")
    return number


def _decimal(value: Any, field: str) -> Decimal:
    if isinstance(value, bool) or value is None:
        raise CandleValidationError(f"{field} must be a finite number.")
    if isinstance(value, Decimal):
        number = value
    elif isinstance(value, int):
        number = Decimal(value)
    elif isinstance(value, float):
        number = Decimal(str(value))
    elif isinstance(value, str):
        try:
            number = Decimal(value)
        except InvalidOperation as exc:
            raise CandleValidationError(f"{field} must be a finite number.") from exc
    else:
        raise CandleValidationError(f"{field} must be a finite number.")
    if not number.is_finite():
        raise CandleValidationError(f"{field} must be a finite number.")
    return number


def _decimal_text(value: Decimal) -> str:
    return format(value, "f")
