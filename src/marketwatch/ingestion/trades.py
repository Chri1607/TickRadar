"""Live trade events and Coinbase WebSocket message parsing.

This module does not open a socket. The feed in ``feed.py`` calls
:func:`parse_feed_message` for each text frame.

Coinbase Exchange documents the public feed at
``wss://ws-feed.exchange.coinbase.com``. A ``match`` message is one trade.
``side`` is the maker order side: ``sell`` means the resting order was a
sell, so the taker bought; ``buy`` means the resting order was a buy, so
the taker sold. That is not the aggressor side.

Message policy:

- ``match`` and ``last_match`` with valid fields become a :class:`Trade`.
  ``last_match`` is the latest trade Coinbase sends once after subscribe.
  It can be older than the moment the socket opened.
- ``subscriptions`` is ignored when it names ``matches`` and ``heartbeat``
  for every requested product. An empty or incomplete confirmation is
  rejected. A heartbeat proves the socket is alive. It does not fill a
  missing trade.
- Any other ``type`` is ignored. Coinbase may add message types.
- ``error`` is a session failure. The caller must not keep that socket.
- Malformed JSON, a missing field, a value of the wrong type, a bad price
  or size, a bad timestamp, or a product that was not requested is rejected.
  One bad frame does not describe the health of the connection.
"""

from __future__ import annotations

import json
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any

from marketwatch.ingestion.candles import SUPPORTED_PRODUCTS, require_product
from marketwatch.ingestion.errors import (
    FeedConfigError,
    FeedProtocolError,
    HistoricalRangeError,
    TradeValidationError,
)

PROVENANCE_LIVE = "live"
PROVENANCE_RECOVERED = "recovered"
TRADE_TYPES = frozenset({"match", "last_match"})
_MAKER_SIDES = frozenset({"buy", "sell"})
_TRADE_PROVENANCE = frozenset({PROVENANCE_LIVE, PROVENANCE_RECOVERED})


@dataclass(frozen=True, slots=True)
class Trade:
    """One public trade print. This is not an OHLCV candle.

    ``exchange_time`` is the timestamp Coinbase put on the trade.
    ``received_at`` is when this process decoded the frame. Both are UTC.
    ``price`` and ``size`` are ``Decimal`` values taken from the exchange
    text, not binary floats. ``provenance`` is ``live`` for a WebSocket
    print and ``recovered`` for a print read back from the REST trades
    endpoint. The two are not interchangeable.
    """

    product_id: str
    trade_id: int
    exchange_time: datetime
    received_at: datetime
    price: Decimal
    size: Decimal
    side: str
    sequence: int
    message_type: str
    provenance: str = PROVENANCE_LIVE

    def __post_init__(self) -> None:
        if self.provenance not in _TRADE_PROVENANCE:
            raise TradeValidationError("Trade provenance must be 'live' or 'recovered'.")
        if not isinstance(self.side, str) or self.side not in _MAKER_SIDES:
            raise TradeValidationError("side must be the maker side, 'buy' or 'sell'.")


@dataclass(frozen=True, slots=True)
class IgnoredMessage:
    """A frame the collector counts and does not turn into a trade."""

    message_type: str
    role: str


@dataclass(frozen=True, slots=True)
class Heartbeat:
    """One heartbeat. ``last_trade_id`` is the latest match the exchange has.

    A heartbeat does not contain that trade. It can show that a trade id
    exists even when this socket never received the match.
    """

    product_id: str
    last_trade_id: int
    sequence: int | None = None


def build_subscribe_message(products: Sequence[str]) -> dict[str, Any]:
    """Build the public subscribe frame for matches and heartbeats.

    The root ``product_ids`` list applies to every channel. No API key is
    included. The ticker and level2 channels are not requested: ticker is
    not a trade print, and level2 is an order book.
    """
    selected = normalize_products(products)
    return {
        "type": "subscribe",
        "product_ids": list(selected),
        "channels": ["matches", "heartbeat"],
    }


def normalize_products(products: Sequence[str]) -> tuple[str, ...]:
    """Return BTC-USD and ETH-USD, in order, without duplicates."""
    if not products:
        raise FeedConfigError("Select at least one of BTC-USD or ETH-USD.")
    selected: list[str] = []
    for product_id in products:
        try:
            product = require_product(product_id)
        except HistoricalRangeError as exc:
            raise FeedConfigError(str(exc)) from exc
        if product not in selected:
            selected.append(product)
    return tuple(selected)


def parse_feed_message(
    raw: str | bytes,
    *,
    received_at: datetime,
    products: Sequence[str] | None = None,
) -> Trade | IgnoredMessage:
    """Classify one WebSocket frame.

    ``received_at`` is recorded on a trade. It must already be UTC.
    ``products`` is the set this collector requested. A trade for another
    product is rejected even when MarketWatch supports that product.
    A subscription frame confirms the session only when it includes
    ``matches`` and ``heartbeat`` for every requested product. Confirmation
    is not required before the first trade.
    """
    received = _require_utc(received_at, "received_at")
    payload = _decode_object(raw)
    message_type = payload.get("type")
    if not isinstance(message_type, str) or not message_type:
        raise TradeValidationError("Trade message is missing type.")
    if message_type == "error":
        raise FeedProtocolError(_exchange_error(payload))
    if message_type == "subscriptions":
        _require_subscription(payload, products)
        return IgnoredMessage(message_type, "subscription")
    if message_type == "heartbeat":
        return IgnoredMessage(message_type, "heartbeat")
    if message_type not in TRADE_TYPES:
        return IgnoredMessage(message_type, "unsupported")
    return _parse_trade(payload, message_type, received, products, PROVENANCE_LIVE)


def trade_from_rest(product_id: str, row: Any, *, received_at: datetime) -> Trade:
    """Parse one public REST trade into a recovered :class:`Trade`.

    The REST payload has no match sequence. ``sequence`` is set to
    ``trade_id`` so the field stays a whole number. Aggregation does not
    use it. ``provenance`` is ``recovered``.
    """
    if not isinstance(row, dict):
        raise TradeValidationError("A REST trade must be a JSON object.")
    payload = dict(row)
    payload.setdefault("sequence", payload.get("trade_id"))
    payload.setdefault("product_id", product_id)
    return _parse_trade(
        payload,
        "match",
        _require_utc(received_at, "received_at"),
        None,
        PROVENANCE_RECOVERED,
    )


def read_heartbeat(raw: str | bytes) -> Heartbeat | None:
    """Return heartbeat metadata, or None when the frame is not a usable heartbeat.

    A malformed heartbeat stays ignorable. It must not fail the socket.
    ``last_trade_id`` is taken only when it is a whole number and
    ``product_id`` is one of the supported products.
    """
    try:
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8")
        payload = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None
    if not isinstance(payload, dict) or payload.get("type") != "heartbeat":
        return None
    product_id = payload.get("product_id")
    if not isinstance(product_id, str) or product_id not in SUPPORTED_PRODUCTS:
        return None
    trade_raw = payload.get("last_trade_id")
    if isinstance(trade_raw, bool) or not isinstance(trade_raw, int) or trade_raw < 0:
        return None
    sequence = payload.get("sequence")
    parsed_sequence = (
        sequence if isinstance(sequence, int) and not isinstance(sequence, bool) else None
    )
    return Heartbeat(product_id, trade_raw, parsed_sequence)


def _parse_trade(
    payload: dict[str, Any],
    message_type: str,
    received_at: datetime,
    products: Sequence[str] | None,
    provenance: str,
) -> Trade:
    product_id = payload.get("product_id")
    if not isinstance(product_id, str):
        raise TradeValidationError("product_id must be a string.")
    if product_id not in SUPPORTED_PRODUCTS:
        raise TradeValidationError(f"Unsupported product {product_id!r}.")
    if products is not None and product_id not in set(products):
        raise TradeValidationError(f"Product {product_id} was not requested.")
    for field in ("trade_id", "sequence", "time", "price", "size", "side"):
        if field not in payload:
            raise TradeValidationError(f"Trade message is missing {field}.")
    side = payload["side"]
    if not isinstance(side, str):
        raise TradeValidationError("side must be a string.")
    if side not in _MAKER_SIDES:
        raise TradeValidationError("side must be the maker side, 'buy' or 'sell'.")
    return Trade(
        product_id=str(product_id),
        trade_id=_whole_number(payload["trade_id"], "trade_id"),
        exchange_time=_exchange_time(payload["time"]),
        received_at=received_at,
        price=_positive_decimal(payload["price"], "price"),
        size=_positive_decimal(payload["size"], "size"),
        side=str(side),
        sequence=_whole_number(payload["sequence"], "sequence"),
        message_type=message_type,
        provenance=provenance,
    )


def _require_subscription(payload: dict[str, Any], products: Sequence[str] | None) -> None:
    """Reject a confirmation that cannot be checked safely or is incomplete.

    Field types are checked before any membership test. A list or object in
    ``name`` must not escape as ``TypeError``.
    """
    channels = payload.get("channels")
    if not isinstance(channels, list) or not channels:
        raise TradeValidationError("Subscription confirmation is missing channels.")
    found: dict[str, set[str]] = {}
    for channel in channels:
        if not isinstance(channel, dict):
            raise TradeValidationError("Subscription channel must be an object.")
        name = channel.get("name")
        product_ids = channel.get("product_ids")
        if not isinstance(name, str) or not name:
            raise TradeValidationError("Subscription channel is missing a name.")
        if not isinstance(product_ids, list) or not all(
            isinstance(item, str) for item in product_ids
        ):
            raise TradeValidationError("Subscription product_ids must be a list of strings.")
        found[name] = set(product_ids)
    if products is None:
        return
    required = set(products)
    for name in ("matches", "heartbeat"):
        if name not in found or not required <= found[name]:
            raise TradeValidationError(
                "Subscription confirmation does not include the requested channels."
            )


def _decode_object(raw: str | bytes) -> dict[str, Any]:
    if isinstance(raw, bytes):
        try:
            raw = raw.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise TradeValidationError("Trade message is not valid UTF-8.") from exc
    if not isinstance(raw, str) or not raw.strip():
        raise TradeValidationError("Trade message is empty.")
    try:
        payload = json.loads(raw, parse_float=Decimal, parse_constant=_reject_non_finite)
    except json.JSONDecodeError as exc:
        raise TradeValidationError("Trade message is not valid JSON.") from exc
    if not isinstance(payload, dict):
        raise TradeValidationError("Trade message must be a JSON object.")
    return payload


def _exchange_error(payload: dict[str, Any]) -> str:
    message = payload.get("message")
    reason = payload.get("reason")
    parts = [str(part) for part in (message, reason) if isinstance(part, str) and part.strip()]
    detail = ": ".join(parts) if parts else "Coinbase rejected the trade feed."
    return f"Coinbase rejected the trade feed: {detail}"


def _exchange_time(value: Any) -> datetime:
    if not isinstance(value, str) or not value.strip():
        raise TradeValidationError("time must be an ISO-8601 UTC timestamp.")
    raw = value.strip()
    if raw.endswith(("Z", "z")):
        raw = raw[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(raw)
    except ValueError as exc:
        raise TradeValidationError("time must be an ISO-8601 UTC timestamp.") from exc
    return _require_utc(parsed, "time")


def _require_utc(value: datetime, name: str) -> datetime:
    if not isinstance(value, datetime):
        raise TradeValidationError(f"{name} must be a datetime.")
    if value.tzinfo is None or value.utcoffset() is None:
        raise TradeValidationError(f"{name} must be timezone-aware UTC.")
    if value.utcoffset() != timedelta(0):
        raise TradeValidationError(f"{name} must be UTC.")
    return value.astimezone(UTC)


def _whole_number(value: Any, field: str) -> int:
    if isinstance(value, bool) or isinstance(value, float) or value is None:
        raise TradeValidationError(f"{field} must be a non-negative whole number.")
    if isinstance(value, int):
        number = value
    elif isinstance(value, str):
        try:
            decimal = Decimal(value)
        except InvalidOperation as exc:
            raise TradeValidationError(f"{field} must be a non-negative whole number.") from exc
        if not decimal.is_finite() or decimal != decimal.to_integral_value():
            raise TradeValidationError(f"{field} must be a non-negative whole number.")
        number = int(decimal)
    else:
        raise TradeValidationError(f"{field} must be a non-negative whole number.")
    if number < 0:
        raise TradeValidationError(f"{field} must be a non-negative whole number.")
    return number


def _positive_decimal(value: Any, field: str) -> Decimal:
    if isinstance(value, bool) or isinstance(value, float) or value is None:
        raise TradeValidationError(f"{field} must be a positive number.")
    if isinstance(value, Decimal):
        number = value
    elif isinstance(value, int):
        number = Decimal(value)
    elif isinstance(value, str):
        try:
            number = Decimal(value)
        except InvalidOperation as exc:
            raise TradeValidationError(f"{field} must be a positive number.") from exc
    else:
        raise TradeValidationError(f"{field} must be a positive number.")
    if not number.is_finite() or number <= 0:
        raise TradeValidationError(f"{field} must be a positive number.")
    return number


def _reject_non_finite(value: str) -> Any:
    raise TradeValidationError(f"Trade message contains a non-finite number ({value}).")
