"""Public Coinbase Exchange REST client for historical candles.

The client calls ``GET /products/{product_id}/candles`` without credentials.
It retries connection failures, timeouts, HTTP 429, and HTTP 5xx a bounded
number of times. Malformed payloads and other HTTP statuses are not retried.
"""

from __future__ import annotations

import json
import random
import time
from collections.abc import Callable
from datetime import UTC, datetime
from decimal import Decimal
from email.utils import parsedate_to_datetime
from typing import Any

import httpx

from marketwatch.ingestion.candles import (
    require_granularity,
    require_product,
    require_utc_range,
    unix_seconds,
)
from marketwatch.ingestion.errors import (
    CoinbaseConnectionError,
    CoinbasePayloadError,
    CoinbaseStatusError,
)

DEFAULT_BASE_URL = "https://api.exchange.coinbase.com"
DEFAULT_TIMEOUT = httpx.Timeout(connect=5.0, read=15.0, write=10.0, pool=5.0)
DEFAULT_MAX_RETRIES = 3
DEFAULT_BACKOFF_SECONDS = 0.5
DEFAULT_BACKOFF_CAP_SECONDS = 8.0
DEFAULT_RETRY_AFTER_CAP_SECONDS = 30.0
_RETRYABLE_STATUS = frozenset({408, 429})
_USER_AGENT = "marketwatch/0.0.1 (historical-candles)"


class CoinbaseRestClient:
    """Reusable ``httpx`` client for the public candle endpoint."""

    def __init__(
        self,
        *,
        base_url: str = DEFAULT_BASE_URL,
        timeout: httpx.Timeout | None = None,
        transport: httpx.BaseTransport | None = None,
        max_retries: int = DEFAULT_MAX_RETRIES,
        backoff_seconds: float = DEFAULT_BACKOFF_SECONDS,
        backoff_cap_seconds: float = DEFAULT_BACKOFF_CAP_SECONDS,
        retry_after_cap_seconds: float = DEFAULT_RETRY_AFTER_CAP_SECONDS,
        sleep: Callable[[float], None] | None = None,
        rng: random.Random | None = None,
    ) -> None:
        if max_retries < 0:
            raise ValueError("max_retries must be greater than or equal to zero.")
        self.max_retries = max_retries
        self.backoff_seconds = backoff_seconds
        self.backoff_cap_seconds = backoff_cap_seconds
        self.retry_after_cap_seconds = retry_after_cap_seconds
        self._sleep = sleep or _default_sleep
        self._rng = rng or random.Random()
        self._client = httpx.Client(
            base_url=base_url,
            timeout=timeout or DEFAULT_TIMEOUT,
            transport=transport,
            headers={"Accept": "application/json", "User-Agent": _USER_AGENT},
        )

    def __enter__(self) -> CoinbaseRestClient:
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()

    def close(self) -> None:
        """Close the underlying HTTP connection pool."""
        self._client.close()

    def fetch_candle_page(
        self,
        product_id: str,
        granularity: int,
        start: datetime,
        end: datetime,
    ) -> list[Any]:
        """Return one raw JSON page for the half-open interval ``[start, end)``.

        ``start`` and ``end`` are sent together as Unix seconds. The caller
        filters rows that fall outside the requested interval.
        """
        product = require_product(product_id)
        bucket_seconds = require_granularity(granularity)
        start_utc, end_utc = require_utc_range(start, end)
        path = f"/products/{product}/candles"
        params = {
            "granularity": str(bucket_seconds),
            "start": str(unix_seconds(start_utc)),
            "end": str(unix_seconds(end_utc)),
        }
        return self._get_json_array(path, params, product)

    def _get_json_array(self, path: str, params: dict[str, str], product_id: str) -> list[Any]:
        attempts = self.max_retries + 1
        for attempt in range(attempts):
            try:
                response = self._client.get(path, params=params)
            except (httpx.TimeoutException, httpx.TransportError) as exc:
                if attempt >= self.max_retries:
                    raise CoinbaseConnectionError(
                        f"Coinbase candles request for {product_id} failed after "
                        f"{attempts} attempts: {exc}"
                    ) from exc
                self._sleep(self._backoff_delay(attempt))
                continue

            if response.status_code in _RETRYABLE_STATUS or 500 <= response.status_code <= 599:
                if attempt >= self.max_retries:
                    raise CoinbaseStatusError(
                        _status_message(response, product_id, attempts),
                        status_code=response.status_code,
                    )
                self._sleep(self._retry_delay(attempt, response))
                continue

            if response.status_code != 200:
                raise CoinbaseStatusError(
                    _status_message(response, product_id, attempt + 1),
                    status_code=response.status_code,
                )
            return _decode_page(response)
        raise AssertionError("retry loop exited without a result")

    def _retry_delay(self, attempt: int, response: httpx.Response) -> float:
        retry_after = _retry_after_seconds(response)
        if retry_after is None:
            return self._backoff_delay(attempt)
        return min(max(retry_after, 0.0), self.retry_after_cap_seconds)

    def _backoff_delay(self, attempt: int) -> float:
        delay = min(self.backoff_seconds * (2**attempt), self.backoff_cap_seconds)
        jitter = self._rng.uniform(0.0, delay * 0.25)
        return min(delay + jitter, self.backoff_cap_seconds)


def _default_sleep(seconds: float) -> None:
    time.sleep(seconds)


def _decode_page(response: httpx.Response) -> list[Any]:
    """Decode one candle page.

    A JSON array, including ``[]``, is a page. An empty body or JSON ``null``
    is a malformed response: treating it as an empty page would hide a
    transport or server failure as missing market data.
    """
    if not response.content or not response.text.strip():
        raise CoinbasePayloadError("Coinbase returned an empty candle page body.")
    try:
        payload = json.loads(
            response.text,
            parse_float=Decimal,
            parse_constant=_reject_non_finite,
        )
    except json.JSONDecodeError as exc:
        raise CoinbasePayloadError("Coinbase returned invalid JSON for a candle page.") from exc
    if payload is None:
        raise CoinbasePayloadError("Coinbase returned JSON null instead of a candle array.")
    if not isinstance(payload, list):
        raise CoinbasePayloadError("Coinbase candle payload must be a JSON array.")
    return payload


def _reject_non_finite(value: str) -> Any:
    raise CoinbasePayloadError(f"Coinbase returned a non-finite number ({value}).")


def _retry_after_seconds(response: httpx.Response) -> float | None:
    header = response.headers.get("Retry-After")
    if header is None:
        return None
    text = header.strip()
    try:
        return float(text)
    except ValueError:
        pass
    try:
        when = parsedate_to_datetime(text)
    except (TypeError, ValueError, IndexError):
        return None
    if when.tzinfo is None:
        when = when.replace(tzinfo=UTC)
    return (when - datetime.now(UTC)).total_seconds()


def _status_message(response: httpx.Response, product_id: str, attempts: int) -> str:
    body = " ".join(response.text.split())
    if len(body) > 200:
        body = body[:200] + "..."
    detail = body or "empty body"
    noun = "attempt" if attempts == 1 else "attempts"
    return (
        f"Coinbase candles request for {product_id} failed with HTTP "
        f"{response.status_code} after {attempts} {noun}: {detail}"
    )
