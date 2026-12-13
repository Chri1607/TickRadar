"""Errors raised by historical candle ingestion and the live trade feed."""


class IngestionError(Exception):
    """Base error for market-data ingestion."""


class CandleValidationError(IngestionError):
    """A candle record is malformed or inconsistent."""


class HistoricalRangeError(IngestionError):
    """The requested product, granularity, or time range cannot be downloaded."""


class CoinbaseError(IngestionError):
    """A Coinbase HTTP call failed."""


class CoinbaseConnectionError(CoinbaseError):
    """The connection failed after the bounded retries were used."""


class CoinbaseStatusError(CoinbaseError):
    """Coinbase returned an HTTP status that stops the download."""

    def __init__(self, message: str, *, status_code: int, retry_after: float | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.retry_after = retry_after


class CoinbasePayloadError(CoinbaseError):
    """The response body was not a JSON array of candle rows."""


class TradeValidationError(IngestionError):
    """One live WebSocket message could not be accepted."""


class FeedError(IngestionError):
    """Base error for the live Coinbase trade feed."""


class FeedConfigError(FeedError):
    """The collector was configured with values that cannot run."""


class FeedDisconnected(FeedError):
    """The WebSocket closed. The feed may reconnect within its bound."""


class FeedLivenessError(FeedError):
    """No message arrived before the liveness timeout."""


class FeedProtocolError(FeedError):
    """Coinbase rejected the session. The feed does not reconnect."""


class FeedConnectionError(FeedError):
    """The feed stopped because the reconnect bound was exhausted."""
