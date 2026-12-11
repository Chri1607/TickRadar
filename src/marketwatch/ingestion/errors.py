"""Errors raised by historical candle ingestion."""


class IngestionError(Exception):
    """Base error for historical market-data ingestion."""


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

    def __init__(self, message: str, *, status_code: int) -> None:
        super().__init__(message)
        self.status_code = status_code


class CoinbasePayloadError(CoinbaseError):
    """The response body was not a JSON array of candle rows."""
