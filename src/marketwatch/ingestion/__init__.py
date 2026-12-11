"""Public market-data ingestion.

Milestone 02 implements historical Coinbase Exchange REST candles for
BTC-USD and ETH-USD. WebSocket collection, reconnect handling, and trade
parsing are not implemented.
"""

from marketwatch.ingestion.candles import Candle
from marketwatch.ingestion.client import CoinbaseRestClient
from marketwatch.ingestion.history import HistoricalCandles, fetch_historical_candles
from marketwatch.ingestion.snapshots import save_snapshot

__all__ = [
    "Candle",
    "CoinbaseRestClient",
    "HistoricalCandles",
    "fetch_historical_candles",
    "save_snapshot",
]
