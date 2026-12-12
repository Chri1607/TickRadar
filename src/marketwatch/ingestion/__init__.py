"""Public market-data ingestion.

Historical Coinbase Exchange REST candles and the live WebSocket trade
feed both live here. The live feed does not build candles and does not
write PostgreSQL.
"""

from marketwatch.ingestion.candles import Candle
from marketwatch.ingestion.client import CoinbaseRestClient
from marketwatch.ingestion.history import HistoricalCandles, fetch_historical_candles
from marketwatch.ingestion.snapshots import save_snapshot
from marketwatch.ingestion.trades import Trade

__all__ = [
    "Candle",
    "CoinbaseRestClient",
    "HistoricalCandles",
    "Trade",
    "fetch_historical_candles",
    "save_snapshot",
]
