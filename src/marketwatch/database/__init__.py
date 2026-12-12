"""PostgreSQL persistence for validated historical candles.

Milestone 03 stores markets, candles, and ingestion jobs. WebSocket events,
features, scores, and regimes are not stored yet.
"""

from marketwatch.database.persist import StoredIngestionJob, persist_historical_candles

__all__ = ["StoredIngestionJob", "persist_historical_candles"]
