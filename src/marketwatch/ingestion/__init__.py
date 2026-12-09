"""Public market-data ingestion.

Planned responsibility: Coinbase WebSocket and REST clients, reconnect
handling, and parsing of ticker, heartbeat, match, candle, and trade
payloads. The collector will run as its own process.

Milestone 01 does not open network connections.
"""
