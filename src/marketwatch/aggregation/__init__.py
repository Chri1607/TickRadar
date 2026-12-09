"""Candle aggregation.

Planned responsibility: build canonical 1-minute and 5-minute OHLCV bars
from validated trade events, and record missing intervals instead of
filling them silently.

Milestone 01 does not aggregate market data.
"""
