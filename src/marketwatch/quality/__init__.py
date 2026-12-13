"""Data quality, deduplication, and bounded recovery.

Deduplication state stays in memory. PostgreSQL stores reconciled candles
and quality notes. Raw trades are not a table in this milestone.
"""

from marketwatch.quality.dedup import TradeDeduper
from marketwatch.quality.gaps import GapTracker
from marketwatch.quality.pipeline import watch_quality
from marketwatch.quality.report import QualityReport

__all__ = ["GapTracker", "QualityReport", "TradeDeduper", "watch_quality"]
