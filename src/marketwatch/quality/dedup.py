"""Bounded trade-identity memory.

A trade's identity is ``(product_id, trade_id)``. The high-water mark is
not enough: a print the process has not seen can arrive after a newer id.
This map remembers recent prints and drops an identical repeat. A second
payload with the same identity and different price, size, time, or side
is a conflict and is not applied.

The map keeps at most ``capacity`` trades. The oldest identity is
forgotten first. A repeat of a forgotten identity can be accepted again.
That bound is the in-memory raw sample. It is not a database table.
"""

from __future__ import annotations

from collections import OrderedDict
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime

from marketwatch.ingestion.trades import Trade

ACCEPTED = "accepted"
DUPLICATE = "duplicate"
CONFLICT = "conflict"
DEFAULT_CAPACITY = 4096


@dataclass(frozen=True, slots=True)
class _Identity:
    price: object
    size: object
    exchange_time: datetime
    side: str


class TradeDeduper:
    """Remember recent trades so a repeat does not change a candle."""

    def __init__(self, capacity: int = DEFAULT_CAPACITY) -> None:
        if isinstance(capacity, bool) or not isinstance(capacity, int) or capacity < 1:
            raise ValueError("capacity must be a whole number of at least 1.")
        self.capacity = capacity
        self._trades: OrderedDict[tuple[str, int], Trade] = OrderedDict()
        self.received = 0
        self.accepted = 0
        self.duplicates = 0
        self.conflicts = 0
        self.evicted = 0

    def consider(self, trade: Trade) -> str:
        """Classify one trade. Only ``accepted`` should be aggregated."""
        self.received += 1
        key = (trade.product_id, trade.trade_id)
        identity = _identity(trade)
        current = self._trades.get(key)
        if current is None:
            self._trades[key] = trade
            self._trades.move_to_end(key)
            while len(self._trades) > self.capacity:
                self._trades.popitem(last=False)
                self.evicted += 1
            self.accepted += 1
            return ACCEPTED
        self._trades.move_to_end(key)
        if _identity(current) == identity:
            self.duplicates += 1
            return DUPLICATE
        self.conflicts += 1
        return CONFLICT

    def get(self, product_id: str, trade_id: int) -> Trade | None:
        """Return one remembered trade, or None when it was never stored or was evicted."""
        return self._trades.get((product_id, trade_id))

    def trades_in(self, product_id: str, start: datetime, end: datetime) -> tuple[Trade, ...]:
        """Return remembered prints in ``[start, end)``, oldest identity first."""
        selected = [
            trade
            for (product, _trade_id), trade in self._trades.items()
            if product == product_id and start <= trade.exchange_time < end
        ]
        return tuple(sorted(selected, key=lambda trade: (trade.exchange_time, trade.trade_id)))

    def __iter__(self) -> Iterator[Trade]:
        return iter(self._trades.values())


def _identity(trade: Trade) -> _Identity:
    return _Identity(trade.price, trade.size, trade.exchange_time, trade.side)
