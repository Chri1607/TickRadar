"""Trade-id holes, empty minutes, and partial observation windows.

A forward jump in ``trade_id`` is a suspected hole. It is not confirmed
until a heartbeat's ``last_trade_id`` has reached the missing id, or the
socket dropped before that id arrived. A sequence-number jump is not a
trade gap: Coinbase shares that counter with order-book messages.

A minute with no trades, watched from its start through its end, and
with no confirmed hole, is empty. It is not missing data. A partial
candle is an observation limit, not proof that the market was quiet.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta

from marketwatch.aggregation.engine import CandleObservation, bucket_start
from marketwatch.ingestion.trades import Heartbeat, Trade

SUSPECTED = "suspected"
CONFIRMED = "confirmed"
RESOLVED = "resolved"
UNRESOLVED = "unresolved"
EMPTY = "empty"
PARTIAL = "partial"
COMPLETE = "complete"
INCOMPLETE = "incomplete"
INTERRUPTED = "interrupted"
MISSING = "missing"
CONFLICT = "conflict"
DEFAULT_MAX_RANGES = 32


@dataclass
class TradeGap:
    """Inclusive range of trade ids this process did not accept.

    ``start_id`` and ``end_id`` are the ids still missing when the status
    is open. ``origin_start_id`` and ``origin_end_id`` keep the range as
    it was first detected, including after a split. A recovered id is its
    own resolved row and does not clear the rest of the origin.
    """

    product_id: str
    start_id: int
    end_id: int
    status: str
    before_time: datetime | None = None
    after_time: datetime | None = None
    detail: str = ""
    origin_start_id: int | None = None
    origin_end_id: int | None = None

    def __post_init__(self) -> None:
        if self.origin_start_id is None:
            self.origin_start_id = self.start_id
        if self.origin_end_id is None:
            self.origin_end_id = self.end_id

    @property
    def missing_count(self) -> int:
        return self.end_id - self.start_id + 1


@dataclass
class CoverageWindow:
    """One subscribed stretch. ``ended`` is None while the socket is up."""

    started: datetime
    ended: datetime | None = None


@dataclass
class IntervalRecord:
    """How one candle bucket should be read."""

    product_id: str
    granularity: int
    bucket: datetime
    kind: str
    detail: str = ""


@dataclass
class GapTracker:
    """In-memory gap and coverage notes for one bounded run."""

    max_ranges: int = DEFAULT_MAX_RANGES
    gaps: list[TradeGap] = field(default_factory=list)
    windows: list[CoverageWindow] = field(default_factory=list)
    interruptions: int = 0
    overflow: int = 0
    _high: dict[str, int] = field(default_factory=dict)
    _last_time: dict[str, datetime] = field(default_factory=dict)
    _announced: dict[str, int] = field(default_factory=dict)
    _baseline: dict[str, int] = field(default_factory=dict)
    _interrupt_generation: int = 0
    _seen_generation: dict[str, int] = field(default_factory=dict)
    _noted_reconnect: int = 0
    _window: CoverageWindow | None = None
    newly_confirmed: list[TradeGap] = field(default_factory=list)

    def note_subscription(self, subscribed_at: datetime) -> None:
        """Open a coverage window when a new subscription is confirmed."""
        if self._window is not None and self._window.ended is None:
            return
        self._window = CoverageWindow(subscribed_at)
        self.windows.append(self._window)

    def note_interruption(self, at: datetime, *, generation: int | None = None) -> None:
        """Record a socket drop. Each product keeps its own reconnect arm.

        ``at`` is when that session ended, not when the next trade happens
        to be processed. ``generation`` is the feed reconnect count. The
        same count is ignored, so a heartbeat and the following trade do
        not record two drops.
        """
        if generation is not None:
            if generation <= self._noted_reconnect:
                return
            self._noted_reconnect = generation
        self.interruptions += 1
        self._interrupt_generation += 1
        if self._window is not None and self._window.ended is None:
            self._window.ended = at

    def close(self, at: datetime) -> None:
        """End the open coverage window at the observation cutoff."""
        if self._window is not None and self._window.ended is None:
            self._window.ended = at

    def observe_trade(self, trade: Trade) -> None:
        """Update the high-water mark and any hole this trade reveals or fills."""
        product = trade.product_id
        previous = self._high.get(product)
        armed = self._is_armed(product)
        if previous is not None and trade.trade_id > previous + 1:
            self._ensure_gap(
                product,
                previous + 1,
                trade.trade_id - 1,
                CONFIRMED if armed else SUSPECTED,
                before=self._last_time.get(product),
                after=trade.exchange_time,
                detail="trade id jumped forward",
            )
            self._disarm(product)
        elif previous is not None and trade.trade_id <= previous:
            self._account(product, trade.trade_id, "a later print filled the id")
        else:
            self._disarm(product)
        if previous is None or trade.trade_id > previous:
            self._high[product] = trade.trade_id
            self._last_time[product] = trade.exchange_time

    def observe_heartbeat(self, beat: Heartbeat) -> None:
        """Confirm holes the exchange has assigned, including a trailing hole.

        A heartbeat proves those ids exist. It does not prove the prints
        are permanently lost. Confirmation leaves the range recoverable.
        The first heartbeat before any trade is only a baseline: ids at or
        below it may predate this subscription and are not a gap.
        """
        product = beat.product_id
        announced = beat.last_trade_id
        self._raise_announced(product, announced)
        known = self._high.get(product)
        if known is None:
            baseline = self._baseline.get(product)
            if baseline is None:
                self._baseline[product] = announced
            elif announced > baseline:
                self._ensure_gap(
                    product,
                    baseline + 1,
                    announced,
                    SUSPECTED,
                    before=None,
                    after=None,
                    detail="heartbeat last_trade_id advanced before any trade frame",
                )
                self._baseline[product] = announced
        elif announced > known:
            self._ensure_gap(
                product,
                known + 1,
                announced,
                SUSPECTED,
                before=self._last_time.get(product),
                after=None,
                detail="heartbeat last_trade_id passed the last seen trade",
            )
        self._confirm_through(product, announced)

    def announced_id(self, product_id: str) -> int | None:
        """Highest ``last_trade_id`` a heartbeat reported for this product."""
        return self._announced.get(product_id)

    def confirmed_ids(self, product_id: str) -> set[int]:
        """Return confirmed missing ids. Large ranges stay as ranges in ``gaps``."""
        found: set[int] = set()
        for gap in self.gaps:
            if gap.product_id != product_id or gap.status != CONFIRMED:
                continue
            if gap.missing_count > 10_000:
                continue
            found.update(range(gap.start_id, gap.end_id + 1))
        return found

    def mark(self, product_id: str, trade_id: int, status: str, detail: str = "") -> None:
        """Account for one recovered id. The rest of the range stays open."""
        if status != RESOLVED:
            return
        self._account(product_id, trade_id, detail or "recovered id")

    def covers(self, start: datetime, end: datetime) -> bool:
        """True when one subscribed window contains the whole half-open bucket."""
        return any(
            window.started <= start and window.ended is not None and window.ended >= end
            for window in self.windows
        )

    def _is_armed(self, product_id: str) -> bool:
        return self._seen_generation.get(product_id, 0) < self._interrupt_generation

    def _disarm(self, product_id: str) -> None:
        self._seen_generation[product_id] = self._interrupt_generation

    def _raise_announced(self, product_id: str, trade_id: int) -> None:
        current = self._announced.get(product_id)
        if current is None or trade_id > current:
            self._announced[product_id] = trade_id

    def _confirm_through(self, product_id: str, announced: int) -> None:
        for gap in self.gaps:
            if gap.product_id != product_id or gap.status != SUSPECTED:
                continue
            if announced < gap.end_id:
                continue
            gap.status = CONFIRMED
            if not gap.detail:
                gap.detail = "heartbeat last_trade_id passed the missing ids"
            self.newly_confirmed.append(gap)

    def _remember(self, gap: TradeGap) -> None:
        self._cap(gap, self.gaps)
        self.gaps.append(gap)
        if gap.status == CONFIRMED:
            self.newly_confirmed.append(gap)

    def _cap(self, gap: TradeGap, existing: list[TradeGap]) -> None:
        if gap.status not in {SUSPECTED, CONFIRMED}:
            return
        active = sum(1 for item in existing if item.status in {SUSPECTED, CONFIRMED})
        if active < self.max_ranges:
            return
        self.overflow += 1
        gap.status = UNRESOLVED
        gap.detail = "gap tracking bound reached; the range was not followed individually"

    def _ensure_gap(
        self,
        product_id: str,
        start_id: int,
        end_id: int,
        status: str,
        *,
        before: datetime | None,
        after: datetime | None,
        detail: str,
    ) -> None:
        if start_id > end_id:
            return
        for gap in self.gaps:
            if gap.product_id != product_id or gap.status not in {SUSPECTED, CONFIRMED}:
                continue
            if gap.start_id <= start_id and gap.end_id >= end_id:
                return
            if start_id <= gap.end_id + 1 and end_id >= gap.start_id - 1:
                grew = start_id < gap.start_id or end_id > gap.end_id
                gap.start_id = min(gap.start_id, start_id)
                gap.end_id = max(gap.end_id, end_id)
                gap.origin_start_id = min(gap.origin_start_id or gap.start_id, gap.start_id)
                gap.origin_end_id = max(gap.origin_end_id or gap.end_id, gap.end_id)
                if before is not None and gap.before_time is None:
                    gap.before_time = before
                if after is not None:
                    gap.after_time = after
                if status == CONFIRMED and gap.status == SUSPECTED:
                    gap.status = CONFIRMED
                    self.newly_confirmed.append(gap)
                elif grew and gap.status == CONFIRMED:
                    self.newly_confirmed.append(gap)
                return
        self._remember(
            TradeGap(
                product_id=product_id,
                start_id=start_id,
                end_id=end_id,
                status=status,
                before_time=before,
                after_time=after,
                detail=detail,
            )
        )

    def _account(self, product_id: str, trade_id: int, detail: str) -> None:
        updated: list[TradeGap] = []
        for gap in self.gaps:
            if (
                gap.product_id != product_id
                or gap.status not in {SUSPECTED, CONFIRMED}
                or trade_id < gap.start_id
                or trade_id > gap.end_id
            ):
                updated.append(gap)
                continue
            origin_start = gap.origin_start_id if gap.origin_start_id is not None else gap.start_id
            origin_end = gap.origin_end_id if gap.origin_end_id is not None else gap.end_id
            updated.append(
                TradeGap(
                    product_id=product_id,
                    start_id=trade_id,
                    end_id=trade_id,
                    status=RESOLVED,
                    before_time=gap.before_time,
                    after_time=gap.after_time,
                    detail=detail,
                    origin_start_id=origin_start,
                    origin_end_id=origin_end,
                )
            )
            if gap.start_id < trade_id:
                left = self._piece(gap, gap.start_id, trade_id - 1)
                self._cap(left, updated)
                updated.append(left)
            if trade_id < gap.end_id:
                right = self._piece(gap, trade_id + 1, gap.end_id)
                self._cap(right, updated)
                updated.append(right)
        self.gaps = updated

    def _piece(self, gap: TradeGap, start_id: int, end_id: int) -> TradeGap:
        return TradeGap(
            product_id=gap.product_id,
            start_id=start_id,
            end_id=end_id,
            status=gap.status,
            before_time=gap.before_time,
            after_time=gap.after_time,
            detail=gap.detail,
            origin_start_id=gap.origin_start_id,
            origin_end_id=gap.origin_end_id,
        )


def classify_intervals(
    tracker: GapTracker,
    observations: list[CandleObservation],
    products: tuple[str, ...],
    granularities: tuple[int, ...],
    *,
    start: datetime,
    end: datetime,
) -> list[IntervalRecord]:
    """Label every bucket from ``start`` until ``end``.

    ``end`` is the observation cutoff. A bucket whose end is after the
    cutoff is still open and is not classified.
    """
    by_key = {
        (item.candle.product_id, item.candle.granularity, item.candle.timestamp): item
        for item in observations
    }
    records: list[IntervalRecord] = []
    for product_id in products:
        for granularity in granularities:
            bucket = bucket_start(start, granularity)
            last = bucket_start(end - timedelta(microseconds=1), granularity)
            while bucket <= last and bucket + timedelta(seconds=granularity) <= end:
                records.append(_one_interval(tracker, by_key, product_id, granularity, bucket))
                bucket += timedelta(seconds=granularity)
    return records


def _one_interval(
    tracker: GapTracker,
    by_key: dict[tuple[str, int, datetime], CandleObservation],
    product_id: str,
    granularity: int,
    bucket: datetime,
) -> IntervalRecord:
    observation = by_key.get((product_id, granularity, bucket))
    gapped = _gap_overlaps(tracker, product_id, bucket, bucket + timedelta(seconds=granularity))
    full = tracker.covers(bucket, bucket + timedelta(seconds=granularity))
    if observation is None:
        if full and not gapped:
            return IntervalRecord(product_id, granularity, bucket, EMPTY, "no trades while covered")
        if gapped:
            return IntervalRecord(
                product_id, granularity, bucket, MISSING, "confirmed trade-id hole"
            )
        if _interrupted_span(tracker, bucket, bucket + timedelta(seconds=granularity)):
            return IntervalRecord(
                product_id, granularity, bucket, INTERRUPTED, "socket down during the bucket"
            )
        return IntervalRecord(
            product_id, granularity, bucket, PARTIAL, "not watched for the whole bucket"
        )
    if observation.status == "partial" or gapped:
        kind = INCOMPLETE if gapped else PARTIAL
        detail = (
            "trade-id hole inside the observation" if gapped else "observation window was partial"
        )
        return IntervalRecord(product_id, granularity, bucket, kind, detail)
    return IntervalRecord(
        product_id, granularity, bucket, COMPLETE, "covered with no confirmed hole"
    )


def _gap_overlaps(tracker: GapTracker, product_id: str, start: datetime, end: datetime) -> bool:
    """True when an open hole can touch the bucket.

    Suspected and unresolved holes block a complete classification.
    Confirmation means the id was assigned and not seen. It does not mean
    the print is gone forever, and it does not make the candle verified.
    A hole with no timestamps overlaps every bucket: the missing print's
    minute is not known.
    """
    open_hole = {SUSPECTED, CONFIRMED, UNRESOLVED}
    for gap in tracker.gaps:
        if gap.product_id != product_id or gap.status not in open_hole:
            continue
        if gap.before_time is None and gap.after_time is None:
            return True
        if gap.after_time is None:
            if gap.before_time is None or gap.before_time < end:
                return True
            continue
        if gap.before_time is None:
            if gap.after_time >= start:
                return True
            continue
        if gap.before_time < end and gap.after_time >= start:
            return True
    return False


def _interrupted_span(tracker: GapTracker, start: datetime, end: datetime) -> bool:
    """True when a coverage window ended inside the bucket and another began later."""
    if tracker.interruptions < 1:
        return False
    ended = [window.ended for window in tracker.windows if window.ended is not None]
    return any(start <= moment < end for moment in ended)
