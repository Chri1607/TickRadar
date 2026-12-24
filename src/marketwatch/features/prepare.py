"""Turn stored candles into one regular UTC grid per product.

The grid has one slot per bucket in ``[load_start, end)``. A slot holds a
candle only when a valid, available, trusted source row exists for it.
Every other slot keeps NaN prices and a ``slot_status`` that says why.
Nothing is interpolated, forward-filled, or backward-filled, so a rolling
window that reaches a missing slot sees the gap instead of a bridged series.

Slot status, strongest first:

``invalid_candle``
    A source row exists but cannot be used: non-finite or non-positive
    prices, negative volume, inconsistent OHLC, or two rows for the same
    bucket that disagree.
``quality_flagged``
    The candle is valid but disputed: an OHLCV or unclassified conflict
    note, an open quality note (unresolved, confirmed, suspected, partial),
    or a provenance that is not an exchange observation.
``missing_candle``
    No source row. A quality note, such as ``empty`` or ``unresolved``, is
    shown when one exists.
``ok``
    Usable as a feature input.

Rows whose timestamp is not on the bucket grid, lies outside the loaded
range, or whose bucket had not closed at ``as_of`` are dropped and counted.
The close-time filter is not a historical database snapshot: the accepted
rows and quality notes come from the state currently stored in PostgreSQL.
"""

from __future__ import annotations

import hashlib
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from datetime import datetime

import numpy as np
import pandas as pd

from marketwatch.features.config import TRUSTED_PROVENANCE

SLOT_OK = "ok"
SLOT_MISSING = "missing_candle"
SLOT_INVALID = "invalid_candle"
SLOT_FLAGGED = "quality_flagged"

OHLCV = ("open", "high", "low", "close", "volume")
SOURCE_COLUMNS = ("product_id", "bucket_start", *OHLCV, "provenance")
# Notes that make a stored candle untrustworthy. ``empty`` and ``resolved``
# are informational, and a provenance-only conflict has identical OHLCV.
OPEN_NOTE_STATUSES = frozenset({"unresolved", "confirmed", "suspected", "partial"})
_EPOCH = pd.Timestamp("1970-01-01", tz="UTC")


@dataclass(frozen=True, slots=True)
class CandleNote:
    """A candle-bucket quality note from ``quality_gaps``."""

    product_id: str
    bucket_start: datetime
    status: str
    conflict_kind: str | None = None

    @property
    def label(self) -> str:
        """Short text for the ``quality_note`` column, such as ``conflict:ohlcv``."""
        if self.status == "conflict":
            return f"conflict:{self.conflict_kind or 'unclassified'}"
        return self.status

    @property
    def blocks_candle(self) -> bool:
        """True when a stored candle with this note must not feed a feature."""
        if self.status == "conflict":
            return self.conflict_kind != "provenance"
        return self.status in OPEN_NOTE_STATUSES


@dataclass(slots=True)
class PrepareCounts:
    """What happened to the source rows of one product.

    ``slot_status`` covers the whole loaded grid, including the warm-up
    preload before ``start``. A preload slot before the first stored candle
    counts as missing there but becomes ``warmup`` in the output rows.
    """

    received: int = 0
    misaligned: int = 0
    out_of_range: int = 0
    not_closed_at_as_of: int = 0
    duplicate_identical: int = 0
    duplicate_conflict_slots: int = 0
    invalid_values: int = 0
    untrusted_provenance: int = 0
    blocked_by_note: int = 0
    slot_status: dict[str, int] = field(default_factory=dict)

    def to_record(self) -> dict[str, object]:
        return {
            "received": self.received,
            "misaligned": self.misaligned,
            "out_of_range": self.out_of_range,
            "not_closed_at_as_of": self.not_closed_at_as_of,
            "duplicate_identical": self.duplicate_identical,
            "duplicate_conflict_slots": self.duplicate_conflict_slots,
            "invalid_values": self.invalid_values,
            "untrusted_provenance": self.untrusted_provenance,
            "blocked_by_note": self.blocked_by_note,
            "loaded_grid_slots": dict(sorted(self.slot_status.items())),
        }


def candles_frame(rows: Iterable[dict[str, object]]) -> pd.DataFrame:
    """Build the raw source frame. Prices become float64 at this boundary."""
    frame = pd.DataFrame(list(rows), columns=list(SOURCE_COLUMNS))
    frame["bucket_start"] = pd.to_datetime(frame["bucket_start"], utc=True)
    for column in OHLCV:
        frame[column] = pd.to_numeric(frame[column], errors="coerce").astype("float64")
    frame["provenance"] = frame["provenance"].astype(object)
    frame["product_id"] = frame["product_id"].astype(object)
    return frame


def bucket_grid(load_start: datetime, end: datetime, granularity: int) -> pd.DatetimeIndex:
    """Every bucket start in ``[load_start, end)``. Empty when ``end <= load_start``."""
    return pd.date_range(
        start=pd.Timestamp(load_start),
        end=pd.Timestamp(end),
        freq=pd.Timedelta(seconds=granularity),
        inclusive="left",
        name="bucket_start",
    )


def prepare_product(
    source: pd.DataFrame,
    notes: Sequence[CandleNote],
    *,
    product_id: str,
    granularity: int,
    load_start: datetime,
    end: datetime,
    as_of: datetime,
) -> tuple[pd.DataFrame, PrepareCounts]:
    """Return the grid for one product and the counts that explain it."""
    counts = PrepareCounts()
    rows = source.loc[source["product_id"] == product_id].copy()
    counts.received = len(rows)
    if rows["bucket_start"].dt.tz is None:
        raise ValueError("bucket_start must be timezone-aware UTC.")

    offset = (rows["bucket_start"] - _EPOCH) // pd.Timedelta(seconds=1)
    aligned = (offset % granularity == 0) & (
        rows["bucket_start"] == _EPOCH + pd.to_timedelta(offset, unit="s")
    )
    counts.misaligned = int((~aligned).sum())
    rows = rows.loc[aligned]

    in_range = (rows["bucket_start"] >= pd.Timestamp(load_start)) & (
        rows["bucket_start"] < pd.Timestamp(end)
    )
    counts.out_of_range = int((~in_range).sum())
    rows = rows.loc[in_range]

    # A candle's theoretical close time provides the request's time filter.
    closed = rows["bucket_start"] + pd.Timedelta(seconds=granularity) <= pd.Timestamp(as_of)
    counts.not_closed_at_as_of = int((~closed).sum())
    rows = rows.loc[closed]

    rows, conflicting = _collapse_duplicates(rows, counts)
    rows = rows.set_index("bucket_start")

    valid = _valid_values(rows)
    counts.invalid_values = int((~valid).sum())
    trusted = rows["provenance"].isin(TRUSTED_PROVENANCE)
    counts.untrusted_provenance = int((valid & ~trusted).sum())

    grid = pd.DataFrame(index=bucket_grid(load_start, end, granularity))
    grid = grid.join(rows[list(OHLCV) + ["provenance"]], how="left")
    note_labels, blocked = _note_maps(notes, product_id)
    grid["quality_note"] = [note_labels.get(ts) for ts in grid.index]
    grid["quality_note"] = grid["quality_note"].astype(object)

    status = pd.Series(SLOT_MISSING, index=grid.index, dtype=object)
    present = grid.index.isin(rows.index)
    status[present] = SLOT_OK
    blocked_mask = present & np.array([ts in blocked for ts in grid.index], dtype=bool)
    counts.blocked_by_note = int(blocked_mask.sum())
    status[blocked_mask] = SLOT_FLAGGED
    untrusted = grid.index.isin(rows.index[~trusted])
    status[present & untrusted] = SLOT_FLAGGED
    invalid = grid.index.isin(rows.index[~valid]) | grid.index.isin(conflicting)
    status[invalid] = SLOT_INVALID
    grid["slot_status"] = status
    grid["has_source"] = present | grid.index.isin(conflicting)
    grid["usable"] = status == SLOT_OK
    grid.loc[~grid["usable"], list(OHLCV)] = np.nan
    counts.slot_status = {
        str(key): int(value) for key, value in grid["slot_status"].value_counts().items()
    }
    return grid, counts


def source_fingerprint(source: pd.DataFrame, notes: Sequence[CandleNote]) -> str:
    """SHA-256 of the source rows and notes in a canonical order.

    Two datasets built from the same stored candles and notes share this
    value, regardless of row order or of when the dataset was built.
    """
    candle_lines = []
    for row in source.itertuples(index=False):
        values = ",".join(repr(float(getattr(row, name))) for name in OHLCV)
        candle_lines.append(
            f"candle|{row.product_id}|{row.bucket_start.isoformat()}|{values}|{row.provenance}"
        )
    note_lines = [
        f"note|{note.product_id}|{pd.Timestamp(note.bucket_start).isoformat()}|{note.label}"
        for note in notes
    ]
    lines = sorted(candle_lines) + sorted(note_lines)
    return hashlib.sha256("\n".join(lines).encode("utf-8")).hexdigest()


def _collapse_duplicates(
    rows: pd.DataFrame, counts: PrepareCounts
) -> tuple[pd.DataFrame, pd.DatetimeIndex]:
    """Keep one copy of identical repeats. Disagreeing repeats void the slot."""
    duplicated = rows["bucket_start"].duplicated(keep=False)
    if not duplicated.any():
        return rows, pd.DatetimeIndex([], tz="UTC")
    conflicting = []
    for bucket, group in rows.loc[duplicated].groupby("bucket_start"):
        distinct = group[list(OHLCV) + ["provenance"]].drop_duplicates()
        if len(distinct) == 1:
            counts.duplicate_identical += len(group) - 1
        else:
            conflicting.append(bucket)
    counts.duplicate_conflict_slots = len(conflicting)
    kept = rows.loc[~rows["bucket_start"].isin(conflicting)]
    kept = kept.drop_duplicates(subset="bucket_start", keep="first")
    return kept, pd.DatetimeIndex(conflicting, tz="UTC")


def _valid_values(rows: pd.DataFrame) -> pd.Series:
    values = rows[list(OHLCV)]
    finite = np.isfinite(values.to_numpy(dtype="float64")).all(axis=1)
    positive = (rows[["open", "high", "low", "close"]] > 0).all(axis=1)
    volume_ok = rows["volume"] >= 0
    ordered = (
        (rows["low"] <= rows["open"])
        & (rows["low"] <= rows["close"])
        & (rows["high"] >= rows["open"])
        & (rows["high"] >= rows["close"])
    )
    return pd.Series(finite, index=rows.index) & positive & volume_ok & ordered


def _note_maps(
    notes: Sequence[CandleNote], product_id: str
) -> tuple[dict[pd.Timestamp, str], set[pd.Timestamp]]:
    labels: dict[pd.Timestamp, list[str]] = {}
    blocked: set[pd.Timestamp] = set()
    for note in notes:
        if note.product_id != product_id:
            continue
        key = pd.Timestamp(note.bucket_start).tz_convert("UTC")
        labels.setdefault(key, []).append(note.label)
        if note.blocks_candle:
            blocked.add(key)
    return {key: ";".join(sorted(set(value))) for key, value in labels.items()}, blocked
