"""Observation eligibility and the dataset quality summary.

Every output row gets exactly one ``eligibility`` reason. When several
apply, the first one in :data:`ELIGIBILITY_POLICY` wins, so a missing
candle is reported as missing rather than as an incomplete window.

Warm-up and data-quality problems are kept apart on purpose:

* ``warmup`` means the lookback reaches back before the first source candle
  that was loaded. More history would fix it; nothing is wrong with the data.
* ``incomplete_window`` means the lookback lies inside loaded history but
  touches a missing, invalid, or flagged bucket. That is a data-quality
  consequence, and it lasts ``required_history - 1`` buckets after the gap.

Only ``eligible`` rows may be used to fit or score a downstream model.
"""

from __future__ import annotations

import numpy as np
import pandas as pd

from marketwatch.features.compute import trailing
from marketwatch.features.config import FeatureConfig
from marketwatch.features.prepare import SLOT_FLAGGED, SLOT_INVALID, SLOT_MISSING, SLOT_OK

ELIGIBLE = "eligible"
WARMUP = "warmup"
INCOMPLETE_WINDOW = "incomplete_window"
INVALID_VALUE = "invalid_value"
MISSING_COUNTERPART = "missing_counterpart"

ELIGIBILITY_POLICY: dict[str, str] = {
    SLOT_MISSING: "No usable source row for this bucket. No candle was invented.",
    SLOT_INVALID: (
        "A source row exists but failed validation (non-finite, non-positive, "
        "inconsistent OHLC, or disagreeing duplicates)."
    ),
    SLOT_FLAGGED: (
        "The stored candle has an OHLCV or unclassified conflict note, an open quality "
        "note, or a provenance that is not an exchange observation."
    ),
    WARMUP: "The lookback reaches before the first loaded source candle.",
    INCOMPLETE_WINDOW: (
        "The lookback is inside loaded history but contains a missing, invalid, or flagged bucket."
    ),
    INVALID_VALUE: (
        "The window is complete but a feature is undefined, for example a zero "
        "MAD, a zero prior volume median, or a constant window."
    ),
    MISSING_COUNTERPART: (
        "Own features are complete but the other market lacks a complete "
        "aligned window for the cross-asset feature."
    ),
    ELIGIBLE: "Candle usable, every feature finite. May feed a model.",
}


def complete_window(usable: pd.Series, length: int) -> np.ndarray:
    """True where the last ``length`` slots, including the current one, are all usable."""
    counts = trailing(usable.astype("float64"), length).sum()
    return (counts == length).to_numpy()


def assign_eligibility(
    grid: pd.DataFrame,
    features: pd.DataFrame,
    own_columns: list[str],
    config: FeatureConfig,
    *,
    cross_column: str | None = None,
    counterpart_usable: pd.Series | None = None,
) -> pd.Series:
    """Return one eligibility reason per grid row."""
    size = len(grid)
    status = np.full(size, ELIGIBLE, dtype=object)
    history = config.required_history

    if cross_column is not None:
        if counterpart_usable is None:
            raise ValueError("A cross-asset column needs the counterpart's usable mask.")
        cross_ok = np.isfinite(features[cross_column].to_numpy(dtype="float64"))
        counterpart = complete_window(counterpart_usable, config.long_window + 1)
        status[~cross_ok & ~counterpart] = MISSING_COUNTERPART
        status[~cross_ok & counterpart] = INVALID_VALUE

    own_ok = np.isfinite(features[own_columns].to_numpy(dtype="float64")).all(axis=1)
    own_window = complete_window(grid["usable"], history)
    status[~own_ok & own_window] = INVALID_VALUE
    status[~own_ok & ~own_window] = INCOMPLETE_WINDOW

    has_source = grid["has_source"].to_numpy(dtype=bool)
    first_source = int(np.argmax(has_source)) if has_source.any() else size
    warm = np.arange(size) - (history - 1) < first_source
    status[warm] = WARMUP

    slot = grid["slot_status"].to_numpy(dtype=object)
    blocked = slot != SLOT_OK
    status[blocked] = slot[blocked]
    return pd.Series(status, index=grid.index, name="eligibility", dtype=object)


def eligibility_counts(eligibility: pd.Series) -> dict[str, int]:
    """Counts for every reason in policy order, including zeros."""
    observed = eligibility.value_counts()
    return {reason: int(observed.get(reason, 0)) for reason in ELIGIBILITY_POLICY}
