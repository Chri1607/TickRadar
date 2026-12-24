"""Causal feature computation on a prepared bucket grid.

Every function here reads a regular grid indexed by bucket start, where an
unusable slot holds NaN. Three rules make the output causal:

1. Windows are trailing: ``rolling(window)`` ends at the current row and is
   never centered. ``shift(1)`` builds a reference from earlier rows only.
2. ``min_periods`` equals the window, so a window that touches a missing or
   unusable slot yields NaN instead of a value computed over a bridged gap.
3. Nothing is filled. A return after a missing bucket is NaN because
   ``shift(1)`` points at the missing slot, not at the last candle seen.

A row at bucket start ``t`` therefore depends only on candles with bucket
start ``<= t``. Their theoretical close time is at or before
``available_at = t + granularity``. That timestamp does not record actual
receipt or recovery time when a historical dataset is reconstructed.

Divisions go through :func:`safe_ratio`: a zero, negative, or non-finite
denominator gives NaN, never an infinity.
"""

from __future__ import annotations

import numpy as np
import pandas as pd
from pandas.api.typing import Rolling

from marketwatch.features.config import MAD_TO_STD, FeatureConfig


def trailing(series: pd.Series, window: int) -> Rolling:
    """A right-aligned window that requires every slot to hold a value."""
    return series.rolling(window=window, min_periods=window, center=False)


def safe_ratio(numerator: pd.Series, denominator: pd.Series) -> pd.Series:
    """``numerator / denominator`` where the denominator is finite and positive, else NaN."""
    good = np.isfinite(denominator) & (denominator > 0)
    return numerator.where(good) / denominator.where(good)


def log_returns(close: pd.Series) -> pd.Series:
    """``ln(C_t / C_{t-1})`` on the grid. NaN when either close is missing."""
    return np.log(safe_ratio(close, close.shift(1)))


def rolling_mad(series: pd.Series, window: int) -> pd.Series:
    """Median absolute deviation from the window median."""

    def mad(values: np.ndarray) -> float:
        return float(np.median(np.abs(values - np.median(values))))

    return trailing(series, window).apply(mad, raw=True)


def robust_z_prior(series: pd.Series, window: int) -> pd.Series:
    """Robust z-score of the current value against the previous ``window`` values.

    The reference excludes the current value, so a single extreme bucket
    cannot shrink its own score. A zero MAD gives NaN.
    """
    prior = series.shift(1)
    center = trailing(prior, window).median()
    scale = MAD_TO_STD * rolling_mad(prior, window)
    return safe_ratio(series - center, scale)


def compute_asset_features(grid: pd.DataFrame, config: FeatureConfig) -> pd.DataFrame:
    """Per-asset price, volatility, and volume features, in dictionary order."""
    s, n = config.short_window, config.long_window
    close, high, low, volume = grid["close"], grid["high"], grid["low"], grid["volume"]

    r = log_returns(close)
    out = pd.DataFrame(index=grid.index)
    out["log_return"] = r
    out["pct_return"] = safe_ratio(close, close.shift(1)) - 1.0
    out["abs_log_return"] = r.abs()
    out["hl_range"] = high - low
    out["log_hl_range"] = np.log(safe_ratio(high, low))
    out[f"close_to_median_{s}"] = np.log(safe_ratio(close, trailing(close, s).median()))

    out[f"return_std_{s}"] = trailing(r, s).std(ddof=1)
    out[f"realized_vol_{s}"] = np.sqrt(trailing(r * r, s).sum())
    out[f"return_robust_z_{n}"] = robust_z_prior(r, n)

    out["volume"] = volume
    out[f"volume_mean_{s}"] = trailing(volume, s).mean()
    prior_median = trailing(volume.shift(1), n).median()
    out[f"volume_median_prior_{n}"] = prior_median
    out[f"relative_volume_{n}"] = safe_ratio(volume, prior_median)
    log_volume = np.log1p(volume)
    prior_log = log_volume.shift(1)
    out[f"log_volume_z_{n}"] = safe_ratio(
        log_volume - trailing(prior_log, n).mean(),
        trailing(prior_log, n).std(ddof=1),
    )
    return out


def cross_asset_correlation(
    first_returns: pd.Series, second_returns: pd.Series, config: FeatureConfig
) -> pd.Series:
    """Rolling Pearson correlation of two return series on the same bucket grid.

    Alignment is by exact bucket start. A bucket missing on either side is
    NaN for both, so the window cannot pair returns from different times and
    cannot reach forward to the other market's next candle. A window with
    zero variance on either side gives NaN.
    """
    if not first_returns.index.equals(second_returns.index):
        raise ValueError("Cross-asset series must share the same bucket grid.")
    n = config.long_window
    both = first_returns.notna() & second_returns.notna()
    x = first_returns.where(both)
    y = second_returns.where(both)
    covariance = trailing(x, n).cov(y, ddof=1)
    scale = trailing(x, n).std(ddof=1) * trailing(y, n).std(ddof=1)
    return safe_ratio(covariance, scale).clip(lower=-1.0, upper=1.0)


def replace_non_finite(frame: pd.DataFrame) -> dict[str, int]:
    """Turn any remaining ``inf`` into NaN in place and count the replacements."""
    replaced: dict[str, int] = {}
    for column in frame.columns:
        values = frame[column].to_numpy(dtype="float64")
        bad = np.isinf(values)
        if bad.any():
            replaced[column] = int(bad.sum())
            frame[column] = frame[column].where(~bad)
    return replaced
