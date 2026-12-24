"""Feature configuration and the feature dictionary.

The dictionary is data, not prose: the dataset metadata and the tests read
it, so a feature cannot be added without a definition, a unit, a window,
and a statement of whether the current observation is inside the window.

Windows are counted in grid buckets, not in rows. At the primary 300-second
granularity the short window of 12 buckets is one hour and the long window
of 72 buckets is six hours.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta

from marketwatch.aggregation.engine import bucket_start
from marketwatch.ingestion.candles import (
    require_granularity,
    require_product,
    require_utc,
    require_utc_range,
)
from marketwatch.ingestion.errors import IngestionError

FEATURE_SET_VERSION = "1"
PRIMARY_GRANULARITY = 300
DEFAULT_SHORT_WINDOW = 12
DEFAULT_LONG_WINDOW = 72
CROSS_ASSET_PAIR = frozenset({"BTC-USD", "ETH-USD"})
# 1.4826 * MAD estimates the standard deviation of normally distributed data.
MAD_TO_STD = 1.4826
# Provenance values that may feed a model. ``estimated`` and ``synthetic`` are
# allowed by the database check but are not exchange observations.
TRUSTED_PROVENANCE = frozenset({"backfill", "live", "recovered"})


@dataclass(frozen=True, slots=True)
class FeatureConfig:
    """Window lengths, in buckets of the dataset granularity."""

    short_window: int = DEFAULT_SHORT_WINDOW
    long_window: int = DEFAULT_LONG_WINDOW

    def __post_init__(self) -> None:
        for name in ("short_window", "long_window"):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or value < 2:
                raise ValueError(f"{name} must be a whole number of buckets, at least 2.")
        if self.short_window > self.long_window:
            raise ValueError("short_window cannot be longer than long_window.")

    @property
    def required_history(self) -> int:
        """Grid slots, including the current one, that every feature needs.

        The longest dependency is the robust return z-score: the current
        return plus ``long_window`` earlier returns, and each return needs
        the close before it. That is ``long_window + 2`` slots.
        """
        return self.long_window + 2


@dataclass(frozen=True, slots=True)
class DatasetRequest:
    """Which observations to produce.

    ``[start, end)`` selects output rows by bucket start. ``as_of`` restricts
    candle closing times. It does not reconstruct the database state that
    existed then. Earlier history is loaded from ``load_start`` so rolling
    windows can warm up before ``start``; those warm-up rows are not exported.
    """

    products: tuple[str, ...]
    granularity: int
    start: datetime
    end: datetime
    as_of: datetime

    def __post_init__(self) -> None:
        if not self.products:
            raise ValueError("At least one product is required.")
        if len(set(self.products)) != len(self.products):
            raise ValueError("Products must not repeat.")
        try:
            for product in self.products:
                require_product(product)
            require_granularity(self.granularity)
            start, end = require_utc_range(self.start, self.end)
            require_utc(self.as_of, "as_of")
        except IngestionError as exc:
            raise ValueError(str(exc)) from exc
        for name, value in (("start", start), ("end", end)):
            if bucket_start(value, self.granularity) != value:
                raise ValueError(f"{name} must align to a {self.granularity}-second bucket.")

    @property
    def cross_asset(self) -> bool:
        """Cross-asset features exist only when both markets are requested."""
        return set(self.products) == CROSS_ASSET_PAIR

    @property
    def effective_end(self) -> datetime:
        """``end`` clipped to the first bucket not closed at ``as_of``."""
        return min(self.end, bucket_start(self.as_of, self.granularity))

    def load_start(self, config: FeatureConfig) -> datetime:
        """First bucket read from storage: enough history for every window at ``start``."""
        return self.start - timedelta(seconds=self.granularity * (config.required_history - 1))


@dataclass(frozen=True, slots=True)
class FeatureDefinition:
    """One row of the feature dictionary.

    ``lookback_buckets`` is the span of grid buckets from the oldest bucket
    the feature reads through the current row's bucket. A 12-return
    standard deviation reads 13 closes. A prior-only reference over
    ``n`` buckets spans ``n + 1`` even though the current bucket is not in
    it. ``includes_current`` is false when the current bucket is compared
    against a reference built only from earlier buckets.
    """

    name: str
    family: str
    formula: str
    units: str
    lookback_buckets: int
    includes_current: bool
    interpretation: str

    def to_record(self, granularity: int) -> dict[str, object]:
        """Return the JSON record stored in dataset metadata."""
        return {
            "name": self.name,
            "family": self.family,
            "formula": self.formula,
            "units": self.units,
            "lookback_buckets": self.lookback_buckets,
            "lookback_seconds": self.lookback_buckets * granularity,
            "includes_current_observation": self.includes_current,
            "interpretation": self.interpretation,
        }


def feature_definitions(config: FeatureConfig, *, cross_asset: bool) -> list[FeatureDefinition]:
    """Return the dictionary for this configuration, in output column order."""
    s, n = config.short_window, config.long_window
    items = [
        FeatureDefinition(
            "log_return",
            "price",
            "ln(C_t / C_{t-1})",
            "natural-log return per bucket",
            2,
            True,
            "Close-to-close move. Additive across buckets. Undefined after a missing bucket.",
        ),
        FeatureDefinition(
            "pct_return",
            "price",
            "C_t / C_{t-1} - 1",
            "fraction per bucket (0.01 = 1%)",
            2,
            True,
            "Simple return. Same information as log_return, easier to read.",
        ),
        FeatureDefinition(
            "abs_log_return",
            "price",
            "|ln(C_t / C_{t-1})|",
            "natural-log return per bucket",
            2,
            True,
            "Size of the move regardless of direction.",
        ),
        FeatureDefinition(
            "hl_range",
            "price",
            "H_t - L_t",
            "quote currency (USD)",
            1,
            True,
            "Intrabucket price span. Not comparable across assets with different prices.",
        ),
        FeatureDefinition(
            "log_hl_range",
            "price",
            "ln(H_t / L_t)",
            "natural-log price ratio",
            1,
            True,
            "Normalized intrabucket span. Comparable across assets and price levels.",
        ),
        FeatureDefinition(
            f"close_to_median_{s}",
            "price",
            f"ln(C_t / median(C_{{t-{s - 1}}}..C_t))",
            "natural-log price ratio",
            s,
            True,
            "How far the close sits from its recent rolling median.",
        ),
        FeatureDefinition(
            f"return_std_{s}",
            "volatility",
            f"sample std (ddof=1) of log_return over r_{{t-{s - 1}}}..r_t",
            "natural-log return per bucket",
            s + 1,
            True,
            "Recent dispersion of returns, demeaned within the window.",
        ),
        FeatureDefinition(
            f"realized_vol_{s}",
            "volatility",
            f"sqrt(sum of r_i^2 for i = t-{s - 1}..t)",
            f"natural-log return over {s} buckets, not annualized",
            s + 1,
            True,
            "Realized volatility over the window. Not demeaned, not annualized, "
            "no microstructure correction.",
        ),
        FeatureDefinition(
            f"return_robust_z_{n}",
            "volatility",
            f"(r_t - median(R)) / ({MAD_TO_STD} * MAD(R)), R = r_{{t-{n}}}..r_{{t-1}}",
            "robust standard deviations",
            n + 2,
            False,
            "How unusual the current return is against a historical reference that "
            "excludes it. Large |z| marks an unusually large move.",
        ),
        FeatureDefinition(
            "volume",
            "volume",
            "V_t",
            "base asset units (BTC or ETH)",
            1,
            True,
            "Traded quantity in the bucket as reported by the source candle.",
        ),
        FeatureDefinition(
            f"volume_mean_{s}",
            "volume",
            f"mean(V_{{t-{s - 1}}}..V_t)",
            "base asset units",
            s,
            True,
            "Recent average activity, including the current bucket.",
        ),
        FeatureDefinition(
            f"volume_median_prior_{n}",
            "volume",
            f"median(V_{{t-{n}}}..V_{{t-1}})",
            "base asset units",
            n + 1,
            False,
            "Typical activity before the current bucket. Historical reference only.",
        ),
        FeatureDefinition(
            f"relative_volume_{n}",
            "volume",
            f"V_t / volume_median_prior_{n}",
            "ratio (1.0 = typical)",
            n + 1,
            False,
            "Current volume against the prior median. Undefined when that median is zero.",
        ),
        FeatureDefinition(
            f"log_volume_z_{n}",
            "volume",
            f"(ln(1+V_t) - mean(P)) / std(P), P = ln(1+V_{{t-{n}}})..ln(1+V_{{t-1}})",
            "standard deviations of log volume",
            n + 1,
            False,
            "Volume deviation against the prior window. The log tames the heavy right tail. "
            "Undefined when the prior window is constant.",
        ),
    ]
    if cross_asset:
        items.append(
            FeatureDefinition(
                f"btc_eth_return_corr_{n}",
                "cross_asset",
                f"Pearson corr of BTC-USD and ETH-USD log_return over buckets t-{n - 1}..t",
                "dimensionless, -1 to 1",
                n + 1,
                True,
                "Co-movement of the two markets. Both returns come from the same UTC bucket, "
                "so neither side is available later than the row. Undefined if either "
                "side is missing in the window or has zero variance.",
            )
        )
    return items


def feature_names(config: FeatureConfig, *, cross_asset: bool) -> list[str]:
    """Return the feature column names in output order."""
    return [item.name for item in feature_definitions(config, cross_asset=cross_asset)]
