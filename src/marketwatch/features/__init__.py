"""Retrospective causal market-feature engineering.

PostgreSQL candles -> regular bucket grid (``prepare``) -> trailing-window
features (``compute``) -> eligibility (``validate``) -> CSV dataset with
metadata (``dataset``). ``loader`` is the only module that reads the
database, so the computation can be tested on small in-memory frames.
``marketwatch-features`` runs the whole flow using the current stored state;
``available_at`` is a theoretical close, not an observed receipt time.

No model is fitted here, and no statistic is fitted on the whole dataset.
"""

from marketwatch.features.config import (
    FEATURE_SET_VERSION,
    DatasetRequest,
    FeatureConfig,
    feature_definitions,
    feature_names,
)
from marketwatch.features.dataset import (
    FeatureDataset,
    SourceData,
    build_feature_dataset,
    write_dataset,
)
from marketwatch.features.prepare import CandleNote, candles_frame

__all__ = [
    "FEATURE_SET_VERSION",
    "CandleNote",
    "DatasetRequest",
    "FeatureConfig",
    "FeatureDataset",
    "SourceData",
    "build_feature_dataset",
    "candles_frame",
    "feature_definitions",
    "feature_names",
    "write_dataset",
]
