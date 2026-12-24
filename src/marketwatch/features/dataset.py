"""Build, describe, and write one feature dataset.

The flow is storage-independent: :func:`build_feature_dataset` takes a
:class:`SourceData` (raw candle rows and quality notes) and returns the
dataset. :mod:`marketwatch.features.loader` fills ``SourceData`` from
PostgreSQL; tests fill it with small synthetic frames.

The artifact is a CSV with one row per product and bucket, plus a JSON
metadata file. The same source rows, request, and configuration produce a
byte-identical CSV. ``content_sha256`` in the metadata is the SHA-256 of
that CSV, and ``source.fingerprint`` identifies the source rows.
"""

from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path

import pandas as pd

from marketwatch.features.compute import (
    compute_asset_features,
    cross_asset_correlation,
    replace_non_finite,
)
from marketwatch.features.config import (
    FEATURE_SET_VERSION,
    MAD_TO_STD,
    TRUSTED_PROVENANCE,
    DatasetRequest,
    FeatureConfig,
    feature_definitions,
)
from marketwatch.features.prepare import (
    CandleNote,
    PrepareCounts,
    prepare_product,
    source_fingerprint,
)
from marketwatch.features.validate import (
    ELIGIBILITY_POLICY,
    ELIGIBLE,
    assign_eligibility,
    eligibility_counts,
)
from marketwatch.ingestion.candles import format_utc

TIMESTAMP_CONVENTION = (
    "bucket_start is the UTC start of the half-open candle interval "
    "[bucket_start, bucket_start + granularity). available_at is the theoretical "
    "candle close at bucket_start + granularity, not an observed receipt or recovery "
    "time. A row uses only candles with bucket_start <= its own bucket_start. "
    "M08 reconstructs features retrospectively from the currently stored rows and "
    "quality notes. --as-of filters candle closing times only; it does not restore the "
    "historical database state. Exact point-in-time availability belongs to the "
    "historical replay milestone."
)

CONTEXT_COLUMNS: dict[str, str] = {
    "product_id": "Market, BTC-USD or ETH-USD.",
    "bucket_start": "UTC start of the candle bucket (ISO-8601, Z).",
    "available_at": (
        "Theoretical UTC candle close (bucket_start + granularity). Not the receipt or "
        "recovery time."
    ),
    "granularity_seconds": "Bucket length in seconds.",
    "provenance": "Stored candle provenance (backfill, live, recovered). Empty if no candle.",
    "quality_note": "Quality note status for this bucket, if any (for example empty, "
    "unresolved, conflict:ohlcv).",
    "open": "Source open price in USD. Context, not a model feature.",
    "high": "Source high price in USD. Context, not a model feature.",
    "low": "Source low price in USD. Context, not a model feature.",
    "close": "Source close price in USD. Context, not a model feature.",
}
STATUS_COLUMNS: dict[str, str] = {
    "eligibility": "Why the row is or is not usable. See eligibility_policy.",
    "eligible": "True only when eligibility is 'eligible'.",
}


@dataclass(frozen=True, slots=True)
class SourceData:
    """Raw source rows for one dataset build.

    ``candles`` has the columns of :data:`marketwatch.features.prepare.SOURCE_COLUMNS`.
    ``open_trade_gaps`` and ``checkpoints`` are reported, not used as inputs.
    """

    candles: pd.DataFrame
    notes: tuple[CandleNote, ...] = ()
    open_trade_gaps: dict[str, int] = field(default_factory=dict)
    checkpoints: dict[str, str | None] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class FeatureDataset:
    """The long-format frame, its CSV text, and its metadata."""

    frame: pd.DataFrame
    csv_text: str
    metadata: dict[str, object]

    @property
    def feature_columns(self) -> list[str]:
        return list(self.metadata["feature_columns"])


def build_feature_dataset(
    source: SourceData,
    request: DatasetRequest,
    config: FeatureConfig | None = None,
    *,
    generated_at: datetime | None = None,
) -> FeatureDataset:
    """Prepare, compute, validate, and describe the requested observations."""
    config = config or FeatureConfig()
    load_start = request.load_start(config)
    end = request.effective_end
    if end <= request.start:
        raise ValueError(
            "No closed bucket in [start, end) at as_of. Choose an earlier start or later as_of."
        )

    definitions = feature_definitions(config, cross_asset=request.cross_asset)
    names = [item.name for item in definitions]
    cross_name = names[-1] if request.cross_asset else None
    own_names = [name for name in names if name != cross_name]

    grids: dict[str, pd.DataFrame] = {}
    counts: dict[str, PrepareCounts] = {}
    features: dict[str, pd.DataFrame] = {}
    for product in request.products:
        grids[product], counts[product] = prepare_product(
            source.candles,
            source.notes,
            product_id=product,
            granularity=request.granularity,
            load_start=load_start,
            end=end,
            as_of=request.as_of,
        )
        features[product] = compute_asset_features(grids[product], config)

    if cross_name is not None:
        correlation = cross_asset_correlation(
            features["BTC-USD"]["log_return"], features["ETH-USD"]["log_return"], config
        )
        for product in request.products:
            features[product][cross_name] = correlation

    parts = []
    quality: dict[str, object] = {}
    for product in request.products:
        replaced = replace_non_finite(features[product])
        counterpart = None
        if cross_name is not None:
            other = "ETH-USD" if product == "BTC-USD" else "BTC-USD"
            counterpart = grids[other]["usable"]
        eligibility = assign_eligibility(
            grids[product],
            features[product],
            own_names,
            config,
            cross_column=cross_name,
            counterpart_usable=counterpart,
        )
        part = _assemble(product, request.granularity, grids[product], features[product], names)
        part["eligibility"] = eligibility.to_numpy()
        part["eligible"] = part["eligibility"] == ELIGIBLE
        loaded_sources = int(grids[product]["has_source"].sum())
        part = part.loc[part["bucket_start"] >= pd.Timestamp(request.start)].reset_index(drop=True)
        quality[product] = _product_quality(part, names, counts[product], loaded_sources, replaced)
        parts.append(part)

    frame = pd.concat(parts, ignore_index=True)
    frame = frame.sort_values(["product_id", "bucket_start"], kind="mergesort")
    frame = frame.reset_index(drop=True)
    csv_text = dataset_csv(frame)
    metadata = _metadata(
        request=request,
        config=config,
        definitions=definitions,
        frame=frame,
        quality=quality,
        source=source,
        load_start=load_start,
        end=end,
        csv_text=csv_text,
        generated_at=generated_at,
    )
    return FeatureDataset(frame=frame, csv_text=csv_text, metadata=metadata)


def dataset_csv(frame: pd.DataFrame) -> str:
    """Serialize deterministically: ISO-8601 Z timestamps, shortest round-trip floats."""
    out = frame.copy()
    for column in ("bucket_start", "available_at"):
        out[column] = out[column].dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    return out.to_csv(index=False, lineterminator="\n")


def dataset_stem(request: DatasetRequest, artifact_id: str | None = None) -> str:
    """File name without extension, optionally including artifact identity."""
    products = "_".join(sorted(request.products))
    window = (
        f"{request.start.strftime('%Y%m%dT%H%M%SZ')}_"
        f"{request.effective_end.strftime('%Y%m%dT%H%M%SZ')}"
    )
    stem = f"features_v{FEATURE_SET_VERSION}_{request.granularity}s_{products}_{window}"
    return f"{stem}_{artifact_id}" if artifact_id else stem


def write_dataset(
    dataset: FeatureDataset, directory: Path, request: DatasetRequest
) -> tuple[Path, Path]:
    """Write one identity-named CSV and metadata file.

    Rebuilding an identical artifact replaces the same files. Different
    source data, configuration, request, or content receive different names.
    """
    directory.mkdir(parents=True, exist_ok=True)
    stem = dataset_stem(request, str(dataset.metadata["artifact_id"]))
    csv_path = directory / f"{stem}.csv"
    meta_path = directory / f"{stem}.metadata.json"
    csv_path.write_bytes(dataset.csv_text.encode("utf-8"))
    metadata = dict(dataset.metadata)
    metadata["files"] = {"csv": csv_path.name}
    meta_path.write_text(json.dumps(metadata, indent=2) + "\n", encoding="utf-8")
    return csv_path, meta_path


def _assemble(
    product: str,
    granularity: int,
    grid: pd.DataFrame,
    features: pd.DataFrame,
    names: list[str],
) -> pd.DataFrame:
    part = pd.DataFrame(
        {
            "product_id": product,
            "bucket_start": grid.index,
            "available_at": grid.index + pd.Timedelta(seconds=granularity),
            "granularity_seconds": granularity,
            "provenance": grid["provenance"].to_numpy(dtype=object),
            "quality_note": grid["quality_note"].to_numpy(dtype=object),
            "open": grid["open"].to_numpy(),
            "high": grid["high"].to_numpy(),
            "low": grid["low"].to_numpy(),
            "close": grid["close"].to_numpy(),
        }
    )
    for name in names:
        part[name] = features[name].to_numpy(dtype="float64")
    return part


def _product_quality(
    part: pd.DataFrame,
    names: list[str],
    counts: PrepareCounts,
    loaded_sources: int,
    replaced: dict[str, int],
) -> dict[str, object]:
    eligible = part.loc[part["eligible"], "bucket_start"]
    present = part["provenance"].notna()
    return {
        "rows": len(part),
        "source_candles_loaded": loaded_sources,
        "source_candles_in_output": int(present.sum()),
        "eligibility": eligibility_counts(part["eligibility"]),
        "first_bucket": _iso(part["bucket_start"].min()) if len(part) else None,
        "last_bucket": _iso(part["bucket_start"].max()) if len(part) else None,
        "first_eligible": _iso(eligible.min()) if len(eligible) else None,
        "last_eligible": _iso(eligible.max()) if len(eligible) else None,
        "provenance": _value_counts(part.loc[present, "provenance"]),
        "quality_notes": _value_counts(part["quality_note"].dropna()),
        "undefined_feature_values": {name: int(part[name].isna().sum()) for name in names},
        "infinite_values_replaced": dict(sorted(replaced.items())),
        "source_rows": counts.to_record(),
    }


def _metadata(
    *,
    request: DatasetRequest,
    config: FeatureConfig,
    definitions: list,
    frame: pd.DataFrame,
    quality: dict[str, object],
    source: SourceData,
    load_start: datetime,
    end: datetime,
    csv_text: str,
    generated_at: datetime | None,
) -> dict[str, object]:
    feature_names = [item.name for item in definitions]
    columns = [
        {"name": name, "role": "context", "description": text}
        for name, text in CONTEXT_COLUMNS.items()
    ]
    columns += [
        {"name": item.name, "role": "feature", "description": item.formula} for item in definitions
    ]
    columns += [
        {"name": name, "role": "status", "description": text}
        for name, text in STATUS_COLUMNS.items()
    ]
    for column in columns:
        column["dtype"] = str(frame[column["name"]].dtype)
    request_record = {
        "products": list(request.products),
        "granularity_seconds": request.granularity,
        "start": _iso(request.start),
        "end": _iso(request.end),
        "effective_end": _iso(end),
        "as_of": _iso(request.as_of),
    }
    config_record = {
        "short_window_buckets": config.short_window,
        "long_window_buckets": config.long_window,
        "required_history_buckets": config.required_history,
        "mad_to_std": MAD_TO_STD,
        "trusted_provenance": sorted(TRUSTED_PROVENANCE),
        "rolling_windows": "trailing, never centered; every slot in a window must be usable",
        "normalization": "none fitted on the dataset; every z-score uses a trailing window",
    }
    source_fingerprint_value = source_fingerprint(source.candles, source.notes)
    content_sha256 = hashlib.sha256(csv_text.encode("utf-8")).hexdigest()
    artifact_id = _artifact_identity(
        source_fingerprint=source_fingerprint_value,
        feature_config=config_record,
        request=request_record,
        content_sha256=content_sha256,
    )
    return {
        "dataset": "marketwatch-features",
        "feature_set_version": FEATURE_SET_VERSION,
        "artifact_id": artifact_id,
        "generated_at": _iso(generated_at) if generated_at else None,
        "content_sha256": content_sha256,
        "request": request_record,
        "source": {
            "system": "PostgreSQL candles and quality_gaps (marketwatch.database)",
            "loaded_interval": {"start": _iso(load_start), "end": _iso(end)},
            "fingerprint": source_fingerprint_value,
            "sync_checkpoints": dict(sorted(source.checkpoints.items())),
            "open_trade_id_gaps": dict(sorted(source.open_trade_gaps.items())),
        },
        "config": config_record,
        "dataset_semantics": {
            "mode": "retrospective_reconstructed_history",
            "description": (
                "Features are reconstructed from the data currently stored in PostgreSQL, "
                "including the currently stored quality-note states."
            ),
            "availability": (
                "available_at is the theoretical candle close, not an observed receipt or "
                "recovery timestamp."
            ),
            "as_of": (
                "Restricts candle closing times and does not reconstruct the exact historical "
                "database state."
            ),
            "point_in_time_reconstruction": "Deferred to the historical replay milestone.",
        },
        "timestamp_convention": TIMESTAMP_CONVENTION,
        "feature_columns": feature_names,
        "features": [item.to_record(request.granularity) for item in definitions],
        "columns": columns,
        "eligibility_policy": ELIGIBILITY_POLICY,
        "summary": {
            "rows": len(frame),
            "eligible_rows": int(frame["eligible"].sum()),
            "feature_count": len(feature_names),
            "eligibility": eligibility_counts(frame["eligibility"]),
        },
        "quality": quality,
    }


def _artifact_identity(
    *,
    source_fingerprint: str,
    feature_config: dict[str, object],
    request: dict[str, object],
    content_sha256: str,
) -> str:
    """Hash all reproducibility inputs, excluding generation metadata."""
    payload = {
        "feature_set_version": FEATURE_SET_VERSION,
        "source_fingerprint": source_fingerprint,
        "feature_config": feature_config,
        "request": request,
        "content_sha256": content_sha256,
    }
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _value_counts(series: pd.Series) -> dict[str, int]:
    return {str(key): int(value) for key, value in sorted(series.value_counts().items())}


def _iso(value: datetime | pd.Timestamp) -> str:
    return format_utc(pd.Timestamp(value).to_pydatetime())
