"""Feature engineering tests (M08).

Every candle in this file is a synthetic fixture built from closed-form
sequences. None of it is Coinbase data. The PostgreSQL test runs in a
fresh database created by ``conftest.new_database`` and never touches the
application database.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import numpy as np
import pandas as pd
import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import func, insert, select

from marketwatch.database.models import CandleRow, QualityGap
from marketwatch.database.repository import (
    advance_checkpoint,
    get_or_create_market,
    insert_candles,
    upsert_quality_gap,
)
from marketwatch.database.session import create_db_engine, create_session_factory
from marketwatch.features import cli
from marketwatch.features.compute import compute_asset_features
from marketwatch.features.config import (
    DatasetRequest,
    FeatureConfig,
    feature_definitions,
    feature_names,
)
from marketwatch.features.dataset import SourceData, build_feature_dataset, write_dataset
from marketwatch.features.loader import load_source
from marketwatch.features.prepare import (
    CandleNote,
    candles_frame,
    prepare_product,
    source_fingerprint,
)
from marketwatch.ingestion.candles import parse_candle

G = 300
T0 = datetime(2026, 12, 1, tzinfo=UTC)
SMALL = FeatureConfig(short_window=3, long_window=4)  # required_history = 6
BOTH = ("BTC-USD", "ETH-USD")


def at(index: int, seconds: int = 0) -> datetime:
    return T0 + timedelta(seconds=G * index + seconds)


def candle(product, index, close, *, open_=None, high=None, low=None, volume=1.0, prov="backfill"):
    open_ = close if open_ is None else open_
    return {
        "product_id": product,
        "bucket_start": at(index),
        "open": open_,
        "high": max(open_, close) if high is None else high,
        "low": min(open_, close) if low is None else low,
        "close": close,
        "volume": volume,
        "provenance": prov,
    }


def synthetic_series(product: str, count: int, *, skip=(), phase: float = 0.0) -> list[dict]:
    """Deterministic, non-constant synthetic candles. Not market data."""
    rows = []
    for i in range(count):
        if i in skip:
            continue
        close = 100.0 * math.exp(0.01 * math.sin(0.7 * i + phase) + 0.002 * i)
        open_ = close * (1 + 0.0005 * math.cos(1.3 * i + phase))
        rows.append(
            candle(
                product,
                i,
                close,
                open_=open_,
                high=max(open_, close) * 1.001,
                low=min(open_, close) * 0.999,
                volume=1.0 + ((i * 37 + int(phase * 10)) % 11) / 3,
            )
        )
    return rows


def build(rows, *, products=BOTH, start=5, end=40, as_of=None, config=SMALL, notes=()):
    request = DatasetRequest(
        products=products,
        granularity=G,
        start=at(start),
        end=at(end),
        as_of=as_of or at(end),
    )
    source = SourceData(candles=candles_frame(rows), notes=tuple(notes))
    return build_feature_dataset(source, request, config)


def rows_for(dataset, product: str) -> pd.DataFrame:
    frame = dataset.frame
    part = frame.loc[frame["product_id"] == product].set_index("bucket_start")
    return part


def grid_of(rows, count: int, *, as_of=None):
    grid, counts = prepare_product(
        candles_frame(rows),
        [],
        product_id="BTC-USD",
        granularity=G,
        load_start=at(0),
        end=at(count),
        as_of=as_of or at(count),
    )
    return grid, counts


# --- hand-verifiable calculations -------------------------------------------


def test_returns_and_ranges_match_hand_calculation() -> None:
    rows = [
        candle("BTC-USD", 0, 100.0, high=101.0, low=99.0),
        candle("BTC-USD", 1, 110.0, open_=100.0, high=112.0, low=98.0),
        candle("BTC-USD", 2, 99.0, open_=110.0, high=111.0, low=97.0),
    ]
    grid, _ = grid_of(rows, 3)
    f = compute_asset_features(grid, SMALL)

    assert math.isnan(f["log_return"].iloc[0])
    assert f["pct_return"].iloc[1] == pytest.approx(0.10)
    assert f["log_return"].iloc[1] == pytest.approx(math.log(1.1))
    assert f["pct_return"].iloc[2] == pytest.approx(-0.10)
    assert f["log_return"].iloc[2] == pytest.approx(math.log(0.9))
    assert f["abs_log_return"].iloc[2] == pytest.approx(-math.log(0.9))
    assert f["hl_range"].tolist() == [2.0, 14.0, 14.0]
    assert f["log_hl_range"].iloc[0] == pytest.approx(math.log(101 / 99))
    # median(100, 110, 99) = 100
    assert f["close_to_median_3"].iloc[2] == pytest.approx(math.log(99 / 100))
    assert f["close_to_median_3"].iloc[:2].isna().all()


def test_rolling_windows_match_hand_calculation() -> None:
    closes = [100.0, 101.0, 99.0, 102.0, 104.0, 103.0]
    volumes = [1.0, 2.0, 3.0, 4.0, 10.0, 5.0]
    rows = [
        candle("BTC-USD", i, c, volume=v)
        for i, (c, v) in enumerate(zip(closes, volumes, strict=True))
    ]
    grid, _ = grid_of(rows, 6)
    f = compute_asset_features(grid, SMALL)
    r = np.log(np.array(closes[1:]) / np.array(closes[:-1]))  # r[0] is bucket 1

    assert f["return_std_3"].iloc[4] == pytest.approx(np.std(r[1:4], ddof=1))
    assert f["realized_vol_3"].iloc[4] == pytest.approx(math.sqrt(np.sum(r[1:4] ** 2)))
    assert f["volume_mean_3"].iloc[4] == pytest.approx((3 + 4 + 10) / 3)
    # Prior reference excludes bucket 4: median(1, 2, 3, 4) = 2.5, and 10 / 2.5 = 4.
    assert f["volume_median_prior_4"].iloc[4] == pytest.approx(2.5)
    assert f["relative_volume_4"].iloc[4] == pytest.approx(4.0)
    prior_log = np.log1p([1.0, 2.0, 3.0, 4.0])
    expected_z = (math.log1p(10.0) - prior_log.mean()) / prior_log.std(ddof=1)
    assert f["log_volume_z_4"].iloc[4] == pytest.approx(expected_z)

    prior = r[0:4]  # returns of buckets 1..4, the reference for bucket 5
    median = np.median(prior)
    mad = np.median(np.abs(prior - median))
    assert f["return_robust_z_4"].iloc[5] == pytest.approx((r[4] - median) / (1.4826 * mad))
    # Bucket 4 would need a return for bucket 0, which does not exist.
    assert math.isnan(f["return_robust_z_4"].iloc[4])


@pytest.mark.parametrize("config", [SMALL, FeatureConfig()])
def test_declared_lookback_is_where_each_feature_starts(config: FeatureConfig) -> None:
    count = config.required_history + 5
    grid, _ = grid_of(synthetic_series("BTC-USD", count), count)
    features = compute_asset_features(grid, config)
    definitions = feature_definitions(config, cross_asset=False)
    assert list(features.columns) == [item.name for item in definitions]
    for item in definitions:
        first = int(np.argmax(features[item.name].notna().to_numpy()))
        assert first == item.lookback_buckets - 1, item.name
    assert max(item.lookback_buckets for item in definitions) == config.required_history


# --- zero denominators, invalid and duplicate rows ---------------------------


def test_zero_denominators_give_undefined_values_not_infinities() -> None:
    rows = [candle("BTC-USD", i, 100.0, volume=0.0) for i in range(20)]
    dataset = build(rows, products=("BTC-USD",), start=5, end=20)
    btc = rows_for(dataset, "BTC-USD")
    numeric = btc[dataset.feature_columns].to_numpy(dtype="float64")

    assert not np.isinf(numeric).any()
    assert (btc["volume"] == 0.0).all()
    assert (btc["log_return"] == 0.0).all()
    assert (btc["realized_vol_3"] == 0.0).all()
    assert btc["return_robust_z_4"].isna().all()  # MAD is zero
    assert btc["relative_volume_4"].isna().all()  # prior median volume is zero
    assert btc["log_volume_z_4"].isna().all()  # prior window is constant
    assert set(btc["eligibility"]) == {"invalid_value"}
    assert not btc["eligible"].any()


def test_identical_duplicates_collapse_and_disagreeing_ones_void_the_slot() -> None:
    rows = synthetic_series("BTC-USD", 10)
    rows.append(dict(rows[3]))
    disagreeing = dict(rows[6])
    disagreeing["close"] = disagreeing["close"] * 1.0001
    disagreeing["high"] = max(disagreeing["high"], disagreeing["close"])
    rows.append(disagreeing)
    grid, counts = grid_of(rows, 10)

    assert counts.duplicate_identical == 1
    assert counts.duplicate_conflict_slots == 1
    assert grid.loc[at(3), "slot_status"] == "ok"
    assert grid.loc[at(6), "slot_status"] == "invalid_candle"
    assert math.isnan(grid.loc[at(6), "close"])
    assert bool(grid.loc[at(6), "has_source"])


def test_invalid_and_misaligned_rows_are_not_used() -> None:
    rows = synthetic_series("BTC-USD", 10)
    rows[2] = candle("BTC-USD", 2, 100.0, high=99.0)  # high below close
    rows[4] = candle("BTC-USD", 4, 100.0, volume=-1.0)
    rows[5] = candle("BTC-USD", 5, float("nan"))
    rows[7] = candle("BTC-USD", 7, 0.0)
    misaligned = candle("BTC-USD", 8, 100.0)
    misaligned["bucket_start"] = at(8, seconds=7)
    rows.append(misaligned)
    grid, counts = grid_of(rows, 10)

    assert counts.misaligned == 1
    assert counts.invalid_values == 4
    for index in (2, 4, 5, 7):
        assert grid.loc[at(index), "slot_status"] == "invalid_candle"
        assert math.isnan(grid.loc[at(index), "close"])
    assert grid.loc[at(8), "slot_status"] == "ok"
    features = compute_asset_features(grid, SMALL)
    assert features.loc[[at(3), at(5), at(6), at(8)], "log_return"].isna().all()


# --- missing intervals, warm-up, availability ---------------------------------


def test_missing_bucket_is_not_bridged_or_invented() -> None:
    history = SMALL.required_history
    dataset = build(synthetic_series("BTC-USD", 30, skip={15}), products=("BTC-USD",), end=30)
    btc = rows_for(dataset, "BTC-USD")

    assert len(btc) == 25  # buckets 5..29, including the explicit missing row
    gap = btc.loc[at(15)]
    assert gap["eligibility"] == "missing_candle"
    assert pd.isna(gap["provenance"]) and math.isnan(gap["close"])
    assert math.isnan(btc.loc[at(16), "log_return"])  # not ln(C16 / C14)
    after = btc.loc[at(16) : at(15 + history - 1), "eligibility"]
    assert list(after) == ["incomplete_window"] * (history - 1)
    assert btc.loc[at(15 + history), "eligibility"] == "eligible"
    assert dataset.metadata["quality"]["BTC-USD"]["eligibility"]["warmup"] == 0


def test_warmup_is_distinguished_from_missing_history() -> None:
    history = SMALL.required_history
    late = [row for row in synthetic_series("BTC-USD", 30) if row["bucket_start"] >= at(5)]
    dataset = build(late, products=("BTC-USD",), start=5, end=30)
    counts = dataset.metadata["quality"]["BTC-USD"]["eligibility"]

    assert counts["warmup"] == history - 1
    assert counts["incomplete_window"] == 0
    assert dataset.metadata["quality"]["BTC-USD"]["first_eligible"] == "2026-12-01T00:50:00Z"

    preloaded = build(synthetic_series("BTC-USD", 30), products=("BTC-USD",), start=5, end=30)
    assert preloaded.metadata["quality"]["BTC-USD"]["eligibility"]["warmup"] == 0


def test_candle_that_has_not_closed_at_as_of_is_not_read() -> None:
    rows = synthetic_series("BTC-USD", 30)
    _, counts = grid_of(rows, 30, as_of=at(28, seconds=100))
    assert counts.not_closed_at_as_of == 2  # buckets 28 and 29

    dataset = build(rows, products=("BTC-USD",), end=30, as_of=at(29, seconds=150))
    assert dataset.metadata["request"]["effective_end"] == "2026-12-01T02:25:00Z"
    assert rows_for(dataset, "BTC-USD").index.max() == pd.Timestamp(at(28))


# --- provenance and quality notes ---------------------------------------------


def test_quality_notes_and_untrusted_provenance() -> None:
    rows = synthetic_series("BTC-USD", 30, skip={12})
    rows[20]["provenance"] = "synthetic"  # index 20 is bucket 21 because 12 is skipped
    notes = [
        CandleNote("BTC-USD", at(12), "empty"),
        CandleNote("BTC-USD", at(25), "conflict", "ohlcv"),
        CandleNote("BTC-USD", at(27), "conflict", "provenance"),
    ]
    btc = rows_for(build(rows, products=("BTC-USD",), end=30, notes=notes), "BTC-USD")

    assert btc.loc[at(12), "eligibility"] == "missing_candle"
    assert btc.loc[at(12), "quality_note"] == "empty"
    assert btc.loc[at(21), "eligibility"] == "quality_flagged"
    assert btc.loc[at(21), "provenance"] == "synthetic"
    assert btc.loc[at(25), "eligibility"] == "quality_flagged"
    assert btc.loc[at(25), "quality_note"] == "conflict:ohlcv"
    assert btc.loc[at(26), "eligibility"] == "incomplete_window"
    # A provenance-only conflict has identical OHLCV and stays usable as an input.
    assert btc.loc[at(27), "quality_note"] == "conflict:provenance"
    assert btc.loc[at(27), "eligibility"] == "incomplete_window"  # 25 still in its window
    assert not math.isnan(btc.loc[at(27), "log_return"])


# --- cross-asset alignment -----------------------------------------------------


def test_cross_asset_alignment_uses_exact_buckets_only() -> None:
    btc_rows = synthetic_series("BTC-USD", 40, skip={33})
    eth_rows = synthetic_series("ETH-USD", 40, skip={20}, phase=1.1)
    dataset = build(btc_rows + eth_rows, end=40)
    btc, eth = rows_for(dataset, "BTC-USD"), rows_for(dataset, "ETH-USD")
    window = SMALL.long_window

    pd.testing.assert_series_equal(
        btc["btc_eth_return_corr_4"], eth["btc_eth_return_corr_4"], check_names=False
    )
    # ETH lacks bucket 20, so BTC windows containing it cannot pair returns.
    assert list(btc.loc[at(20) : at(20 + window), "eligibility"]) == ["missing_counterpart"] * 5
    assert eth.loc[at(20), "eligibility"] == "missing_candle"
    assert eth.loc[at(21), "eligibility"] == "incomplete_window"
    # ETH has bucket 33, BTC does not. The ETH row is not paired with BTC bucket 32 or 34.
    assert eth.loc[at(33), "eligibility"] == "missing_counterpart"
    assert math.isnan(eth.loc[at(34), "btc_eth_return_corr_4"])

    row = at(30)
    x = btc.loc[at(27) : row, "log_return"].to_numpy()
    y = eth.loc[at(27) : row, "log_return"].to_numpy()
    assert btc.loc[row, "btc_eth_return_corr_4"] == pytest.approx(np.corrcoef(x, y)[0, 1])
    assert btc.loc[row, "eligibility"] == "eligible"


def test_single_product_has_no_cross_asset_feature() -> None:
    dataset = build(synthetic_series("ETH-USD", 30), products=("ETH-USD",), end=30)
    assert "btc_eth_return_corr_4" not in dataset.frame.columns
    assert dataset.feature_columns == feature_names(SMALL, cross_asset=False)


# --- leakage regression --------------------------------------------------------


@pytest.mark.parametrize("config", [SMALL, FeatureConfig()])
def test_changing_future_candles_cannot_change_earlier_rows(config: FeatureConfig) -> None:
    count = config.required_history + 60
    start = config.required_history
    cutoff = count - 25
    # The gap at the cutoff means any backward fill would pull a future candle into the past.
    original = synthetic_series("BTC-USD", count, skip={cutoff}) + synthetic_series(
        "ETH-USD", count, phase=0.4
    )

    future = []
    for row in original:
        changed = dict(row)
        if row["bucket_start"] > at(cutoff):
            factor = 3.0 if row["product_id"] == "ETH-USD" else 0.5
            for key in ("open", "high", "low", "close"):
                changed[key] = row[key] * factor
            changed["volume"] = row["volume"] * 50
            if row["bucket_start"] == at(cutoff + 3):
                continue  # a future gap
        future.append(changed)
    future_notes = [CandleNote("BTC-USD", at(cutoff + 1), "conflict", "ohlcv")]

    base = build(original, start=start, end=count, config=config)
    altered = build(future, start=start, end=count, config=config, notes=future_notes)
    known = build(
        [row for row in original if row["bucket_start"] <= at(cutoff)],
        start=start,
        end=count,
        as_of=at(cutoff + 1),
        config=config,
    )

    def upto(dataset):
        frame = dataset.frame
        return frame.loc[frame["bucket_start"] <= pd.Timestamp(at(cutoff))].reset_index(drop=True)

    assert upto(base)["eligible"].any()
    pd.testing.assert_frame_equal(upto(base), upto(altered), check_exact=True)
    pd.testing.assert_frame_equal(upto(base), upto(known), check_exact=True)
    after = base.frame["bucket_start"] > pd.Timestamp(at(cutoff))
    assert not base.frame.loc[after].equals(altered.frame.loc[after])


# --- reproducibility and artifact ----------------------------------------------


def test_dataset_is_reproducible_and_self_describing(tmp_path) -> None:
    rows = synthetic_series("BTC-USD", 40) + synthetic_series("ETH-USD", 40, phase=0.9)
    shuffled = pd.DataFrame(rows).sample(frac=1.0, random_state=7).to_dict("records")
    request = DatasetRequest(BOTH, G, at(5), at(40), at(40))
    first = build_feature_dataset(
        SourceData(candles_frame(rows)), request, SMALL, generated_at=at(41)
    )
    second = build_feature_dataset(
        SourceData(candles_frame(shuffled)), request, SMALL, generated_at=at(99)
    )

    assert first.csv_text == second.csv_text
    assert first.metadata["content_sha256"] == second.metadata["content_sha256"]
    assert first.metadata["source"]["fingerprint"] == second.metadata["source"]["fingerprint"]
    assert first.metadata["artifact_id"] == second.metadata["artifact_id"]
    assert first.metadata["generated_at"] != second.metadata["generated_at"]
    assert first.metadata["dataset_semantics"]["mode"] == "retrospective_reconstructed_history"
    assert "theoretical candle close" in first.metadata["timestamp_convention"]

    csv_path, meta_path = write_dataset(first, tmp_path, request)
    artifact_id = first.metadata["artifact_id"]
    expected = f"features_v1_300s_BTC-USD_ETH-USD_20261201T002500Z_20261201T032000Z_{artifact_id}"
    assert csv_path.name == f"{expected}.csv"
    meta = json.loads(meta_path.read_text(encoding="utf-8"))
    assert hashlib.sha256(csv_path.read_bytes()).hexdigest() == meta["content_sha256"]
    assert meta["files"]["csv"] == csv_path.name
    assert meta["feature_set_version"] == "1"
    assert [item["name"] for item in meta["features"]] == meta["feature_columns"]
    assert {column["name"] for column in meta["columns"]} == set(first.frame.columns)
    assert meta["summary"]["rows"] == 70
    reread = pd.read_csv(csv_path)
    assert reread["log_return"].to_numpy() == pytest.approx(
        first.frame["log_return"].to_numpy(), nan_ok=True, rel=0, abs=0
    )


def test_source_fingerprint_ignores_order_of_conflicting_duplicates() -> None:
    first = candle("BTC-USD", 3, 100.0, volume=2.0)
    conflict = candle("BTC-USD", 3, 101.0, volume=7.0)
    notes = (CandleNote("BTC-USD", at(3), "conflict", "ohlcv"),)

    forward = source_fingerprint(candles_frame([first, conflict]), notes)
    reverse = source_fingerprint(candles_frame([conflict, first]), notes)

    assert forward == reverse


def test_feature_cli_help_describes_retrospective_as_of_semantics() -> None:
    help_text = " ".join(cli.build_parser().format_help().split())

    assert "currently stored candles and quality notes" in help_text
    assert "does not recreate the historical database state" in help_text
    assert "actual receipt/recovery availability" in help_text


def test_artifact_identity_prevents_different_inputs_from_overwriting(tmp_path) -> None:
    rows = synthetic_series("BTC-USD", 40)
    request = DatasetRequest(("BTC-USD",), G, at(5), at(40), at(40))
    base = build_feature_dataset(
        SourceData(candles_frame(rows)), request, SMALL, generated_at=at(41)
    )
    rebuilt = build_feature_dataset(
        SourceData(candles_frame(rows)), request, SMALL, generated_at=at(99)
    )

    base_paths = write_dataset(base, tmp_path, request)
    assert write_dataset(rebuilt, tmp_path, request) == base_paths
    assert len(list(tmp_path.iterdir())) == 2

    out_of_range_source = rows + [candle("BTC-USD", 80, 100.0)]
    changed_source = build_feature_dataset(
        SourceData(candles_frame(out_of_range_source)), request, SMALL
    )
    changed_config = build_feature_dataset(
        SourceData(candles_frame(rows)), request, FeatureConfig(short_window=4, long_window=4)
    )
    short_request = DatasetRequest(("BTC-USD",), G, at(5), at(39), at(40))
    changed_request = build_feature_dataset(SourceData(candles_frame(rows)), short_request, SMALL)

    assert changed_source.csv_text == base.csv_text
    assert changed_source.metadata["artifact_id"] != base.metadata["artifact_id"]
    assert changed_config.metadata["artifact_id"] != base.metadata["artifact_id"]
    assert changed_request.metadata["artifact_id"] != base.metadata["artifact_id"]

    other_paths = {
        *write_dataset(changed_source, tmp_path, request),
        *write_dataset(changed_config, tmp_path, request),
        *write_dataset(changed_request, tmp_path, short_request),
    }
    assert other_paths.isdisjoint(base_paths)
    assert len(list(tmp_path.iterdir())) == 8


def test_request_rejects_misaligned_or_naive_times() -> None:
    with pytest.raises(ValueError, match="align"):
        DatasetRequest(BOTH, G, at(0, seconds=60), at(10), at(10))
    with pytest.raises(ValueError, match="timezone-aware"):
        DatasetRequest(BOTH, G, datetime(2026, 12, 1), at(10), at(10))
    with pytest.raises(ValueError):
        DatasetRequest(("BTC-USD",), 900, at(0), at(10), at(10))


# --- PostgreSQL integration ------------------------------------------------------


def _alembic_upgrade(url: str) -> None:
    previous = os.environ.get("DATABASE_URL")
    os.environ["DATABASE_URL"] = url
    try:
        command.upgrade(Config("alembic.ini"), "head")
    finally:
        if previous is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = previous


def _stored(product: str, index: int, row: dict):
    unix = int((at(index) - datetime(1970, 1, 1, tzinfo=UTC)).total_seconds())
    values = [Decimal(repr(row[key])) for key in ("low", "high", "open", "close", "volume")]
    return parse_candle(product, G, [unix, *values])


def test_feature_cli_reads_postgresql_without_writing(new_database, tmp_path) -> None:
    url = new_database()
    _alembic_upgrade(url)
    count = 120
    engine = create_db_engine(url)
    factory = create_session_factory(engine)
    with factory() as session:
        for product, phase, skip in (("BTC-USD", 0.0, {110}), ("ETH-USD", 0.6, {100})):
            rows = synthetic_series(product, count, phase=phase)
            insert_candles(
                session,
                [_stored(product, i, row) for i, row in enumerate(rows) if i not in skip],
            )
            advance_checkpoint(session, product, G, at(count))
        btc = get_or_create_market(session, "BTC-USD")
        synthetic = synthetic_series("BTC-USD", count)[110]
        session.execute(
            insert(CandleRow).values(
                market_id=btc.id,
                bucket_time=at(110),
                granularity_seconds=G,
                **{key: synthetic[key] for key in ("open", "high", "low", "close", "volume")},
                provenance="synthetic",
            )
        )
        upsert_quality_gap(
            session,
            "ETH-USD",
            kind="candle",
            status="unresolved",
            detected_at=at(count),
            granularity=G,
            bucket_time=at(100),
        )
        upsert_quality_gap(
            session,
            "BTC-USD",
            kind="candle",
            status="conflict",
            conflict_kind="ohlcv",
            detected_at=at(count),
            granularity=G,
            bucket_time=at(90),
        )
        session.commit()

        request = DatasetRequest(BOTH, G, at(80), at(count), at(count, seconds=1))
        source = load_source(session, request)
        assert len(source.candles) == 2 * (count - 7) - 1  # loaded from bucket 7
        assert "synthetic" in set(source.candles["provenance"])
        assert {note.label for note in source.notes} == {"unresolved", "conflict:ohlcv"}
        assert source.checkpoints == {
            "BTC-USD": "2026-12-01T10:00:00Z",
            "ETH-USD": "2026-12-01T10:00:00Z",
        }
        session.rollback()

        before = (
            session.scalar(select(func.count()).select_from(CandleRow)),
            session.scalar(select(func.count()).select_from(QualityGap)),
        )

    argv = ["--start", "2026-12-01T06:40:00Z", "--end", "2026-12-01T10:00:00Z"]
    argv += ["--output-dir", str(tmp_path), "--json"]
    assert cli.run(argv, database_url=url, clock=lambda: at(count, seconds=1)) == 0

    with factory() as session:
        after = (
            session.scalar(select(func.count()).select_from(CandleRow)),
            session.scalar(select(func.count()).select_from(QualityGap)),
        )
    engine.dispose()
    assert after == before

    csv_path = next(tmp_path.glob("*.csv"))
    meta = json.loads(next(tmp_path.glob("*.metadata.json")).read_text(encoding="utf-8"))
    frame = pd.read_csv(csv_path, keep_default_na=True)
    frame = frame.set_index(["product_id", "bucket_start"])
    assert len(frame) == 80
    assert frame.loc[("ETH-USD", "2026-12-01T08:20:00Z"), "eligibility"] == "missing_candle"
    assert frame.loc[("ETH-USD", "2026-12-01T08:20:00Z"), "quality_note"] == "unresolved"
    assert frame.loc[("BTC-USD", "2026-12-01T07:30:00Z"), "eligibility"] == "quality_flagged"
    assert frame.loc[("BTC-USD", "2026-12-01T09:10:00Z"), "provenance"] == "synthetic"
    assert frame.loc[("BTC-USD", "2026-12-01T09:10:00Z"), "eligibility"] == "quality_flagged"
    assert meta["source"]["sync_checkpoints"]["BTC-USD"] == "2026-12-01T10:00:00Z"
    assert meta["quality"]["BTC-USD"]["source_rows"]["untrusted_provenance"] == 1
    assert meta["summary"]["feature_count"] == 15


def test_feature_cli_rejects_a_non_postgresql_url(tmp_path) -> None:
    argv = ["--start", "2026-12-01T06:40:00Z", "--end", "2026-12-01T10:00:00Z"]
    argv += ["--output-dir", str(tmp_path)]
    assert cli.run(argv, database_url="sqlite:///x.db", clock=lambda: at(200)) == 2
    assert not any(tmp_path.iterdir())
