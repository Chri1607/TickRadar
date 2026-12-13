"""Deterministic tests for deduplication, gaps, and bounded recovery.

These tests do not call Coinbase. HTTP is an in-process fake transport.
"""

from __future__ import annotations

import asyncio
import json
import os
import time
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import httpx
import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import text
from sqlalchemy.engine import make_url
from websockets.exceptions import ConnectionClosed

from marketwatch.aggregation.engine import TradeAggregator
from marketwatch.database.errors import CandleConflictError, PersistenceError
from marketwatch.database.repository import count_candles, insert_candles, list_quality_gaps
from marketwatch.database.session import create_db_engine, create_session_factory
from marketwatch.ingestion.candles import Candle
from marketwatch.ingestion.client import CoinbaseRestClient
from marketwatch.ingestion.errors import CoinbaseStatusError
from marketwatch.ingestion.feed import CoinbaseTradeFeed
from marketwatch.ingestion.trades import Heartbeat, Trade
from marketwatch.quality.cli import run
from marketwatch.quality.dedup import CONFLICT, DUPLICATE, TradeDeduper
from marketwatch.quality.gaps import (
    CONFIRMED,
    EMPTY,
    INCOMPLETE,
    INTERRUPTED,
    PARTIAL,
    RESOLVED,
    SUSPECTED,
    UNRESOLVED,
    GapTracker,
    IntervalRecord,
    classify_intervals,
)
from marketwatch.quality.pipeline import _decisions, _settle_trade_gaps, watch_quality
from marketwatch.quality.reconcile import reconcile
from marketwatch.quality.recover import candle_from_prints, fetch_missing_trades
from marketwatch.quality.report import QualityReport
from marketwatch.quality.store import save_quality

START = datetime(2026, 12, 13, 10, 0, tzinfo=UTC)
ADMIN_URL = "postgresql://marketwatch:marketwatch@localhost:5432/postgres"
QUALITY_DATABASE = "marketwatch_quality"


def test_identical_duplicate_does_not_change_volume() -> None:
    aggregator = _aggregator()
    deduper = TradeDeduper()
    original = _trade(trade_id=1, price="10", size="1.5")
    assert deduper.consider(original) == "accepted"
    aggregator.add(original)
    repeat = _trade(trade_id=1, price="10", size="1.5", message_type="last_match")
    assert deduper.consider(repeat) == DUPLICATE
    assert aggregator.active()[0].candle.volume == Decimal("1.5")
    assert aggregator.active()[0].trade_count == 1


def test_conflicting_duplicate_is_not_applied() -> None:
    aggregator = _aggregator()
    deduper = TradeDeduper()
    aggregator.add(_accept(deduper, _trade(trade_id=4, price="10", size="1")))
    assert deduper.consider(_trade(trade_id=4, price="99", size="8")) == CONFLICT
    candle = aggregator.active()[0].candle
    assert candle.volume == Decimal("1")
    assert candle.high == Decimal("10")
    assert deduper.conflicts == 1


def test_out_of_order_unseen_trade_is_applied_and_fills_the_hole() -> None:
    tracker = GapTracker()
    deduper = TradeDeduper()
    aggregator = _aggregator()
    for trade_id, seconds in ((1, 10), (3, 30), (2, 20)):
        trade = _trade(trade_id=trade_id, seconds=seconds, price=str(trade_id), size="1")
        assert deduper.consider(trade) == "accepted"
        tracker.observe_trade(trade)
        aggregator.add(trade)
    assert tracker.gaps[0].status == RESOLVED
    candle = aggregator.active()[0].candle
    assert candle.volume == Decimal("3")
    assert candle.open == Decimal("1")
    assert candle.close == Decimal("3")
    assert candle.low == Decimal("1")
    assert candle.high == Decimal("3")


def test_dedup_keeps_only_the_requested_capacity() -> None:
    deduper = TradeDeduper(capacity=2)
    first = _trade(trade_id=1)
    second = _trade(trade_id=2)
    third = _trade(trade_id=3)
    assert deduper.consider(first) == "accepted"
    assert deduper.consider(second) == "accepted"
    assert deduper.consider(third) == "accepted"
    assert deduper.evicted == 1
    assert deduper.consider(_trade(trade_id=2, price="10")) == DUPLICATE
    assert deduper.consider(_trade(trade_id=1, price="10")) == "accepted"


def test_trade_id_jump_is_suspected_until_a_heartbeat_confirms_it() -> None:
    tracker = GapTracker()
    tracker.observe_trade(_trade(trade_id=10, sequence=100))
    tracker.observe_trade(_trade(trade_id=12, sequence=400))
    assert tracker.gaps[0].status == SUSPECTED
    assert tracker.gaps[0].start_id == 11
    tracker.observe_heartbeat(Heartbeat("BTC-USD", last_trade_id=12, sequence=401))
    assert tracker.gaps[0].status == CONFIRMED


def test_a_heartbeat_behind_the_hole_does_not_confirm_it() -> None:
    tracker = GapTracker()
    tracker.observe_trade(_trade(trade_id=10))
    tracker.observe_trade(_trade(trade_id=12))
    tracker.observe_heartbeat(Heartbeat("BTC-USD", last_trade_id=10))
    assert tracker.gaps[0].status == SUSPECTED


def test_a_covered_quiet_minute_is_empty_and_a_late_join_is_not() -> None:
    empty = GapTracker()
    empty.note_subscription(START)
    empty.close(START + timedelta(seconds=60))
    quiet = classify_intervals(
        empty, [], ("BTC-USD",), (60,), start=START, end=START + timedelta(seconds=60)
    )
    assert quiet[0].kind == EMPTY

    late = GapTracker()
    late.note_subscription(START + timedelta(seconds=30))
    late.close(START + timedelta(seconds=60))
    joined = classify_intervals(
        late, [], ("BTC-USD",), (60,), start=START, end=START + timedelta(seconds=60)
    )
    assert joined[0].kind == PARTIAL


def test_reconnection_confirms_the_trade_id_hole() -> None:
    tracker = GapTracker()
    tracker.observe_trade(_trade(trade_id=5, seconds=10))
    tracker.note_interruption(START + timedelta(seconds=20))
    tracker.observe_trade(_trade(trade_id=8, seconds=40))
    assert tracker.interruptions == 1
    assert tracker.gaps[0].status == CONFIRMED
    assert tracker.gaps[0].start_id == 6
    assert tracker.gaps[0].end_id == 7


def test_trade_pages_stop_at_the_cap_and_retries_are_bounded() -> None:
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if calls["n"] == 1:
            return httpx.Response(500, json={"message": "busy"})
        if "after" not in request.url.params:
            return httpx.Response(
                200,
                json=[_rest_row(30)],
                headers={"CB-AFTER": "30"},
            )
        return httpx.Response(200, json=[_rest_row(11)])

    with CoinbaseRestClient(
        transport=httpx.MockTransport(handler), sleep=lambda _s: None
    ) as client:
        found, pages = fetch_missing_trades(client, "BTC-USD", {11}, max_pages=2, limit=100)
    assert pages == 2
    assert calls["n"] == 3
    assert [trade.trade_id for trade in found] == [11]
    assert found[0].provenance == "recovered"

    def always_busy(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(500, json={"message": "busy"})

    with CoinbaseRestClient(
        transport=httpx.MockTransport(always_busy),
        max_retries=1,
        sleep=lambda _s: None,
    ) as client:
        with pytest.raises(CoinbaseStatusError):
            fetch_missing_trades(client, "BTC-USD", {11}, max_pages=5, limit=100)


def test_partial_trade_recovery_leaves_the_rest_unresolved() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if "after" not in request.url.params:
            return httpx.Response(200, json=[_rest_row(4)], headers={"CB-AFTER": "4"})
        return httpx.Response(200, json=[_rest_row(9)])

    with CoinbaseRestClient(
        transport=httpx.MockTransport(handler), sleep=lambda _s: None
    ) as client:
        found, pages = fetch_missing_trades(client, "BTC-USD", {4, 5}, max_pages=2, limit=100)
    assert pages == 2
    assert [trade.trade_id for trade in found] == [4]


def test_contiguous_prints_rebuild_ohlcv_and_a_hole_does_not() -> None:
    preceding = _trade(trade_id=1, seconds=-10, price="9")
    following = _trade(trade_id=4, seconds=70, price="13")
    prints = (
        _trade(trade_id=2, seconds=10, price="10", size="1", provenance="recovered"),
        _trade(trade_id=3, seconds=20, price="12", size="2", provenance="recovered"),
    )
    candle = candle_from_prints(
        "BTC-USD", 60, START, prints, preceding=preceding, following=following
    )
    assert candle is not None
    assert candle.provenance == "recovered"
    assert candle.open == Decimal("10")
    assert candle.close == Decimal("12")
    assert candle.high == Decimal("12")
    assert candle.volume == Decimal("3")
    holed = prints + (_trade(trade_id=5, seconds=40, price="8", size="1", provenance="recovered"),)
    assert (
        candle_from_prints("BTC-USD", 60, START, holed, preceding=preceding, following=following)
        is None
    )


def test_reconciliation_replaces_a_partial_and_keeps_a_conflicting_live_candle() -> None:
    bucket = IntervalRecord("BTC-USD", 60, START, "partial", "joined late")
    historical = _candle(volume="9")
    replaced = reconcile(bucket, _candle(volume="1", provenance="live"), None, historical)
    assert replaced.action == "store"
    assert replaced.candle is not None
    assert replaced.candle.provenance == "backfill"
    assert replaced.candle.volume == Decimal("9")

    complete = IntervalRecord("BTC-USD", 60, START, "complete", "covered")
    conflict = reconcile(complete, _candle(volume="1", provenance="live"), None, historical)
    assert conflict.action == "conflict"
    assert conflict.candle is not None
    assert conflict.candle.provenance == "live"
    assert conflict.candle.volume == Decimal("1")

    same = reconcile(complete, _candle(volume="9", provenance="live"), None, historical)
    assert same.action == "store"
    assert same.candle is not None
    assert same.candle.provenance == "live"


def test_reconnect_folds_the_missing_trade_into_the_open_bucket() -> None:
    asyncio.run(_reconnect_recovers_trade_2())


def test_quality_persist_is_idempotent(quality_db: str) -> None:
    report = _repair_report("ETH-USD", "2")
    engine = create_db_engine(quality_db)
    factory = create_session_factory(engine)
    with factory() as session:
        with session.begin():
            save_quality(session, report, detected_at=START)
        with session.begin():
            save_quality(session, report, detected_at=START)
        assert count_candles(session, "ETH-USD", 60, START, START + timedelta(minutes=1)) == 1
        assert list_quality_gaps(session, "ETH-USD") == []
    engine.dispose()


def test_quality_conflict_rolls_the_batch_back(quality_db: str) -> None:
    from marketwatch.quality.gaps import TradeGap

    engine = create_db_engine(quality_db)
    factory = create_session_factory(engine)
    with factory() as session:
        with session.begin():
            insert_candles(session, [_candle(volume="1", provenance="live")])
        conflicting = _repair_report("BTC-USD", "8")
        conflicting.gaps = [TradeGap("BTC-USD", 1, 1, "unresolved", detail="should roll back")]
        with pytest.raises(CandleConflictError):
            with session.begin():
                save_quality(session, conflicting, detected_at=START)
        assert count_candles(session, "BTC-USD", 60, START, START + timedelta(minutes=1)) == 1
        assert list_quality_gaps(session, "BTC-USD") == []
        row = session.execute(
            text("SELECT volume, provenance FROM candles WHERE provenance = 'live'")
        ).one()
        assert row.volume == Decimal("1")
        assert row.provenance == "live"
    engine.dispose()


def test_partial_recovery_keeps_the_rest_of_the_range_open() -> None:
    tracker = GapTracker()
    tracker.observe_trade(_trade(trade_id=10))
    tracker.observe_trade(_trade(trade_id=14, seconds=20))
    tracker.observe_heartbeat(Heartbeat("BTC-USD", last_trade_id=14))
    tracker.mark("BTC-USD", 11, RESOLVED, "folded into an open bucket")
    resolved = [gap for gap in tracker.gaps if gap.status == RESOLVED]
    still_open = [gap for gap in tracker.gaps if gap.status == CONFIRMED]
    assert [(gap.start_id, gap.end_id) for gap in resolved] == [(11, 11)]
    assert [(gap.start_id, gap.end_id) for gap in still_open] == [(12, 13)]
    assert resolved[0].origin_start_id == 11
    assert resolved[0].origin_end_id == 13
    assert still_open[0].origin_start_id == 11
    assert still_open[0].origin_end_id == 13


def test_a_split_respects_the_active_range_cap() -> None:
    tracker = GapTracker(max_ranges=1)
    tracker.observe_trade(_trade(trade_id=10))
    tracker.observe_trade(_trade(trade_id=14, seconds=20))
    tracker.observe_heartbeat(Heartbeat("BTC-USD", last_trade_id=14))
    tracker.mark("BTC-USD", 12, RESOLVED, "folded into an open bucket")
    active = [gap for gap in tracker.gaps if gap.status == CONFIRMED]
    unresolved = [gap for gap in tracker.gaps if gap.status == UNRESOLVED]
    assert len(active) == 1
    assert len(unresolved) == 1
    assert tracker.overflow == 1


def test_heartbeat_detects_trailing_ids_without_a_later_trade() -> None:
    tracker = GapTracker()
    tracker.observe_trade(_trade(trade_id=10))
    tracker.observe_heartbeat(Heartbeat("BTC-USD", last_trade_id=15))
    tracker.observe_heartbeat(Heartbeat("BTC-USD", last_trade_id=15))
    open_gaps = [gap for gap in tracker.gaps if gap.status == CONFIRMED]
    assert len(open_gaps) == 1
    assert (open_gaps[0].start_id, open_gaps[0].end_id) == (11, 15)
    tracker.observe_heartbeat(Heartbeat("BTC-USD", last_trade_id=12))
    assert len([gap for gap in tracker.gaps if gap.status == CONFIRMED]) == 1


def test_heartbeat_only_increase_is_a_hole_and_the_baseline_is_not() -> None:
    tracker = GapTracker()
    tracker.note_subscription(START)
    tracker.observe_heartbeat(Heartbeat("BTC-USD", last_trade_id=40))
    tracker.observe_heartbeat(Heartbeat("BTC-USD", last_trade_id=40))
    assert tracker.gaps == []
    tracker.observe_heartbeat(Heartbeat("BTC-USD", last_trade_id=42))
    tracker.close(START + timedelta(seconds=60))
    assert [(gap.start_id, gap.end_id, gap.status) for gap in tracker.gaps] == [(41, 42, CONFIRMED)]
    records = classify_intervals(
        tracker, [], ("BTC-USD",), (60,), start=START, end=START + timedelta(seconds=60)
    )
    assert records[0].kind != EMPTY
    assert records[0].kind != "complete"


def test_a_suspected_hole_is_not_a_complete_candle() -> None:
    tracker = GapTracker()
    aggregator = TradeAggregator(["BTC-USD"], [60], observed_from=START)
    tracker.note_subscription(START)
    first = _trade(trade_id=10, seconds=10)
    second = _trade(trade_id=12, seconds=20)
    tracker.observe_trade(first)
    tracker.observe_trade(second)
    emitted = list(aggregator.add(first))
    emitted.extend(aggregator.add(second))
    emitted.extend(aggregator.close(START + timedelta(seconds=60)))
    tracker.close(START + timedelta(seconds=60))
    records = classify_intervals(
        tracker,
        emitted,
        ("BTC-USD",),
        (60,),
        start=START,
        end=START + timedelta(seconds=60),
    )
    assert records[0].kind == INCOMPLETE
    assert tracker.gaps[0].status == SUSPECTED


def test_each_product_keeps_its_own_reconnect_arm() -> None:
    tracker = GapTracker()
    tracker.observe_trade(_trade(trade_id=5, product="BTC-USD"))
    tracker.observe_trade(_trade(trade_id=5, product="ETH-USD"))
    tracker.note_interruption(START + timedelta(seconds=20))
    tracker.observe_heartbeat(Heartbeat("ETH-USD", last_trade_id=5))
    tracker.observe_trade(_trade(trade_id=6, seconds=30, product="BTC-USD"))
    tracker.observe_trade(_trade(trade_id=8, seconds=40, product="ETH-USD"))
    eth = [gap for gap in tracker.gaps if gap.product_id == "ETH-USD"]
    btc = [gap for gap in tracker.gaps if gap.product_id == "BTC-USD"]
    assert btc == []
    assert eth[0].status == CONFIRMED
    assert (eth[0].start_id, eth[0].end_id) == (6, 7)


def test_reconnect_time_is_the_session_end_not_the_next_trade() -> None:
    tracker = GapTracker()
    dropped = START + timedelta(seconds=70)
    tracker.note_subscription(START)
    tracker.note_interruption(dropped)
    tracker.note_subscription(START + timedelta(seconds=130))
    tracker.close(START + timedelta(minutes=3))
    records = classify_intervals(
        tracker,
        [],
        ("BTC-USD",),
        (60,),
        start=START,
        end=START + timedelta(minutes=3),
    )
    assert records[1].kind == INTERRUPTED
    assert records[2].kind == PARTIAL
    assert tracker.windows[0].ended == dropped


def test_reconstruction_needs_both_edges_and_ignores_identical_duplicates() -> None:
    preceding = _trade(trade_id=1, seconds=-10)
    following = _trade(trade_id=4, seconds=70)
    first = _trade(trade_id=2, seconds=10, price="10", size="1", provenance="recovered")
    second = _trade(trade_id=3, seconds=20, price="12", size="2", provenance="recovered")
    prints = (first, second)
    assert candle_from_prints("BTC-USD", 60, START, prints) is None
    assert candle_from_prints("BTC-USD", 60, START, prints, preceding=preceding) is None
    assert candle_from_prints("BTC-USD", 60, START, prints, following=following) is None
    duplicated = candle_from_prints(
        "BTC-USD",
        60,
        START,
        prints + (first,),
        preceding=preceding,
        following=following,
    )
    assert duplicated is not None
    assert duplicated.volume == Decimal("3")
    conflict = _trade(trade_id=2, seconds=10, price="99", size="1", provenance="recovered")
    assert (
        candle_from_prints(
            "BTC-USD",
            60,
            START,
            (first, conflict, second),
            preceding=preceding,
            following=following,
        )
        is None
    )
    evicted = TradeDeduper(capacity=2)
    evicted.consider(preceding)
    evicted.consider(first)
    evicted.consider(second)
    assert evicted.get("BTC-USD", 1) is None
    assert (
        candle_from_prints(
            "BTC-USD",
            60,
            START,
            evicted.trades_in("BTC-USD", START, START + timedelta(seconds=60)),
            preceding=evicted.get("BTC-USD", 1),
            following=following,
        )
        is None
    )


def test_closed_recovered_print_does_not_relabel_the_candle() -> None:
    live = _candle(volume="1", provenance="live")
    record = IntervalRecord("BTC-USD", 60, START, "complete", "covered")
    decision = _decisions([record], [], {}, {}, set())[0]
    assert decision.candle is None or decision.candle.provenance != "recovered"
    labeled = _decisions([record], [_observation(live)], {}, {}, {("BTC-USD", 60, START)})
    assert labeled[0].candle is not None
    assert labeled[0].candle.provenance == "recovered"
    untouched = _decisions([record], [_observation(live)], {}, {}, set())
    assert untouched[0].candle is not None
    assert untouched[0].candle.provenance == "live"


def test_a_candle_repair_does_not_resolve_the_trade_gap() -> None:
    tracker = GapTracker()
    tracker.observe_trade(_trade(trade_id=10, seconds=10))
    tracker.observe_trade(_trade(trade_id=14, seconds=40))
    tracker.observe_heartbeat(Heartbeat("BTC-USD", last_trade_id=14))
    tracker.mark("BTC-USD", 11, RESOLVED, "folded into an open bucket")
    _settle_trade_gaps(tracker)
    remaining = [gap for gap in tracker.gaps if gap.start_id == 12]
    assert remaining[0].status == UNRESOLVED
    assert remaining[0].end_id == 13
    assert all(gap.status != RESOLVED or gap.start_id == 11 for gap in tracker.gaps)


def test_quality_command_requires_a_bound() -> None:
    with pytest.raises(SystemExit):
        run(["--product", "BTC-USD"])


def test_no_recover_does_not_call_rest() -> None:
    called = {"n": 0}

    def handler(_request: httpx.Request) -> httpx.Response:
        called["n"] += 1
        return httpx.Response(500, json={"message": "should not be called"})

    asyncio.run(_run_gap(handler, recover=False))
    assert called["n"] == 0


def test_failed_rest_is_reported_and_is_not_a_socket_failure() -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(500, json={"message": "busy"})

    report = asyncio.run(_run_gap(handler, recover=True, max_retries=1))
    assert report.shutdown == "completed"
    assert report.recovery_errors
    assert any(gap.status == UNRESOLVED and gap.start_id == 11 for gap in report.gaps)


def test_slow_rest_does_not_block_the_event_loop() -> None:
    ticks = {"n": 0}

    async def ticker() -> None:
        for _ in range(20):
            ticks["n"] += 1
            await asyncio.sleep(0.02)

    def handler(_request: httpx.Request) -> httpx.Response:
        time.sleep(0.25)
        return httpx.Response(200, json=[])

    async def scenario() -> None:
        asyncio.create_task(ticker())
        run = asyncio.create_task(_run_gap(handler, recover=True, duration=0.6))
        await asyncio.sleep(0.05)
        started = time.monotonic()
        await asyncio.sleep(0.08)
        elapsed = time.monotonic() - started
        seen = ticks["n"]
        await run
        assert elapsed < 0.15
        assert seen >= 2

    asyncio.run(scenario())


def test_repeated_confirmation_does_not_fetch_twice() -> None:
    calls = {"n": 0}

    def handler(_request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        return httpx.Response(200, json=[])

    asyncio.run(_run_gap(handler, recover=True, extra_heartbeats=2))
    assert calls["n"] == 1


def test_quality_gap_notes_are_idempotent(quality_db: str) -> None:
    from marketwatch.quality.gaps import TradeGap

    report = QualityReport(products=("BTC-USD",), granularities=(60,))
    report.gaps = [TradeGap("BTC-USD", 11, 13, "unresolved", detail="still missing")]
    later = START + timedelta(hours=3)
    engine = create_db_engine(quality_db)
    factory = create_session_factory(engine)
    with factory() as session:
        with session.begin():
            save_quality(session, report, detected_at=later)
        report.gaps[0].status = "resolved"
        report.gaps[0].detail = "every id was recovered"
        with session.begin():
            save_quality(session, report, detected_at=later)
        stored = [
            gap
            for gap in list_quality_gaps(session, "BTC-USD")
            if gap.from_trade_id == 11 and gap.to_trade_id == 13
        ]
        assert len(stored) == 1
        assert stored[0].status == "resolved"
        assert stored[0].detail == "every id was recovered"
    engine.dispose()


def test_same_ohlcv_with_different_provenance_is_a_conflict(quality_db: str) -> None:
    from marketwatch.quality.store import record_persist_failure

    stamp = START + timedelta(hours=4)
    live = _candle(volume="1", provenance="live")
    live = Candle(
        product_id=live.product_id,
        timestamp=stamp,
        open=live.open,
        high=live.high,
        low=live.low,
        close=live.close,
        volume=live.volume,
        granularity=live.granularity,
        provenance="live",
    )
    backfill = Candle(
        product_id=live.product_id,
        timestamp=stamp,
        open=live.open,
        high=live.high,
        low=live.low,
        close=live.close,
        volume=live.volume,
        granularity=live.granularity,
        provenance="backfill",
    )
    report = QualityReport(products=("BTC-USD",), granularities=(60,))
    report.decisions = [
        reconcile(
            IntervalRecord("BTC-USD", 60, stamp, "partial", "joined late"), None, None, backfill
        )
    ]
    engine = create_db_engine(quality_db)
    factory = create_session_factory(engine)
    with factory() as session:
        with session.begin():
            insert_candles(session, [live])
        with pytest.raises(CandleConflictError):
            with session.begin():
                save_quality(session, report, detected_at=stamp)
        with session.begin():
            record_persist_failure(session, report, "provenance differs; stored row kept")
        row = session.execute(
            text(
                "SELECT provenance FROM candles c JOIN markets m ON m.id = c.market_id "
                "WHERE m.product_id = 'BTC-USD' AND c.bucket_time = :bucket"
            ),
            {"bucket": stamp},
        ).one()
        assert row.provenance == "live"
        notes = [
            gap
            for gap in list_quality_gaps(session, "BTC-USD")
            if gap.bucket_time is not None and gap.status == "conflict"
        ]
        assert notes
        assert "stored row kept" in (notes[-1].detail or "")
    engine.dispose()


def test_invalid_trade_range_is_rejected(quality_db: str) -> None:
    from marketwatch.database.repository import upsert_quality_gap

    engine = create_db_engine(quality_db)
    factory = create_session_factory(engine)
    with factory() as session:
        with pytest.raises(PersistenceError):
            with session.begin():
                upsert_quality_gap(
                    session,
                    "BTC-USD",
                    kind="trade_id",
                    status="unresolved",
                    detected_at=START,
                    from_trade_id=8,
                    to_trade_id=3,
                )
    engine.dispose()


def _observation(candle: Candle) -> object:
    from marketwatch.aggregation.engine import CandleObservation

    return CandleObservation(candle, "final", 1)


async def _run_gap(
    handler: object,
    *,
    recover: bool,
    max_retries: int = 3,
    extra_heartbeats: int = 0,
    duration: float = 0.4,
) -> QualityReport:
    frames: list[object] = [
        _ack(),
        _match(10, "10", "1"),
        _heartbeat(14),
        *[_heartbeat(14) for _ in range(extra_heartbeats)],
    ]
    feed = CoinbaseTradeFeed(
        ["BTC-USD"],
        connect=_Connect([frames]),
        clock=lambda: START,
        sleep=_no_sleep,
        max_reconnects=0,
        liveness_timeout=5,
    )
    client = CoinbaseRestClient(
        transport=httpx.MockTransport(handler),  # type: ignore[arg-type]
        sleep=lambda _seconds: None,
        max_retries=max_retries,
    )
    try:
        return await watch_quality(
            feed,
            TradeAggregator(["BTC-USD"], [60]),
            clock=lambda: START + timedelta(seconds=20),
            duration=duration,
            client=client,
            recover=recover,
        )
    finally:
        client.close()


def _heartbeat(last_trade_id: int) -> str:
    return json.dumps(
        {
            "type": "heartbeat",
            "last_trade_id": last_trade_id,
            "sequence": last_trade_id,
            "product_id": "BTC-USD",
            "time": "2026-12-13T10:00:20.000000Z",
        }
    )


def _repair_report(product: str, volume: str) -> QualityReport:
    report = QualityReport(products=(product,), granularities=(60,))
    report.decisions = [
        reconcile(
            IntervalRecord(product, 60, START, "partial", "joined late"),
            None,
            None,
            _candle(product=product, volume=volume, provenance="backfill"),
        )
    ]
    return report


async def _reconnect_recovers_trade_2() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=[_rest_row(2, price="11", size="4")])

    connect = _Connect(
        [
            [_ack(), _match(1, "10", "1"), ConnectionClosed(None, None)],
            [_ack(), _match(3, "12", "1", "2026-12-13T10:00:30.000000Z")],
        ]
    )
    feed = CoinbaseTradeFeed(
        ["BTC-USD"],
        connect=connect,
        clock=lambda: START,
        sleep=_no_sleep,
        max_reconnects=1,
        liveness_timeout=5,
    )
    seen: list[Candle] = []

    def on_candle(observation: object) -> None:
        seen.append(observation.candle)  # type: ignore[attr-defined]

    with CoinbaseRestClient(
        transport=httpx.MockTransport(handler), sleep=lambda _s: None
    ) as client:
        report = await watch_quality(
            feed,
            TradeAggregator(["BTC-USD"], [60]),
            clock=lambda: START + timedelta(seconds=40),
            max_events=2,
            client=client,
            on_candle=on_candle,
        )
    assert report.received == 2
    assert report.duplicates == 0
    assert seen[-1].volume == Decimal("6")
    assert any(gap.status == RESOLVED and gap.start_id == 2 for gap in report.gaps)


class _Socket:
    def __init__(self, messages: list[object]) -> None:
        self.messages = list(messages)
        self.closed = False

    async def __aenter__(self) -> _Socket:
        return self

    async def __aexit__(self, *exc: object) -> None:
        self.closed = True

    async def send(self, _data: str) -> None:
        return None

    async def recv(self) -> str:
        if not self.messages:
            await asyncio.Future()
        item = self.messages.pop(0)
        if isinstance(item, BaseException):
            raise item
        return str(item)


class _Connect:
    def __init__(self, sessions: list[list[object]]) -> None:
        self.sessions = [list(session) for session in sessions]

    def __call__(self, _url: str, *, open_timeout: float) -> _Socket:
        return _Socket(self.sessions.pop(0))


async def _no_sleep(_seconds: float) -> None:
    return None


def _accept(deduper: TradeDeduper, trade: Trade) -> Trade:
    assert deduper.consider(trade) == "accepted"
    return trade


def _aggregator() -> TradeAggregator:
    return TradeAggregator(["BTC-USD"], [60], observed_from=START)


def _trade(
    *,
    trade_id: int = 1,
    seconds: int = 10,
    price: str = "10",
    size: str = "1",
    sequence: int | None = None,
    message_type: str = "match",
    provenance: str = "live",
    product: str = "BTC-USD",
) -> Trade:
    when = START + timedelta(seconds=seconds)
    return Trade(
        product_id=product,
        trade_id=trade_id,
        exchange_time=when,
        received_at=when,
        price=Decimal(price),
        size=Decimal(size),
        side="buy",
        sequence=trade_id if sequence is None else sequence,
        message_type=message_type,
        provenance=provenance,
    )


def _candle(
    *,
    product: str = "BTC-USD",
    volume: str = "1",
    provenance: str = "backfill",
) -> Candle:
    return Candle(
        product_id=product,
        timestamp=START,
        open=Decimal("10"),
        high=Decimal("12"),
        low=Decimal("9"),
        close=Decimal("11"),
        volume=Decimal(volume),
        granularity=60,
        provenance=provenance,
    )


def _rest_row(trade_id: int, price: str = "10", size: str = "1") -> dict[str, object]:
    return {
        "time": "2026-12-13T10:00:15.000000Z",
        "trade_id": trade_id,
        "price": price,
        "size": size,
        "side": "buy",
    }


def _ack() -> str:
    return json.dumps(
        {
            "type": "subscriptions",
            "channels": [
                {"name": "matches", "product_ids": ["BTC-USD"]},
                {"name": "heartbeat", "product_ids": ["BTC-USD"]},
            ],
        }
    )


def _match(trade_id: int, price: str, size: str, time: str = "2026-12-13T10:00:10.000000Z") -> str:
    return json.dumps(
        {
            "type": "match",
            "trade_id": trade_id,
            "sequence": trade_id,
            "time": time,
            "product_id": "BTC-USD",
            "size": size,
            "price": price,
            "side": "buy",
        }
    )


@pytest.fixture(scope="module")
def quality_db() -> str:
    _recreate_database(QUALITY_DATABASE)
    url = (
        make_url(ADMIN_URL)
        .set(drivername="postgresql+psycopg", database=QUALITY_DATABASE)
        .render_as_string(hide_password=False)
    )
    previous = os.environ.get("DATABASE_URL")
    os.environ["DATABASE_URL"] = url
    try:
        command.upgrade(Config("alembic.ini"), "head")
    finally:
        if previous is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = previous
    return url


def _recreate_database(name: str) -> None:
    import psycopg

    connection = psycopg.connect(ADMIN_URL, autocommit=True)
    with connection:
        connection.execute(
            """
            SELECT pg_terminate_backend(pid)
            FROM pg_stat_activity
            WHERE datname = %s AND pid <> pg_backend_pid()
            """,
            (name,),
        )
        connection.execute(f'DROP DATABASE IF EXISTS "{name}"')
        connection.execute(f'CREATE DATABASE "{name}"')
