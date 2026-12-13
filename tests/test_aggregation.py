"""Deterministic tests for streaming OHLCV aggregation.

These tests build trades in memory. They do not call Coinbase.
"""

from __future__ import annotations

import asyncio
import json
from dataclasses import fields
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest
from websockets.exceptions import ConnectionClosed

from marketwatch.aggregation.cli import run
from marketwatch.aggregation.engine import TradeAggregator, bucket_start
from marketwatch.aggregation.stream import aggregate_feed
from marketwatch.ingestion.candles import Candle
from marketwatch.ingestion.errors import (
    CandleValidationError,
    FeedConfigError,
    FeedConnectionError,
    FeedProtocolError,
)
from marketwatch.ingestion.feed import CoinbaseTradeFeed
from marketwatch.ingestion.trades import Trade

START = datetime(2026, 12, 13, 10, 0, tzinfo=UTC)
EXCHANGE_TIME = "2026-12-13T10:00:10.000000Z"


def test_live_candle_uses_the_existing_model() -> None:
    candle = Candle(
        product_id="BTC-USD",
        timestamp=START,
        open=Decimal("1"),
        high=Decimal("1"),
        low=Decimal("1"),
        close=Decimal("1"),
        volume=Decimal("1"),
        granularity=60,
        provenance="live",
    )
    assert candle.provenance == "live"
    with pytest.raises(CandleValidationError, match="provenance"):
        Candle(
            product_id=candle.product_id,
            timestamp=candle.timestamp,
            open=candle.open,
            high=candle.high,
            low=candle.low,
            close=candle.close,
            volume=candle.volume,
            granularity=60,
            provenance="repair",
        )


def test_buckets_are_utc_aligned_and_half_open() -> None:
    assert bucket_start(START + timedelta(seconds=59, microseconds=999999), 60) == START
    assert bucket_start(START + timedelta(seconds=60), 60) == START + timedelta(seconds=60)
    assert bucket_start(START + timedelta(minutes=4, seconds=59), 300) == START
    assert bucket_start(START + timedelta(minutes=5), 300) == START + timedelta(minutes=5)


def test_one_trade_sets_every_ohlc_field_to_that_price() -> None:
    aggregator = _aggregator()
    aggregator.add(_trade(price="100.25", size="0.5"))
    observation = aggregator.active()[0]
    candle = observation.candle
    assert observation.status == "active"
    assert candle.open == candle.high == candle.low == candle.close == Decimal("100.25")
    assert candle.volume == Decimal("0.5")
    assert candle.provenance == "live"
    assert candle.timestamp == START
    assert candle.granularity == 60


def test_decimal_volume_and_prices_keep_exact_fractions() -> None:
    aggregator = _aggregator()
    aggregator.add(_trade(price="0.00000001", size="0.00000002", seconds=1))
    aggregator.add(_trade(trade_id=2, price="0.00000003", size="0.00000004", seconds=2))
    candle = aggregator.active()[0].candle
    assert candle.open == Decimal("0.00000001")
    assert candle.close == Decimal("0.00000003")
    assert candle.high == Decimal("0.00000003")
    assert candle.low == Decimal("0.00000001")
    assert candle.volume == Decimal("0.00000006")


def test_several_trades_in_one_minute() -> None:
    aggregator = _aggregator()
    aggregator.add(_trade(trade_id=1, price="10", size="1", seconds=5))
    aggregator.add(_trade(trade_id=2, price="14", size="2", seconds=20))
    aggregator.add(_trade(trade_id=3, price="11", size="4", seconds=40))
    candle = aggregator.active()[0].candle
    assert candle.open == Decimal("10")
    assert candle.high == Decimal("14")
    assert candle.low == Decimal("10")
    assert candle.close == Decimal("11")
    assert candle.volume == Decimal("7")
    assert aggregator.active()[0].trade_count == 3


def test_out_of_order_trades_follow_exchange_time() -> None:
    aggregator = _aggregator()
    aggregator.add(_trade(trade_id=2, price="10", seconds=30))
    aggregator.add(_trade(trade_id=1, price="9", seconds=10))
    aggregator.add(_trade(trade_id=3, price="12", seconds=40))
    candle = aggregator.active()[0].candle
    assert candle.open == Decimal("9")
    assert candle.close == Decimal("12")
    assert candle.high == Decimal("12")
    assert candle.low == Decimal("9")


def test_equal_timestamps_are_ordered_by_trade_id() -> None:
    aggregator = _aggregator()
    aggregator.add(_trade(trade_id=5, price="11", seconds=10))
    aggregator.add(_trade(trade_id=4, price="8", seconds=10))
    candle = aggregator.active()[0].candle
    assert candle.open == Decimal("8")
    assert candle.close == Decimal("11")
    assert candle.low == Decimal("8")
    assert candle.high == Decimal("11")


def test_exact_minute_boundary_belongs_to_the_next_bucket() -> None:
    aggregator = _aggregator()
    aggregator.add(_trade(trade_id=1, price="10", size="1", seconds=10))
    closed = aggregator.add(_trade(trade_id=2, price="12", size="3", seconds=60))
    assert len(closed) == 1
    assert closed[0].status == "final"
    assert closed[0].candle.timestamp == START
    assert closed[0].candle.close == Decimal("10")
    assert closed[0].candle.volume == Decimal("1")
    active = aggregator.active()[0]
    assert active.candle.timestamp == START + timedelta(seconds=60)
    assert active.candle.open == Decimal("12")


def test_empty_minutes_are_not_emitted() -> None:
    aggregator = _aggregator()
    aggregator.add(_trade(seconds=10, price="10"))
    closed = aggregator.add(_trade(trade_id=2, seconds=130, price="11"))
    assert [item.candle.timestamp for item in closed] == [START]
    assert aggregator.active()[0].candle.timestamp == START + timedelta(seconds=120)
    assert all(item.candle.timestamp != START + timedelta(seconds=60) for item in closed)


def test_five_minute_candle_matches_the_one_minute_candles_inside_it() -> None:
    aggregator = _aggregator(granularities=(60, 300))
    prices = [(10, "10", "1"), (70, "12", "2"), (180, "8", "4")]
    closed: list[object] = []
    for trade_id, (seconds, price, size) in enumerate(prices, start=1):
        closed.extend(
            aggregator.add(_trade(trade_id=trade_id, seconds=seconds, price=price, size=size))
        )
    closed.extend(aggregator.add(_trade(trade_id=4, seconds=300, price="11", size="9")))
    one_minute = [item for item in closed if item.candle.granularity == 60]
    five_minute = [item for item in closed if item.candle.granularity == 300]
    assert [item.candle.timestamp for item in one_minute] == [
        START,
        START + timedelta(seconds=60),
        START + timedelta(seconds=180),
    ]
    assert len(five_minute) == 1
    candle = five_minute[0].candle
    assert five_minute[0].status == "final"
    assert candle.timestamp == START
    assert candle.open == Decimal("10")
    assert candle.high == Decimal("12")
    assert candle.low == Decimal("8")
    assert candle.close == Decimal("8")
    assert candle.volume == sum((item.candle.volume for item in one_minute), Decimal("0"))
    assert candle.provenance == "live"


def test_products_do_not_share_candle_state() -> None:
    aggregator = _aggregator(products=("BTC-USD", "ETH-USD"))
    aggregator.add(_trade(product_id="BTC-USD", price="10", size="1"))
    aggregator.add(_trade(product_id="ETH-USD", price="20", size="3", trade_id=2))
    by_product = {item.candle.product_id: item.candle for item in aggregator.active()}
    assert by_product["BTC-USD"].close == Decimal("10")
    assert by_product["BTC-USD"].volume == Decimal("1")
    assert by_product["ETH-USD"].close == Decimal("20")
    assert by_product["ETH-USD"].volume == Decimal("3")


def test_startup_bucket_stays_partial_after_the_minute_ends() -> None:
    aggregator = _aggregator(observed_from=START + timedelta(seconds=30))
    aggregator.add(_trade(seconds=40, price="10"))
    closed = aggregator.advance(START + timedelta(seconds=60))
    assert closed[0].status == "partial"
    assert aggregator.stats.final == 0
    assert aggregator.stats.partial == 1


def test_a_fully_observed_minute_is_final() -> None:
    aggregator = _aggregator(observed_from=START)
    aggregator.add(_trade(seconds=10, price="10", size="2"))
    closed = aggregator.advance(START + timedelta(seconds=60))
    assert closed[0].status == "final"
    assert closed[0].candle.volume == Decimal("2")


def test_shutdown_before_the_bucket_end_is_partial() -> None:
    aggregator = _aggregator(observed_from=START)
    aggregator.add(_trade(seconds=10, price="10"))
    closed = aggregator.close(START + timedelta(seconds=30))
    assert closed[0].status == "partial"
    assert aggregator.active() == ()


def test_late_trade_does_not_change_a_final_candle() -> None:
    aggregator = _aggregator(observed_from=START)
    aggregator.add(_trade(seconds=10, price="10", size="1"))
    closed = aggregator.advance(START + timedelta(minutes=1))
    again = aggregator.add(_trade(trade_id=2, seconds=20, price="99", size="5"))
    assert again == ()
    assert aggregator.stats.late == 1
    assert aggregator.stats.series_rejections == 1
    assert closed[0].candle.volume == Decimal("1")
    assert closed[0].candle.close == Decimal("10")


def test_advancing_one_product_does_not_skip_the_other_products_minute() -> None:
    aggregator = _aggregator(products=("BTC-USD", "ETH-USD"), observed_from=START)
    aggregator.add(_trade(product_id="BTC-USD", seconds=10, price="10"))
    aggregator.add(_trade(product_id="ETH-USD", seconds=10, price="20"))
    aggregator.add(_trade(product_id="BTC-USD", trade_id=2, seconds=61, price="11"))
    aggregator.advance(START + timedelta(seconds=61))
    rejected = aggregator.add(_trade(product_id="ETH-USD", trade_id=3, seconds=62, price="21"))
    assert rejected == ()
    assert aggregator.stats.late == 0
    eth = [item for item in aggregator.active() if item.candle.product_id == "ETH-USD"]
    assert eth[0].candle.timestamp == START + timedelta(seconds=60)
    assert eth[0].candle.open == Decimal("21")
    assert eth[0].candle.granularity == 60


def test_a_trade_for_a_skipped_minute_is_late() -> None:
    aggregator = _aggregator(observed_from=START)
    aggregator.add(_trade(seconds=10, price="10"))
    aggregator.advance(START + timedelta(minutes=3))
    rejected = aggregator.add(_trade(trade_id=2, seconds=70, price="15"))
    assert rejected == ()
    assert aggregator.stats.late == 1
    assert aggregator.stats.series_rejections == 1
    assert aggregator.active() == ()


def test_reconnect_marks_the_open_bucket_partial() -> None:
    aggregator = _aggregator(observed_from=START)
    aggregator.add(_trade(seconds=10, price="10"))
    aggregator.note_interruption()
    closed = aggregator.advance(START + timedelta(seconds=60))
    assert closed[0].status == "partial"


def test_open_bucket_does_not_keep_the_trades() -> None:
    aggregator = _aggregator()
    for trade_id in range(1, 1001):
        aggregator.add(_trade(trade_id=trade_id, seconds=trade_id % 50, price="1", size="0.01"))
    assert len(aggregator._open) == 1
    bucket = next(iter(aggregator._open.values()))
    assert bucket.trades == 1000
    for field in fields(bucket):
        assert not isinstance(getattr(bucket, field.name), (list, dict, set))


def test_non_finite_duration_is_rejected() -> None:
    feed = _feed(ScriptedConnect([[]]))
    aggregator = _aggregator()
    with pytest.raises(FeedConfigError, match="finite"):
        asyncio.run(aggregate_feed(feed, aggregator, duration=float("nan"), clock=lambda: START))


def test_feed_aggregation_closes_the_socket_inside_the_running_loop() -> None:
    asyncio.run(_aggregate_and_assert_closed())


def test_reconnect_during_a_bucket_is_partial_when_the_minute_ends() -> None:
    asyncio.run(_interrupted_bucket_is_partial())


def test_cli_prints_a_partial_candle(capsys: pytest.CaptureFixture[str]) -> None:
    connect = ScriptedConnect([[_match(trade_id=7, price="100.5", size="1.25")]])
    code = run(
        ["--product", "BTC-USD", "--granularity", "60", "--max-events", "1"],
        connect=connect,
        clock=lambda: START + timedelta(seconds=30),
        sleep=_no_sleep,
    )
    assert code == 0
    output = capsys.readouterr().out
    assert "Products: BTC-USD" in output
    assert "Granularities: 60" in output
    assert "Trades: 1" in output
    assert "Partial candles: 1" in output
    assert "Final candles: 0" in output
    assert "Active candles: 0" in output
    assert "Provenance: live" in output
    assert "Shutdown: completed" in output
    assert "status=partial" in output
    assert "open=100.5" in output
    assert "volume=1.25" in output
    assert connect.sockets[0].closed is True


async def _aggregate_and_assert_closed() -> None:
    connect = ScriptedConnect(
        [[_match(trade_id=1, price="10", size="1"), _match(trade_id=2, price="12", size="2")]]
    )
    feed = _feed(connect)
    aggregator = _aggregator(observed_from=START + timedelta(seconds=30))
    stats, observations = await aggregate_feed(
        feed,
        aggregator,
        max_events=2,
        clock=lambda: START + timedelta(seconds=30),
        retain=4,
    )
    assert connect.sockets[0].closed is True
    assert stats.trades == 2
    assert stats.shutdown == "completed"
    assert observations[0].status == "partial"
    assert observations[0].candle.volume == Decimal("3")
    assert observations[0].candle.high == Decimal("12")
    assert observations[0].candle.low == Decimal("10")


async def _interrupted_bucket_is_partial() -> None:
    connect = ScriptedConnect(
        [
            [_match(trade_id=1, price="10", size="1"), ConnectionClosed(None, None)],
            [_match(trade_id=2, price="11", size="1", time="2026-12-13T10:00:40.000000Z")],
        ]
    )
    feed = _feed(connect, max_reconnects=1, sleep=_no_sleep)

    def clock() -> datetime:
        if feed.stats.reconnects:
            return START + timedelta(seconds=60)
        return START + timedelta(seconds=20)

    stats, observations = await aggregate_feed(
        feed,
        _aggregator(),
        max_events=2,
        clock=clock,
        retain=4,
    )
    assert stats.final == 0
    assert stats.partial == 1
    assert observations[0].status == "partial"
    assert observations[0].candle.volume == Decimal("2")
    assert all(socket.closed for socket in connect.sockets)


def test_connection_after_the_bucket_started_is_partial() -> None:
    aggregator = TradeAggregator(["BTC-USD"], [60])
    connected = START + timedelta(seconds=20)
    aggregator.note_session(connected, connected)
    aggregator.add(_trade(seconds=30))
    closed = aggregator.advance(START + timedelta(seconds=60))
    assert closed[0].status == "partial"
    later = aggregator.add(_trade(trade_id=2, seconds=70))
    assert later == ()
    finished = aggregator.advance(START + timedelta(seconds=120))
    assert finished[0].status == "final"
    assert finished[0].candle.timestamp == START + timedelta(seconds=60)


def test_subscription_after_the_bucket_started_is_partial() -> None:
    aggregator = TradeAggregator(["BTC-USD"], [60])
    aggregator.note_session(START, START + timedelta(seconds=25))
    aggregator.add(_trade(seconds=30))
    closed = aggregator.advance(START + timedelta(seconds=60))
    assert closed[0].status == "partial"


def test_reconnect_inside_one_bucket_keeps_the_trades_and_stays_partial() -> None:
    aggregator = _aggregator()
    aggregator.add(_trade(seconds=10, size="1"))
    aggregator.note_gap()
    resumed = START + timedelta(seconds=40)
    aggregator.note_session(resumed, resumed)
    aggregator.add(_trade(trade_id=2, seconds=45, size="4"))
    closed = aggregator.advance(START + timedelta(seconds=60))
    assert closed[0].status == "partial"
    assert closed[0].candle.volume == Decimal("5")


def test_a_bucket_opened_after_a_reconnect_is_partial() -> None:
    aggregator = _aggregator()
    aggregator.add(_trade(seconds=10, size="1"))
    aggregator.note_gap()
    resumed = START + timedelta(seconds=130)
    aggregator.note_session(resumed, resumed)
    aggregator.note_time(resumed)
    closed = aggregator.add(_trade(trade_id=2, seconds=140, size="2"))
    assert closed[0].status == "partial"
    assert closed[0].candle.timestamp == START
    finished = aggregator.advance(START + timedelta(seconds=180))
    assert finished[0].status == "partial"
    assert finished[0].candle.timestamp == START + timedelta(seconds=120)
    assert aggregator.stats.final == 0


def test_reconnect_before_a_products_first_trade_is_partial() -> None:
    aggregator = _aggregator(products=("BTC-USD", "ETH-USD"))
    aggregator.add(_trade(product_id="BTC-USD", seconds=10))
    aggregator.note_gap()
    resumed = START + timedelta(seconds=20)
    aggregator.note_session(resumed, resumed)
    aggregator.add(_trade(product_id="ETH-USD", seconds=30, price="20"))
    closed = aggregator.advance(START + timedelta(seconds=60))
    by_product = {item.candle.product_id: item.status for item in closed}
    assert by_product == {"BTC-USD": "partial", "ETH-USD": "partial"}


def test_last_match_that_predates_the_connection_is_partial() -> None:
    aggregator = _aggregator()
    aggregator.add(_trade(seconds=40, price="10", size="1"))
    aggregator.note_session(START + timedelta(seconds=50), START + timedelta(seconds=50))
    aggregator.add(_trade(trade_id=2, seconds=10, price="8", size="1", message_type="last_match"))
    closed = aggregator.advance(START + timedelta(seconds=60))
    assert closed[0].status == "partial"
    assert closed[0].candle.open == Decimal("8")
    assert closed[0].candle.volume == Decimal("2")


def test_a_trade_late_for_one_minute_is_not_applied_to_five_minutes() -> None:
    aggregator = _aggregator(granularities=(60, 300))
    aggregator.add(_trade(seconds=10, price="10", size="1"))
    minute = aggregator.advance(START + timedelta(seconds=60))
    assert minute[0].candle.granularity == 60
    assert minute[0].status == "final"
    rejected = aggregator.add(_trade(trade_id=2, seconds=20, price="50", size="9"))
    assert rejected == ()
    assert aggregator.stats.late == 1
    assert aggregator.stats.series_rejections == 1
    five = [item for item in aggregator.active() if item.candle.granularity == 300]
    assert five[0].candle.volume == Decimal("1")
    assert five[0].candle.close == Decimal("10")
    closed = aggregator.advance(START + timedelta(seconds=300))
    assert closed[0].candle.volume == Decimal("1")
    both = aggregator.add(_trade(trade_id=3, seconds=30, price="40", size="3"))
    assert both == ()
    assert aggregator.stats.late == 2
    assert aggregator.stats.series_rejections == 3


def test_a_late_first_trade_does_not_open_an_elapsed_bucket() -> None:
    aggregator = _aggregator(products=("BTC-USD", "ETH-USD"))
    aggregator.note_time(START + timedelta(minutes=3))
    assert aggregator.active() == ()
    rejected = aggregator.add(_trade(product_id="ETH-USD", seconds=70, price="20"))
    assert rejected == ()
    assert aggregator.stats.late == 1
    assert aggregator.active() == ()
    opened = aggregator.add(_trade(product_id="ETH-USD", trade_id=2, seconds=180, price="21"))
    assert opened == ()
    assert aggregator.active()[0].candle.timestamp == START + timedelta(minutes=3)
    assert aggregator.active()[0].candle.product_id == "ETH-USD"


def test_idle_and_active_markets_follow_the_same_clock() -> None:
    aggregator = _aggregator(products=("BTC-USD", "ETH-USD"))
    aggregator.add(_trade(product_id="BTC-USD", seconds=10, size="1"))
    aggregator.note_time(START + timedelta(minutes=3))
    closed = aggregator.advance(START + timedelta(minutes=3))
    assert [item.candle.product_id for item in closed] == ["BTC-USD"]
    assert aggregator.active() == ()
    late = aggregator.add(_trade(product_id="ETH-USD", seconds=70))
    assert late == ()
    assert aggregator.stats.late == 1
    current = aggregator.add(_trade(product_id="BTC-USD", trade_id=3, seconds=180, size="2"))
    assert current == ()
    assert aggregator.active()[0].candle.timestamp == START + timedelta(minutes=3)
    assert all(item.candle.timestamp != START + timedelta(minutes=1) for item in closed)


def test_watermark_moves_forward_when_nothing_is_open() -> None:
    aggregator = _aggregator()
    aggregator.note_time(START + timedelta(minutes=3))
    assert aggregator.active() == ()
    rejected = aggregator.add(_trade(seconds=10))
    assert rejected == ()
    assert aggregator.stats.late == 1
    opened = aggregator.add(_trade(trade_id=2, seconds=180))
    assert opened == ()
    assert aggregator.active()[0].candle.timestamp == START + timedelta(minutes=3)


def test_a_trade_on_the_boundary_opens_the_next_bucket() -> None:
    aggregator = _aggregator()
    aggregator.note_time(START + timedelta(seconds=60))
    late = aggregator.add(_trade(seconds=59))
    assert late == ()
    assert aggregator.stats.late == 1
    opened = aggregator.add(_trade(trade_id=2, seconds=60, price="11"))
    assert opened == ()
    assert aggregator.active()[0].candle.timestamp == START + timedelta(seconds=60)
    assert aggregator.active()[0].candle.open == Decimal("11")


def test_default_retention_does_not_keep_emitted_candles() -> None:
    asyncio.run(_retention_keeps_only_the_requested_tail())


def test_bounded_completion_closes_the_socket_and_marks_completed() -> None:
    asyncio.run(_bounded_completion())


def test_cancellation_is_interrupted_and_closes_the_socket() -> None:
    asyncio.run(_cancellation_is_interrupted())


def test_connection_failure_is_not_marked_completed() -> None:
    asyncio.run(_connection_failure_keeps_its_status())


def test_protocol_failure_is_not_marked_completed() -> None:
    asyncio.run(_protocol_failure_keeps_its_status())


def test_consumer_exception_is_not_replaced_or_marked_completed() -> None:
    asyncio.run(_consumer_exception_is_preserved())


def test_socket_close_crossing_a_boundary_does_not_finalize_the_bucket() -> None:
    asyncio.run(_close_does_not_finalize())


def test_a_delayed_session_does_not_inherit_process_start() -> None:
    asyncio.run(_delayed_session_stays_partial())


def test_reconnect_across_buckets_does_not_finalize_the_new_bucket() -> None:
    asyncio.run(_reconnect_across_buckets_is_partial())


def test_retain_must_be_a_non_negative_integer() -> None:
    feed = _feed(ScriptedConnect([[]]))
    aggregator = _aggregator()
    with pytest.raises(FeedConfigError, match="retain"):
        asyncio.run(
            aggregate_feed(
                feed,
                aggregator,
                max_events=1,
                clock=lambda: START,
                retain=True,  # type: ignore[arg-type]
            )
        )


async def _retention_keeps_only_the_requested_tail() -> None:
    messages = [
        _match(trade_id=1, time="2026-12-13T10:00:10.000000Z"),
        _match(trade_id=2, time="2026-12-13T10:01:10.000000Z"),
        _match(trade_id=3, time="2026-12-13T10:02:10.000000Z"),
    ]
    seen: list[object] = []
    feed = _feed(ScriptedConnect([messages]))
    stats, kept = await aggregate_feed(
        feed,
        TradeAggregator(["BTC-USD"], [60]),
        max_events=3,
        clock=lambda: START,
        on_candle=seen.append,
    )
    assert kept == ()
    assert len(seen) == 3
    assert stats.trades == 3

    again: list[object] = []
    retained_feed = _feed(ScriptedConnect([list(messages)]))
    _stats, tail = await aggregate_feed(
        retained_feed,
        TradeAggregator(["BTC-USD"], [60]),
        max_events=3,
        clock=lambda: START,
        on_candle=again.append,
        retain=2,
    )
    assert len(again) == 3
    assert [item.candle.timestamp for item in tail] == [  # type: ignore[attr-defined]
        START + timedelta(seconds=60),
        START + timedelta(seconds=120),
    ]


async def _bounded_completion() -> None:
    connect = ScriptedConnect([[_ack(), _match()]])
    feed = _feed(connect)
    aggregator = TradeAggregator(["BTC-USD"], [60])
    stats, _observations = await aggregate_feed(
        feed,
        aggregator,
        max_events=1,
        clock=lambda: START + timedelta(seconds=30),
        retain=2,
    )
    assert stats.shutdown == "completed"
    assert feed.stats.shutdown == "completed"
    assert connect.sockets[0].closed is True
    assert stats.partial == 1
    assert stats.final == 0


async def _cancellation_is_interrupted() -> None:
    connect = ScriptedConnect([[]])
    feed = _feed(connect)
    aggregator = TradeAggregator(["BTC-USD"], [60])
    task = asyncio.create_task(aggregate_feed(feed, aggregator, clock=lambda: START))
    for _ in range(100):
        if connect.sockets and connect.sockets[0].waiting.is_set():
            break
        await asyncio.sleep(0)
    else:
        raise AssertionError("socket did not start waiting")
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert feed.stats.shutdown == "interrupted"
    assert aggregator.stats.shutdown == "interrupted"
    assert connect.sockets[0].closed is True


async def _connection_failure_keeps_its_status() -> None:
    connect = ScriptedConnect([[ConnectionClosed(None, None)]])
    feed = _feed(connect, max_reconnects=0)
    aggregator = TradeAggregator(["BTC-USD"], [60])
    with pytest.raises(FeedConnectionError):
        await aggregate_feed(feed, aggregator, clock=lambda: START)
    assert feed.stats.shutdown == "reconnects_exhausted"
    assert aggregator.stats.shutdown == "reconnects_exhausted"
    assert connect.sockets[0].closed is True


async def _protocol_failure_keeps_its_status() -> None:
    connect = ScriptedConnect([['{"type": "error", "message": "Failed to subscribe"}']])
    feed = _feed(connect)
    aggregator = TradeAggregator(["BTC-USD"], [60])
    with pytest.raises(FeedProtocolError):
        await aggregate_feed(feed, aggregator, clock=lambda: START)
    assert feed.stats.shutdown == "rejected_by_exchange"
    assert aggregator.stats.shutdown == "rejected_by_exchange"
    assert connect.sockets[0].closed is True


async def _consumer_exception_is_preserved() -> None:
    connect = ScriptedConnect(
        [
            [
                _match(trade_id=1, time="2026-12-13T10:00:10.000000Z"),
                _match(trade_id=2, time="2026-12-13T10:01:10.000000Z"),
            ]
        ]
    )
    feed = _feed(connect)

    def on_candle(observation: object) -> None:
        timestamp = observation.candle.timestamp  # type: ignore[attr-defined]
        if timestamp == START:
            raise RuntimeError("consumer failed")
        raise RuntimeError("cleanup failed")

    aggregator = TradeAggregator(["BTC-USD"], [60])
    with pytest.raises(RuntimeError, match="consumer failed"):
        await aggregate_feed(
            feed,
            aggregator,
            max_events=2,
            clock=lambda: START,
            on_candle=on_candle,
        )
    assert aggregator.stats.shutdown == "failed"
    assert feed.stats.shutdown == "failed"
    assert connect.sockets[0].closed is True


async def _close_does_not_finalize() -> None:
    phase = {"stage": "open"}

    class BoundarySocket(FakeSocket):
        async def __aexit__(self, *exc_info: object) -> None:
            phase["stage"] = "closing"
            await super().__aexit__(*exc_info)

    class BoundaryConnect:
        def __init__(self) -> None:
            self.sockets = [BoundarySocket([_ack(), _match()])]

        def __call__(self, url: str, *, open_timeout: float) -> BoundarySocket:
            return self.sockets[0]

    def agg_clock() -> datetime:
        if phase["stage"] == "closing":
            return START + timedelta(seconds=60)
        return START

    connect = BoundaryConnect()
    feed = _feed(connect)
    aggregator = TradeAggregator(["BTC-USD"], [60])
    stats, observations = await aggregate_feed(
        feed,
        aggregator,
        max_events=1,
        clock=agg_clock,
        retain=2,
    )
    assert connect.sockets[0].closed is True
    assert stats.shutdown == "completed"
    assert observations[0].status == "partial"
    assert stats.final == 0
    assert feed.stats.session_started_at == START
    assert feed.stats.subscribed_at == START


async def _delayed_session_stays_partial() -> None:
    connected = START + timedelta(seconds=40)
    calls = {"n": 0}

    def agg_clock() -> datetime:
        calls["n"] += 1
        if calls["n"] >= 3:
            return START + timedelta(seconds=70)
        return connected

    connect = ScriptedConnect([[_ack(), _match()]])
    feed = _feed(connect, clock=lambda: connected)
    aggregator = TradeAggregator(["BTC-USD"], [60], observed_from=START)
    stats, observations = await aggregate_feed(
        feed,
        aggregator,
        max_events=1,
        clock=agg_clock,
        retain=2,
    )
    assert feed.stats.session_started_at == connected
    assert feed.stats.subscribed_at == connected
    assert observations[0].status == "partial"
    assert stats.final == 0
    assert stats.shutdown == "completed"


async def _reconnect_across_buckets_is_partial() -> None:
    resumed = START + timedelta(seconds=130)
    ended = START + timedelta(seconds=190)
    connect = ScriptedConnect(
        [
            [_ack(), _match(trade_id=1, size="1"), ConnectionClosed(None, None)],
            [
                _ack(),
                _match(trade_id=2, price="12", size="2", time="2026-12-13T10:02:20.000000Z"),
            ],
        ]
    )
    holder: list[CoinbaseTradeFeed] = []

    def feed_clock() -> datetime:
        if holder[0].stats.reconnects:
            return resumed
        return START

    feed = _feed(connect, max_reconnects=1, sleep=_no_sleep, clock=feed_clock)
    holder.append(feed)
    progress = {"n": 0}

    def agg_clock() -> datetime:
        if feed.stats.reconnects == 0:
            return START + timedelta(seconds=20)
        progress["n"] += 1
        if progress["n"] >= 3:
            return ended
        return resumed

    aggregator = TradeAggregator(["BTC-USD"], [60], observed_from=START)
    stats, observations = await aggregate_feed(
        feed,
        aggregator,
        max_events=2,
        clock=agg_clock,
        retain=4,
    )
    assert stats.final == 0
    assert stats.partial == 2
    assert [item.candle.timestamp for item in observations] == [
        START,
        START + timedelta(seconds=120),
    ]
    assert all(item.status == "partial" for item in observations)
    assert all(socket.closed for socket in connect.sockets)


class FakeSocket:
    def __init__(self, messages: list[object]) -> None:
        self.messages = list(messages)
        self.sent: list[str] = []
        self.closed = False
        self.waiting = asyncio.Event()

    async def __aenter__(self) -> FakeSocket:
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        self.closed = True

    async def send(self, data: str) -> None:
        self.sent.append(data)

    async def recv(self) -> str:
        if not self.messages:
            self.waiting.set()
            await asyncio.Future()
        item = self.messages.pop(0)
        if isinstance(item, BaseException):
            raise item
        return str(item)


class ScriptedConnect:
    def __init__(self, sessions: list[list[object]]) -> None:
        self.sessions = [list(session) for session in sessions]
        self.sockets: list[FakeSocket] = []

    def __call__(self, url: str, *, open_timeout: float) -> FakeSocket:
        socket = FakeSocket(self.sessions.pop(0))
        self.sockets.append(socket)
        return socket


async def _no_sleep(_seconds: float) -> None:
    return None


def _aggregator(
    *,
    products: tuple[str, ...] = ("BTC-USD",),
    granularities: tuple[int, ...] = (60,),
    observed_from: datetime = START,
) -> TradeAggregator:
    return TradeAggregator(products, granularities, observed_from=observed_from)


def _feed(connect: ScriptedConnect, **kwargs: object) -> CoinbaseTradeFeed:
    options = {
        "connect": connect,
        "clock": lambda: START,
        "rng": None,
        "liveness_timeout": 5,
        "max_reconnects": 0,
    }
    options.update(kwargs)
    return CoinbaseTradeFeed(["BTC-USD"], **options)  # type: ignore[arg-type]


def _trade(
    *,
    product_id: str = "BTC-USD",
    trade_id: int = 1,
    price: str = "100",
    size: str = "1",
    seconds: int = 10,
    side: str = "buy",
    message_type: str = "match",
) -> Trade:
    when = START + timedelta(seconds=seconds)
    return Trade(
        product_id=product_id,
        trade_id=trade_id,
        exchange_time=when,
        received_at=when,
        price=Decimal(price),
        size=Decimal(size),
        side=side,
        sequence=trade_id,
        message_type=message_type,
    )


def _ack(product: str = "BTC-USD") -> str:
    return json.dumps(
        {
            "type": "subscriptions",
            "channels": [
                {"name": "matches", "product_ids": [product]},
                {"name": "heartbeat", "product_ids": [product]},
            ],
        }
    )


def _match(
    *,
    trade_id: int = 1,
    price: str = "100",
    size: str = "1",
    time: str = EXCHANGE_TIME,
) -> str:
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
