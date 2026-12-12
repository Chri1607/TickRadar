"""Deterministic tests for the Coinbase live trade feed.

Sockets are in-process fakes. These tests do not call Coinbase.
"""

from __future__ import annotations

import asyncio
import json
import random
import time
from datetime import UTC, datetime
from decimal import Decimal

import pytest
from websockets.exceptions import ConnectionClosed, InvalidHandshake, InvalidURI

from marketwatch.ingestion.errors import (
    FeedConfigError,
    FeedConnectionError,
    FeedProtocolError,
    TradeValidationError,
)
from marketwatch.ingestion.feed import CoinbaseTradeFeed, collect_trades
from marketwatch.ingestion.live import run
from marketwatch.ingestion.trades import (
    Trade,
    build_subscribe_message,
    parse_feed_message,
)

RECEIVED = datetime(2026, 12, 12, 18, 0, tzinfo=UTC)
EXCHANGE_TIME = "2014-11-07T08:19:27.028459Z"


class NoJitter(random.Random):
    def uniform(self, a: float, b: float) -> float:
        return 0.0


class FakeSocket:
    def __init__(self, messages: list[object]) -> None:
        self.messages = list(messages)
        self.sent: list[dict[str, object]] = []
        self.closed = False
        self.waiting = asyncio.Event()

    async def __aenter__(self) -> FakeSocket:
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        self.closed = True

    async def send(self, data: str) -> None:
        self.sent.append(json.loads(data))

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


class BlockingSend(FakeSocket):
    async def send(self, data: str) -> None:
        self.sent.append(json.loads(data))
        await asyncio.Future()


class BlockingSendConnect:
    def __init__(self) -> None:
        self.socket = BlockingSend([])

    def __call__(self, url: str, *, open_timeout: float) -> BlockingSend:
        return self.socket


class RaisingConnect:
    def __init__(self, error: BaseException) -> None:
        self.error = error
        self.calls = 0

    def __call__(self, url: str, *, open_timeout: float) -> RaisingConnect:
        self.calls += 1
        return self

    async def __aenter__(self) -> RaisingConnect:
        raise self.error

    async def __aexit__(self, *exc_info: object) -> None:
        return None


class HangingConnect:
    def __init__(self) -> None:
        self.entered = False

    def __call__(self, url: str, *, open_timeout: float) -> HangingConnect:
        return self

    async def __aenter__(self) -> HangingConnect:
        self.entered = True
        await asyncio.Future()
        return self

    async def __aexit__(self, *exc_info: object) -> None:
        return None


def _ack(*products: str) -> str:
    names = list(products) or ["BTC-USD"]
    return json.dumps(
        {
            "type": "subscriptions",
            "channels": [
                {"name": "matches", "product_ids": names},
                {"name": "heartbeat", "product_ids": names},
            ],
        }
    )


def _match(
    *,
    message_type: str = "match",
    product_id: str = "BTC-USD",
    trade_id: int = 10,
    sequence: int = 50,
    price: str = "400.23",
    size: str = "5.23512",
    side: str = "sell",
    time: str = EXCHANGE_TIME,
) -> str:
    return json.dumps(
        {
            "type": message_type,
            "trade_id": trade_id,
            "sequence": sequence,
            "maker_order_id": "ac928c66-ca53-498f-9c13-a110027a60e8",
            "taker_order_id": "132fb6ae-456b-4654-b4e0-d681ac05cea1",
            "time": time,
            "product_id": product_id,
            "size": size,
            "price": price,
            "side": side,
        }
    )


def test_subscribe_message_requests_matches_and_heartbeat() -> None:
    message = build_subscribe_message(["ETH-USD", "BTC-USD", "ETH-USD"])
    assert message == {
        "type": "subscribe",
        "product_ids": ["ETH-USD", "BTC-USD"],
        "channels": ["matches", "heartbeat"],
    }


def test_subscribe_message_rejects_an_unknown_product() -> None:
    with pytest.raises(FeedConfigError, match="SOL-USD"):
        build_subscribe_message(["SOL-USD"])


def test_valid_match_keeps_decimal_precision_and_utc() -> None:
    trade = _parse(_match(price="400.23000001", size="0.01000002"))
    assert isinstance(trade, Trade)
    assert trade.price == Decimal("400.23000001")
    assert trade.size == Decimal("0.01000002")
    assert trade.exchange_time == datetime(2014, 11, 7, 8, 19, 27, 28459, tzinfo=UTC)
    assert trade.received_at == RECEIVED
    assert trade.exchange_time != trade.received_at
    assert trade.side == "sell"
    assert trade.sequence == 50
    assert trade.trade_id == 10
    assert trade.provenance == "live"
    assert trade.message_type == "match"


def test_last_match_is_a_trade_and_not_a_candle() -> None:
    trade = _parse(_match(message_type="last_match"))
    assert isinstance(trade, Trade)
    assert trade.message_type == "last_match"
    with pytest.raises(TradeValidationError, match="live"):
        Trade(
            product_id=trade.product_id,
            trade_id=trade.trade_id,
            exchange_time=trade.exchange_time,
            received_at=trade.received_at,
            price=trade.price,
            size=trade.size,
            side=trade.side,
            sequence=trade.sequence,
            message_type=trade.message_type,
            provenance="backfill",
        )


@pytest.mark.parametrize(
    "raw",
    [
        "",
        "not-json",
        "null",
        "[]",
        "{}",
        '{"type": "match"}',
        _match(price="0"),
        _match(price="-1"),
        _match(size="0"),
        _match(side="ask"),
        _match(time="2014-11-07T08:19:27"),
        _match(time="2014-11-07T08:19:27+01:00"),
        _match(product_id="SOL-USD"),
        _match().replace('"trade_id": 10', '"trade_id": true'),
    ],
)
def test_malformed_trades_are_rejected(raw: str) -> None:
    with pytest.raises(TradeValidationError):
        parse_feed_message(raw, received_at=RECEIVED)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("product_id", ["BTC-USD"]),
        ("product_id", {"id": "BTC-USD"}),
        ("product_id", None),
        ("product_id", 1),
        ("side", ["sell"]),
        ("side", {"maker": "sell"}),
        ("side", None),
        ("side", 1),
    ],
)
def test_non_string_trade_fields_are_rejected(field: str, value: object) -> None:
    payload = json.loads(_match())
    payload[field] = value
    with pytest.raises(TradeValidationError):
        parse_feed_message(json.dumps(payload), received_at=RECEIVED)


@pytest.mark.parametrize(
    "raw",
    [
        '{"type": "subscriptions"}',
        '{"type": "subscriptions", "channels": []}',
        '{"type": "subscriptions", "channels": ["matches"]}',
        (
            '{"type": "subscriptions", "channels": '
            '[{"name": ["matches"], "product_ids": ["BTC-USD"]}]}'
        ),
        '{"type": "subscriptions", "channels": [{"name": "matches", "product_ids": [1]}]}',
        '{"type": "subscriptions", "channels": [{"name": "matches"}]}',
    ],
)
def test_incomplete_subscription_confirmations_are_rejected(raw: str) -> None:
    with pytest.raises(TradeValidationError):
        parse_feed_message(raw, received_at=RECEIVED, products=["BTC-USD"])


def test_control_messages_are_ignored_and_exchange_errors_fail_the_session() -> None:
    heartbeat = parse_feed_message(
        json.dumps(
            {
                "type": "heartbeat",
                "sequence": 90,
                "last_trade_id": 20,
                "product_id": "BTC-USD",
                "time": EXCHANGE_TIME,
            }
        ),
        received_at=RECEIVED,
    )
    subscription = parse_feed_message(_ack(), received_at=RECEIVED)
    ticker = parse_feed_message('{"type": "ticker", "product_id": "BTC-USD"}', received_at=RECEIVED)
    assert heartbeat.role == "heartbeat"
    assert subscription.role == "subscription"
    assert ticker.role == "unsupported"
    with pytest.raises(FeedProtocolError, match="Failed to subscribe"):
        parse_feed_message(
            '{"type": "error", "message": "Failed to subscribe", "reason": "bad channel"}',
            received_at=RECEIVED,
        )


def test_feed_yields_a_trade_and_counts_ignored_and_rejected_frames() -> None:
    connect = ScriptedConnect(
        [
            [
                _ack(),
                json.dumps(
                    {
                        "type": "heartbeat",
                        "sequence": 1,
                        "last_trade_id": 0,
                        "product_id": "BTC-USD",
                        "time": EXCHANGE_TIME,
                    }
                ),
                '{"type": "ticker"}',
                "{",
                _match(product_id="SOL-USD"),
                _match(trade_id=10, sequence=50),
                _match(trade_id=12, sequence=80),
                _match(trade_id=12, sequence=80),
            ]
        ]
    )
    stats, sample = asyncio.run(
        collect_trades(
            _feed(connect, liveness_timeout=5),
            max_events=3,
        )
    )
    assert stats.trades == 3
    assert stats.ignored == 3
    assert stats.rejected == 2
    assert stats.subscribed is True
    assert stats.trade_id_gaps == 1
    assert stats.out_of_order == 1
    assert stats.shutdown == "completed"
    assert [trade.trade_id for trade in sample] == [10, 12, 12]
    assert connect.sockets[0].closed is True
    assert connect.sockets[0].sent[0]["channels"] == ["matches", "heartbeat"]


def test_reconnect_resubscribes_with_backoff_then_stops_at_the_bound() -> None:
    sleeps: list[float] = []

    async def record_sleep(seconds: float) -> None:
        sleeps.append(seconds)

    connect = ScriptedConnect(
        [
            [ConnectionClosed(None, None)],
            [ConnectionClosed(None, None)],
            [_ack(), _match()],
        ]
    )
    stats, _sample = asyncio.run(
        collect_trades(
            _feed(connect, sleep=record_sleep, max_reconnects=2),
            max_events=1,
        )
    )
    assert sleeps == [0.5, 1.0]
    assert stats.reconnects == 2
    assert stats.trades == 1
    assert len(connect.sockets) == 3
    assert all(socket.sent[0]["type"] == "subscribe" for socket in connect.sockets)
    assert all(socket.closed for socket in connect.sockets)


def test_backoff_is_capped() -> None:
    feed = _feed(ScriptedConnect([[]]), backoff_seconds=5, backoff_cap_seconds=8)
    assert feed._backoff(0) == 5
    assert feed._backoff(2) == 8


def test_reconnect_bound_is_exhausted_without_a_loop() -> None:
    connect = ScriptedConnect([[ConnectionClosed(None, None)]])
    feed = _feed(connect, max_reconnects=0)
    with pytest.raises(FeedConnectionError, match="0 reconnects"):
        asyncio.run(collect_trades(feed, max_events=1))
    assert feed.stats.shutdown == "reconnects_exhausted"
    assert len(connect.sockets) == 1


def test_exchange_error_is_not_retried() -> None:
    connect = ScriptedConnect(
        [
            ['{"type": "error", "message": "Failed to subscribe"}'],
            [_ack(), _match()],
        ]
    )
    feed = _feed(connect, max_reconnects=5)
    with pytest.raises(FeedProtocolError, match="Failed to subscribe"):
        asyncio.run(collect_trades(feed, max_events=1))
    assert len(connect.sockets) == 1
    assert connect.sockets[0].closed is True
    assert feed.stats.shutdown == "rejected_by_exchange"


def test_liveness_timeout_is_retryable() -> None:
    connect = ScriptedConnect([[], [_ack(), _match()]])
    stats, _sample = asyncio.run(
        collect_trades(
            _feed(connect, liveness_timeout=0.05, max_reconnects=1),
            max_events=1,
        )
    )
    assert stats.reconnects == 1
    assert stats.trades == 1


def test_duration_stops_while_the_socket_is_quiet() -> None:
    asyncio.run(_duration_closes_before_return())


def test_cancellation_during_receive_closes_the_socket() -> None:
    asyncio.run(_cancel_during_receive())


def test_cancellation_during_backoff_does_not_open_another_socket() -> None:
    asyncio.run(_cancel_during_backoff())


def test_cancellation_during_connect_is_not_retried() -> None:
    asyncio.run(_cancel_during_connect())


def test_cli_prints_a_bounded_summary(capsys: pytest.CaptureFixture[str]) -> None:
    connect = ScriptedConnect([[_ack("BTC-USD", "ETH-USD"), _match(), _match(trade_id=11)]])
    code = run(
        ["--product", "BTC-USD", "--product", "ETH-USD", "--max-events", "1"],
        connect=connect,
        clock=lambda: RECEIVED,
        rng=NoJitter(),
    )
    assert code == 0
    output = capsys.readouterr().out
    assert "Products: BTC-USD, ETH-USD" in output
    assert "Subscription: confirmed" in output
    assert "Trades: 1" in output
    assert "Shutdown: completed" in output
    assert "price=400.23" in output
    assert "provenance=live" in output
    assert connect.sockets[0].sent[0]["product_ids"] == ["BTC-USD", "ETH-USD"]


def test_bad_field_type_is_rejected_and_the_next_trade_is_kept() -> None:
    asyncio.run(_bad_field_then_valid_trade())


def test_socket_is_closed_before_collection_returns() -> None:
    asyncio.run(_closed_on_event_limit())
    asyncio.run(_closed_on_duration())
    asyncio.run(_closed_on_exchange_error())


def test_trade_id_high_water_mark_does_not_move_backward() -> None:
    asyncio.run(_high_water_mark())


def test_duration_bounds_connect_subscribe_receive_and_backoff() -> None:
    asyncio.run(_deadline_during_connect())
    asyncio.run(_deadline_during_subscribe())
    asyncio.run(_deadline_during_receive())
    asyncio.run(_deadline_during_backoff())


def test_connect_timeout_is_retryable_until_the_bound() -> None:
    asyncio.run(_connect_timeout_then_trade())


def test_handshake_failure_is_reported_and_not_retried_past_the_bound() -> None:
    asyncio.run(_handshake_failure())


def test_invalid_websocket_address_is_not_retried() -> None:
    asyncio.run(_invalid_address())


def test_empty_subscription_does_not_confirm_the_session() -> None:
    asyncio.run(_empty_subscription())


def test_a_trade_can_arrive_before_subscription_confirmation() -> None:
    asyncio.run(_trade_before_subscription())


def test_subscription_confirmation_is_cleared_on_reconnect() -> None:
    asyncio.run(_subscription_cleared_until_the_next_ack())


def test_unrequested_product_is_rejected() -> None:
    asyncio.run(_unrequested_product())


@pytest.mark.parametrize(
    "value",
    [float("nan"), float("inf"), float("-inf")],
)
def test_non_finite_durations_and_timeouts_are_rejected(value: float) -> None:
    with pytest.raises(FeedConfigError, match="finite"):
        CoinbaseTradeFeed(["BTC-USD"], connect_timeout=value)
    with pytest.raises(FeedConfigError, match="finite"):
        CoinbaseTradeFeed(["BTC-USD"], liveness_timeout=value)
    with pytest.raises(FeedConfigError, match="finite"):
        CoinbaseTradeFeed(["BTC-USD"], backoff_seconds=value)
    with pytest.raises(FeedConfigError, match="finite"):
        CoinbaseTradeFeed(["BTC-USD"], backoff_cap_seconds=value)
    feed = _feed(ScriptedConnect([[]]))
    with pytest.raises(FeedConfigError, match="finite"):
        asyncio.run(collect_trades(feed, duration=value))


def test_cli_reports_an_exchange_rejection(capsys: pytest.CaptureFixture[str]) -> None:
    connect = ScriptedConnect([['{"type": "error", "message": "Failed to subscribe"}']])
    with pytest.raises(FeedProtocolError):
        run(["--product", "ETH-USD", "--max-events", "1"], connect=connect, clock=lambda: RECEIVED)
    output = capsys.readouterr().out
    assert "Shutdown: rejected_by_exchange" in output
    assert "Trades: 0" in output


async def _cancel_during_receive() -> None:
    connect = ScriptedConnect([[]])
    feed = _feed(connect)
    task = asyncio.create_task(collect_trades(feed, max_events=1))
    await _wait_until(lambda: bool(connect.sockets))
    await asyncio.wait_for(connect.sockets[0].waiting.wait(), 1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert connect.sockets[0].closed is True


async def _cancel_during_backoff() -> None:
    started = asyncio.Event()

    async def hang_sleep(_seconds: float) -> None:
        started.set()
        await asyncio.Future()

    connect = ScriptedConnect([[ConnectionClosed(None, None)], [_match()]])
    feed = _feed(connect, sleep=hang_sleep, max_reconnects=3)
    task = asyncio.create_task(collect_trades(feed, max_events=1))
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert len(connect.sockets) == 1
    assert connect.sockets[0].closed is True


async def _cancel_during_connect() -> None:
    connect = HangingConnect()
    feed = CoinbaseTradeFeed(["BTC-USD"], connect=connect, clock=lambda: RECEIVED, rng=NoJitter())
    task = asyncio.create_task(collect_trades(feed, max_events=1))
    await _wait_until(lambda: connect.entered)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert feed.stats.reconnects == 0


async def _duration_closes_before_return() -> None:
    connect = ScriptedConnect([[_ack()]])
    stats, sample = await collect_trades(_feed(connect, liveness_timeout=30), duration=0.2)
    assert stats.trades == 0
    assert stats.subscribed is True
    assert sample == ()
    assert stats.shutdown == "completed"
    assert connect.sockets[0].closed is True


async def _bad_field_then_valid_trade() -> None:
    payload = json.loads(_match())
    payload["product_id"] = ["BTC-USD"]
    payload["side"] = {"maker": "sell"}
    connect = ScriptedConnect([[json.dumps(payload), _match(trade_id=11)]])
    stats, sample = await collect_trades(_feed(connect), max_events=1)
    assert stats.rejected == 1
    assert stats.trades == 1
    assert stats.shutdown == "completed"
    assert sample[0].trade_id == 11
    assert connect.sockets[0].closed is True


async def _closed_on_event_limit() -> None:
    connect = ScriptedConnect([[_ack(), _match()]])
    stats, _sample = await collect_trades(_feed(connect), max_events=1)
    assert stats.shutdown == "completed"
    assert connect.sockets[0].closed is True


async def _closed_on_duration() -> None:
    connect = ScriptedConnect([[_ack()]])
    stats, _sample = await collect_trades(_feed(connect, liveness_timeout=30), duration=0.15)
    assert stats.shutdown == "completed"
    assert connect.sockets[0].closed is True


async def _closed_on_exchange_error() -> None:
    connect = ScriptedConnect([['{"type": "error", "message": "Failed to subscribe"}']])
    feed = _feed(connect)
    with pytest.raises(FeedProtocolError):
        await collect_trades(feed, max_events=1)
    assert connect.sockets[0].closed is True
    assert feed.stats.shutdown == "rejected_by_exchange"


async def _high_water_mark() -> None:
    connect = ScriptedConnect(
        [
            [
                _ack(),
                _match(trade_id=10),
                _match(trade_id=12),
                _match(trade_id=10),
                _match(trade_id=13),
            ]
        ]
    )
    feed = _feed(connect)
    stats, _sample = await collect_trades(feed, max_events=4)
    assert stats.trade_id_gaps == 1
    assert stats.out_of_order == 1
    assert feed._last_trade_id["BTC-USD"] == 13


async def _deadline_during_connect() -> None:
    connect = HangingConnect()
    feed = CoinbaseTradeFeed(
        ["BTC-USD"],
        connect=connect,
        clock=lambda: RECEIVED,
        rng=NoJitter(),
        connect_timeout=5,
    )
    started = time.monotonic()
    stats, sample = await collect_trades(feed, duration=0.15)
    assert time.monotonic() - started < 1
    assert connect.entered is True
    assert stats.reconnects == 0
    assert stats.trades == 0
    assert sample == ()
    assert stats.shutdown == "completed"


async def _deadline_during_subscribe() -> None:
    connect = BlockingSendConnect()
    feed = _feed(connect, connect_timeout=5)
    started = time.monotonic()
    stats, _sample = await collect_trades(feed, duration=0.15)
    assert time.monotonic() - started < 1
    assert connect.socket.closed is True
    assert stats.reconnects == 0
    assert stats.shutdown == "completed"


async def _deadline_during_receive() -> None:
    connect = ScriptedConnect([[_ack()]])
    started = time.monotonic()
    stats, _sample = await collect_trades(_feed(connect, liveness_timeout=30), duration=0.15)
    assert time.monotonic() - started < 1
    assert stats.subscribed is True
    assert stats.shutdown == "completed"
    assert connect.sockets[0].closed is True


async def _deadline_during_backoff() -> None:
    async def hang_sleep(_seconds: float) -> None:
        await asyncio.Future()

    connect = ScriptedConnect([[ConnectionClosed(None, None)], [_ack(), _match()]])
    feed = _feed(connect, sleep=hang_sleep, max_reconnects=5)
    started = time.monotonic()
    stats, _sample = await collect_trades(feed, duration=0.15)
    assert time.monotonic() - started < 1
    assert len(connect.sockets) == 1
    assert connect.sockets[0].closed is True
    assert stats.reconnects == 0
    assert stats.shutdown == "completed"


async def _connect_timeout_then_trade() -> None:
    calls = 0
    socket = FakeSocket([_ack(), _match()])

    class FirstHangs:
        def __call__(self, url: str, *, open_timeout: float) -> object:
            nonlocal calls
            calls += 1
            if calls == 1:
                return HangingConnect()
            return socket

    feed = _feed(FirstHangs(), connect_timeout=0.05, max_reconnects=1)
    stats, _sample = await collect_trades(feed, max_events=1)
    assert calls == 2
    assert stats.reconnects == 1
    assert stats.trades == 1
    assert socket.closed is True


async def _handshake_failure() -> None:
    connect = RaisingConnect(InvalidHandshake())
    feed = _feed(connect, max_reconnects=0)
    with pytest.raises(FeedConnectionError, match="InvalidHandshake"):
        await collect_trades(feed, max_events=1)
    assert connect.calls == 1
    assert feed.stats.shutdown == "reconnects_exhausted"


async def _invalid_address() -> None:
    connect = RaisingConnect(InvalidURI("wss://bad", "bad"))
    feed = _feed(connect, max_reconnects=5)
    with pytest.raises(FeedConfigError, match="not usable"):
        await collect_trades(feed, max_events=1)
    assert connect.calls == 1
    assert feed.stats.shutdown == "failed"


async def _empty_subscription() -> None:
    connect = ScriptedConnect([['{"type": "subscriptions", "channels": []}', _match()]])
    stats, sample = await collect_trades(_feed(connect), max_events=1)
    assert stats.subscribed is False
    assert stats.rejected == 1
    assert stats.trades == 1
    assert sample[0].trade_id == 10


async def _trade_before_subscription() -> None:
    connect = ScriptedConnect([[_match(), _ack()]])
    stats, sample = await collect_trades(_feed(connect, liveness_timeout=30), duration=0.2)
    assert stats.trades == 1
    assert stats.subscribed is True
    assert sample[0].trade_id == 10
    assert connect.sockets[0].closed is True


async def _subscription_cleared_until_the_next_ack() -> None:
    without_ack = ScriptedConnect(
        [
            [_ack(), _match(trade_id=10), ConnectionClosed(None, None)],
            [_match(trade_id=11)],
        ]
    )
    feed = _feed(without_ack, max_reconnects=1)
    stats, _sample = await collect_trades(feed, max_events=2)
    assert stats.trades == 2
    assert stats.subscribed is False

    with_ack = ScriptedConnect(
        [
            [_ack(), _match(trade_id=10), ConnectionClosed(None, None)],
            [_ack(), _match(trade_id=11)],
        ]
    )
    confirmed = _feed(with_ack, max_reconnects=1)
    confirmed_stats, _sample = await collect_trades(confirmed, max_events=2)
    assert confirmed_stats.trades == 2
    assert confirmed_stats.subscribed is True


async def _unrequested_product() -> None:
    connect = ScriptedConnect([[_ack(), _match(product_id="ETH-USD"), _match(trade_id=11)]])
    stats, sample = await collect_trades(_feed(connect), max_events=1)
    assert stats.rejected == 1
    assert stats.trades == 1
    assert sample[0].product_id == "BTC-USD"
    assert sample[0].trade_id == 11


async def _wait_until(predicate) -> None:
    for _ in range(50):
        if predicate():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("condition was not reached")


def _feed(connect: ScriptedConnect, **kwargs: object) -> CoinbaseTradeFeed:
    options = {
        "connect": connect,
        "clock": lambda: RECEIVED,
        "rng": NoJitter(),
        "liveness_timeout": 5,
        "max_reconnects": 5,
    }
    options.update(kwargs)
    return CoinbaseTradeFeed(["BTC-USD"], **options)  # type: ignore[arg-type]


def _parse(raw: str) -> object:
    return parse_feed_message(raw, received_at=RECEIVED)
