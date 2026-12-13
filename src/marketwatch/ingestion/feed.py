"""Asynchronous Coinbase Exchange trade feed.

A WebSocket stays open and pushes trades. A thread blocked on one recv
cannot also watch the clock, so this collector uses asyncio: one task
waits for the next frame, the deadline, or cancellation.

The iterator yields validated :class:`~marketwatch.ingestion.trades.Trade`
values. It does not write to PostgreSQL and it does not build candles.
Trades can be missed while the socket is down. Reconnect is bounded.
Delivery is not lossless and it is not exactly-once.

Lifecycle: connect, subscribe, read, validate, reconnect and subscribe
again after a retryable failure, or stop when the caller cancels or the
reconnect bound is exhausted. An exchange ``error`` frame is not retried.
A duration deadline also bounds the opening handshake and the subscribe
send. Closing the socket afterwards can take up to ``close_timeout``
seconds while the close frame is acknowledged. That wait is not part of
the collection duration.

A gap in ``trade_id`` counts one occurrence, not the number of missing
ids. The high-water mark for each product never moves backward. Nothing
is fetched to fill the hole.
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
import random
import sys
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AbstractAsyncContextManager, aclosing
from dataclasses import dataclass
from datetime import UTC, datetime

from websockets.exceptions import (
    ConnectionClosed,
    InvalidHandshake,
    InvalidProxy,
    InvalidURI,
    WebSocketException,
)

from marketwatch.ingestion.errors import (
    FeedConfigError,
    FeedConnectionError,
    FeedDisconnected,
    FeedLivenessError,
    FeedProtocolError,
    TradeValidationError,
)
from marketwatch.ingestion.trades import (
    Heartbeat,
    IgnoredMessage,
    Trade,
    build_subscribe_message,
    normalize_products,
    parse_feed_message,
    read_heartbeat,
)

logger = logging.getLogger(__name__)

DEFAULT_WS_URL = "wss://ws-feed.exchange.coinbase.com"
DEFAULT_MAX_RECONNECTS = 5
DEFAULT_CONNECT_TIMEOUT = 5.0
DEFAULT_LIVENESS_TIMEOUT = 30.0
DEFAULT_BACKOFF_SECONDS = 0.5
DEFAULT_BACKOFF_CAP_SECONDS = 8.0
DEFAULT_CLOSE_TIMEOUT = 5.0
_USER_AGENT = "marketwatch/0.0.1 (live-trades)"
_RETRYABLE = (
    FeedDisconnected,
    FeedLivenessError,
    TimeoutError,
    OSError,
    ConnectionClosed,
    InvalidHandshake,
)


class _CollectionFinished(Exception):
    """The caller's duration elapsed. This is not a connection failure."""


Connect = Callable[..., AbstractAsyncContextManager[object]]
Clock = Callable[[], datetime]
AsyncSleep = Callable[[float], Awaitable[None]]
StopCheck = Callable[[], bool]


@dataclass
class FeedStats:
    """Counters for one collector run. Trades themselves are not stored here."""

    products: tuple[str, ...]
    trades: int = 0
    ignored: int = 0
    rejected: int = 0
    reconnects: int = 0
    trade_id_gaps: int = 0
    out_of_order: int = 0
    subscribed: bool = False
    session_started_at: datetime | None = None
    subscribed_at: datetime | None = None
    observation_ended_at: datetime | None = None
    disconnected_at: datetime | None = None
    shutdown: str = "running"


class CoinbaseTradeFeed:
    """Public matches and heartbeat subscription for BTC-USD and ETH-USD."""

    def __init__(
        self,
        products: tuple[str, ...] | list[str],
        *,
        url: str = DEFAULT_WS_URL,
        max_reconnects: int = DEFAULT_MAX_RECONNECTS,
        connect_timeout: float = DEFAULT_CONNECT_TIMEOUT,
        liveness_timeout: float = DEFAULT_LIVENESS_TIMEOUT,
        backoff_seconds: float = DEFAULT_BACKOFF_SECONDS,
        backoff_cap_seconds: float = DEFAULT_BACKOFF_CAP_SECONDS,
        connect: Connect | None = None,
        clock: Clock | None = None,
        sleep: AsyncSleep | None = None,
        rng: random.Random | None = None,
        on_heartbeat: Callable[[Heartbeat], None] | None = None,
    ) -> None:
        if isinstance(max_reconnects, bool) or not isinstance(max_reconnects, int):
            raise FeedConfigError("max_reconnects must be a whole number.")
        if max_reconnects < 0:
            raise FeedConfigError("max_reconnects must be greater than or equal to zero.")
        _require_finite(connect_timeout, "connect_timeout", minimum=0, allow_equal=False)
        _require_finite(liveness_timeout, "liveness_timeout", minimum=0, allow_equal=False)
        _require_finite(backoff_seconds, "backoff_seconds", minimum=0, allow_equal=True)
        _require_finite(backoff_cap_seconds, "backoff_cap_seconds", minimum=0, allow_equal=False)
        self.url = url
        self.max_reconnects = max_reconnects
        self.connect_timeout = connect_timeout
        self.liveness_timeout = liveness_timeout
        self.backoff_seconds = backoff_seconds
        self.backoff_cap_seconds = backoff_cap_seconds
        self._products = normalize_products(products)
        self._connect = connect or _default_connect
        self._clock = clock or _utc_now
        self._sleep = sleep or asyncio.sleep
        self._rng = rng or random.Random()
        self.on_heartbeat = on_heartbeat
        self.after_frame: Callable[[], Awaitable[None]] | None = None
        self.stats = FeedStats(products=self._products)
        self._last_trade_id: dict[str, int] = {}

    async def trades(
        self,
        *,
        deadline: float | None = None,
        should_stop: StopCheck | None = None,
    ) -> AsyncIterator[Trade]:
        """Yield trades until the caller stops, or the session cannot be restored.

        ``deadline`` is a ``time.monotonic`` value. ``should_stop`` is checked
        between frames and before a reconnect. Cancellation closes the socket
        and is not retried.
        """
        failures = 0
        while True:
            if _stopped(should_stop) or _deadline_reached(deadline):
                return
            try:
                async with aclosing(self._session(deadline)) as session:
                    async for trade in session:
                        self._observe(trade)
                        yield trade
                        if _stopped(should_stop) or _deadline_reached(deadline):
                            return
            except _CollectionFinished:
                return
            except FeedProtocolError:
                self.stats.shutdown = "rejected_by_exchange"
                raise
            except (InvalidURI, InvalidProxy) as exc:
                self.stats.shutdown = "failed"
                raise FeedConfigError(f"WebSocket address is not usable: {exc}") from exc
            except _RETRYABLE as exc:
                if _stopped(should_stop) or _deadline_reached(deadline):
                    return
                if failures >= self.max_reconnects:
                    self.stats.shutdown = "reconnects_exhausted"
                    raise FeedConnectionError(
                        "Coinbase trade feed failed after "
                        f"{failures} reconnects: {type(exc).__name__}: {exc}"
                    ) from exc
                delay = self._backoff(failures)
                timeout, bounded = _budget(deadline, delay)
                if timeout <= 0 and bounded:
                    return
                logger.warning(
                    "Trade feed disconnected (%s). Reconnecting in %.2fs (attempt %s of %s).",
                    exc,
                    delay,
                    failures + 1,
                    self.max_reconnects,
                )
                try:
                    await asyncio.wait_for(self._sleep(delay), timeout)
                except TimeoutError:
                    if bounded or _deadline_reached(deadline):
                        return
                if _stopped(should_stop) or _deadline_reached(deadline):
                    return
                failures += 1
                self.stats.reconnects = failures
            except WebSocketException as exc:
                self.stats.shutdown = "failed"
                raise FeedConnectionError(
                    f"WebSocket connection failed: {type(exc).__name__}: {exc}"
                ) from exc

    async def _session(self, deadline: float | None) -> AsyncIterator[Trade]:
        logger.info(
            "Connecting to %s for %s",
            self.url,
            ", ".join(self._products),
        )
        self.stats.subscribed = False
        self.stats.subscribed_at = None
        self.stats.session_started_at = None
        self.stats.observation_ended_at = None
        if _deadline_reached(deadline):
            return
        timeout, bounded = _budget(deadline, self.connect_timeout)
        context = self._connect(self.url, open_timeout=timeout)
        websocket = None
        try:
            websocket = await self._bounded(
                context.__aenter__(),
                timeout,
                deadline_bounded=bounded,
                deadline=deadline,
            )
            send_timeout, send_bounded = _budget(deadline, self.connect_timeout)
            subscribe = json.dumps(build_subscribe_message(self._products))
            await self._bounded(
                websocket.send(subscribe),  # type: ignore[attr-defined]
                send_timeout,
                deadline_bounded=send_bounded,
                deadline=deadline,
            )
            self.stats.session_started_at = self._clock()
            while True:
                if _deadline_reached(deadline):
                    return
                recv_timeout, recv_bounded = _budget(deadline, self.liveness_timeout)
                try:
                    raw = await self._bounded(
                        websocket.recv(),  # type: ignore[attr-defined]
                        recv_timeout,
                        deadline_bounded=recv_bounded,
                        deadline=deadline,
                    )
                except ConnectionClosed as exc:
                    raise FeedDisconnected("Coinbase closed the trade feed.") from exc
                except TimeoutError:
                    raise FeedLivenessError(
                        "No Coinbase message arrived before the liveness timeout."
                    ) from None
                trade = self._interpret(raw)
                if self.after_frame is not None:
                    await self.after_frame()
                if trade is not None:
                    yield trade
        finally:
            ended = self._clock()
            self.stats.observation_ended_at = ended
            self.stats.disconnected_at = ended
            if websocket is not None:
                pending = sys.exception()
                try:
                    await context.__aexit__(None, None, None)
                except Exception as exc:
                    if pending is None:
                        raise
                    logger.debug("Socket close failed: %s", exc)

    async def _bounded(
        self,
        awaitable: Awaitable[object],
        timeout: float,
        *,
        deadline_bounded: bool,
        deadline: float | None,
    ) -> object:
        """Wait until ``timeout``.

        A timeout that used the caller's remaining duration finishes the
        collection. A timeout that used the connection or liveness limit,
        while the duration is still in the future, stays retryable.
        """
        if timeout <= 0 and deadline_bounded:
            _close_unused(awaitable)
            raise _CollectionFinished()
        try:
            return await asyncio.wait_for(awaitable, timeout)
        except TimeoutError:
            if deadline_bounded or _deadline_reached(deadline):
                raise _CollectionFinished() from None
            raise

    def _interpret(self, raw: str | bytes) -> Trade | None:
        try:
            parsed = parse_feed_message(
                raw,
                received_at=self._clock(),
                products=self._products,
            )
        except TradeValidationError as exc:
            self.stats.rejected += 1
            logger.debug("Rejected trade message: %s", exc)
            return None
        if isinstance(parsed, Trade):
            return parsed
        if isinstance(parsed, IgnoredMessage):
            self.stats.ignored += 1
            if parsed.role == "heartbeat" and self.on_heartbeat is not None:
                beat = read_heartbeat(raw)
                if beat is not None:
                    self.on_heartbeat(beat)
            if parsed.role == "subscription" and not self.stats.subscribed:
                self.stats.subscribed = True
                self.stats.subscribed_at = self._clock()
                logger.info(
                    "Subscribed to matches and heartbeat for %s",
                    ", ".join(self._products),
                )
            return None
        raise AssertionError(f"Unexpected parse result: {parsed!r}")

    def _observe(self, trade: Trade) -> None:
        """Count gap occurrences against a high-water mark.

        Coinbase sequence numbers also cover order-book messages this
        channel does not receive, so ``sequence`` is not the gap signal.
        ``trade_id_gaps`` counts how many times the next id jumped forward
        by more than one. It is not the number of missing ids. An older or
        duplicate id is counted as out of order and does not move the mark.
        The missing ids are not fetched.
        """
        previous = self._last_trade_id.get(trade.product_id)
        if previous is None:
            self._last_trade_id[trade.product_id] = trade.trade_id
        elif trade.trade_id > previous + 1:
            self.stats.trade_id_gaps += 1
            self._last_trade_id[trade.product_id] = trade.trade_id
        elif trade.trade_id == previous + 1:
            self._last_trade_id[trade.product_id] = trade.trade_id
        else:
            self.stats.out_of_order += 1
        self.stats.trades += 1

    def _backoff(self, attempt: int) -> float:
        delay = min(self.backoff_seconds * (2**attempt), self.backoff_cap_seconds)
        jitter = self._rng.uniform(0.0, delay * 0.25)
        return min(delay + jitter, self.backoff_cap_seconds)


async def collect_trades(
    feed: CoinbaseTradeFeed,
    *,
    max_events: int | None = None,
    duration: float | None = None,
) -> tuple[FeedStats, tuple[Trade, ...]]:
    """Read until ``max_events`` trades or ``duration`` seconds, whichever is first.

    Omit both limits to read until cancellation or a feed error. The sample
    keeps at most three trades so a summary can show the shape of the stream
    without logging every print.
    """
    if isinstance(max_events, bool) or (max_events is not None and not isinstance(max_events, int)):
        raise FeedConfigError("max_events must be a whole number.")
    if max_events is not None and max_events < 1:
        raise FeedConfigError("max_events must be at least 1.")
    if duration is not None:
        _require_finite(duration, "duration", minimum=0, allow_equal=False)
    deadline = None if duration is None else time.monotonic() + duration
    sample: list[Trade] = []

    def should_stop() -> bool:
        if max_events is not None and feed.stats.trades >= max_events:
            return True
        return _deadline_reached(deadline)

    async with aclosing(feed.trades(deadline=deadline, should_stop=should_stop)) as trades:
        async for trade in trades:
            if len(sample) < 3:
                sample.append(trade)
            if should_stop():
                break
    if feed.stats.shutdown == "running":
        feed.stats.shutdown = "completed"
    return feed.stats, tuple(sample)


def _default_connect(url: str, *, open_timeout: float) -> AbstractAsyncContextManager[object]:
    from websockets.asyncio.client import connect

    return connect(
        url,
        open_timeout=open_timeout,
        close_timeout=DEFAULT_CLOSE_TIMEOUT,
        ping_interval=20,
        ping_timeout=20,
        user_agent_header=_USER_AGENT,
        max_size=1_048_576,
    )


def _utc_now() -> datetime:
    return datetime.now(UTC)


def _stopped(should_stop: StopCheck | None) -> bool:
    return should_stop is not None and should_stop()


def _deadline_reached(deadline: float | None) -> bool:
    return deadline is not None and time.monotonic() >= deadline


def _budget(deadline: float | None, limit: float) -> tuple[float, bool]:
    """Return ``(timeout, bounded_by_deadline)`` for one wait."""
    if deadline is None:
        return limit, False
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        return 0.0, True
    if remaining <= limit:
        return remaining, True
    return limit, False


def _close_unused(awaitable: Awaitable[object]) -> None:
    """Drop a coroutine that the deadline will not wait for."""
    close = getattr(awaitable, "close", None)
    if close is not None:
        close()


def _require_finite(value: object, name: str, *, minimum: float, allow_equal: bool) -> None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise FeedConfigError(f"{name} must be a finite number.")
    if not math.isfinite(value):
        raise FeedConfigError(f"{name} must be a finite number.")
    if allow_equal:
        if value < minimum:
            raise FeedConfigError(f"{name} must be greater than or equal to {minimum}.")
        return
    if value <= minimum:
        raise FeedConfigError(f"{name} must be greater than {minimum}.")
