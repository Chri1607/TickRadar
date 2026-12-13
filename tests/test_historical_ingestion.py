"""Offline tests for historical Coinbase candle ingestion."""

from __future__ import annotations

import json
import random
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal

import httpx
import pytest

from marketwatch.ingestion.candles import Candle, parse_candle
from marketwatch.ingestion.cli import main, run
from marketwatch.ingestion.client import CoinbaseRestClient
from marketwatch.ingestion.errors import (
    CandleValidationError,
    CoinbaseConnectionError,
    CoinbasePayloadError,
    CoinbaseStatusError,
    HistoricalRangeError,
)
from marketwatch.ingestion.history import fetch_historical_candles
from marketwatch.ingestion.snapshots import save_snapshot

START = datetime(2026, 12, 9, 12, 0, tzinfo=UTC)


def candle_row(
    timestamp: datetime,
    *,
    low: object = 10,
    high: object = 40,
    open_: object = 20,
    close: object = 30,
    volume: object = 5,
) -> list[object]:
    """Build a Coinbase row: [timestamp, low, high, open, close, volume]."""
    delta = timestamp.astimezone(UTC) - datetime(1970, 1, 1, tzinfo=UTC)
    seconds = delta.days * 86400 + delta.seconds
    return [seconds, low, high, open_, close, volume]


def test_parse_valid_candle_uses_coinbase_field_order() -> None:
    candle = parse_candle("BTC-USD", 60, candle_row(START))

    assert candle == Candle(
        product_id="BTC-USD",
        timestamp=START,
        open=Decimal("20"),
        high=Decimal("40"),
        low=Decimal("10"),
        close=Decimal("30"),
        volume=Decimal("5"),
        granularity=60,
        provenance="backfill",
    )
    assert candle.timestamp.tzinfo is UTC


def test_parse_rejects_wrong_length_and_non_arrays() -> None:
    with pytest.raises(CandleValidationError, match="6-element|must be"):
        parse_candle("BTC-USD", 60, candle_row(START)[:5])
    with pytest.raises(CandleValidationError):
        parse_candle("ETH-USD", 300, [*candle_row(START), 1])
    with pytest.raises(CandleValidationError):
        parse_candle("BTC-USD", 60, {"timestamp": 1})


@pytest.mark.parametrize(
    "row",
    [
        candle_row(START, low="not-a-number"),
        candle_row(START, close=float("nan")),
        candle_row(START, high=Decimal("Infinity")),
        candle_row(START, volume=True),
        candle_row(START, open_=None),
    ],
)
def test_parse_rejects_non_finite_or_non_numeric_values(row: list[object]) -> None:
    with pytest.raises(CandleValidationError):
        parse_candle("BTC-USD", 60, row)


def test_parse_rejects_non_positive_price_and_negative_volume() -> None:
    with pytest.raises(CandleValidationError, match="positive"):
        parse_candle("BTC-USD", 60, candle_row(START, low=0))
    with pytest.raises(CandleValidationError, match="volume"):
        parse_candle("BTC-USD", 60, candle_row(START, volume=-1))


def test_parse_rejects_inconsistent_ohlc() -> None:
    with pytest.raises(CandleValidationError, match="OHLC"):
        parse_candle("ETH-USD", 60, candle_row(START, low=5, high=4, open_=4, close=4))
    with pytest.raises(CandleValidationError, match="OHLC"):
        parse_candle("ETH-USD", 60, candle_row(START, low=1, high=4, open_=5, close=3))


def test_parse_rejects_fractional_and_unaligned_timestamps() -> None:
    raw = candle_row(START)
    raw[0] = raw[0] + 0.5
    with pytest.raises(CandleValidationError, match="whole Unix"):
        parse_candle("BTC-USD", 60, raw)
    raw[0] = 1_767_225_630
    with pytest.raises(CandleValidationError, match="aligned"):
        parse_candle("BTC-USD", 60, raw)


def test_parse_keeps_backfill_and_rejects_unknown_provenance() -> None:
    candle = parse_candle("BTC-USD", 60, candle_row(START))
    assert candle.provenance == "backfill"
    with pytest.raises(CandleValidationError, match="provenance"):
        Candle(
            product_id=candle.product_id,
            timestamp=candle.timestamp,
            open=candle.open,
            high=candle.high,
            low=candle.low,
            close=candle.close,
            volume=candle.volume,
            granularity=candle.granularity,
            provenance="repair",
        )


@pytest.mark.parametrize(
    ("start", "end", "granularity", "match"),
    [
        (START.replace(tzinfo=None), START + timedelta(minutes=1), 60, "timezone-aware"),
        (START, START, 60, "earlier than end"),
        (START + timedelta(minutes=5), START, 60, "earlier than end"),
        (
            START.replace(tzinfo=timezone(timedelta(hours=1))),
            START + timedelta(minutes=1),
            60,
            "UTC",
        ),
        (START, START + timedelta(minutes=1), 900, "60 seconds"),
        (START, START + timedelta(minutes=1), True, "60 or 300"),
        (START, START + timedelta(minutes=1), 60.0, "60 or 300"),
    ],
)
def test_invalid_ranges_and_granularities(
    start: datetime,
    end: datetime,
    granularity: object,
    match: str,
) -> None:
    calls: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        return httpx.Response(200, json=[])

    with CoinbaseRestClient(
        transport=httpx.MockTransport(handler), sleep=lambda _seconds: None
    ) as client:
        with pytest.raises(HistoricalRangeError, match=match):
            fetch_historical_candles(client, "BTC-USD", start, end, granularity)  # type: ignore[arg-type]
    assert calls == []


def test_unsupported_product_is_rejected_before_http() -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        raise AssertionError("HTTP client should not be called")

    with CoinbaseRestClient(transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(HistoricalRangeError, match="ETH-USD"):
            fetch_historical_candles(
                client,
                "SOL-USD",
                START,
                START + timedelta(minutes=1),
                60,
            )


def test_pagination_deduplicates_sorts_and_reports_gaps() -> None:
    requests: list[tuple[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append((request.url.params["start"], request.url.params["end"]))
        page = len(requests)
        if page == 1:
            rows = [
                candle_row(START - timedelta(minutes=1)),
                candle_row(START + timedelta(minutes=1)),
                candle_row(START),
                candle_row(START + timedelta(minutes=2)),
            ]
        elif page == 2:
            rows = [candle_row(START + timedelta(minutes=2))]
        else:
            rows = [
                candle_row(START + timedelta(minutes=4)),
                candle_row(START + timedelta(minutes=5)),
            ]
        return httpx.Response(200, json=rows)

    with CoinbaseRestClient(
        transport=httpx.MockTransport(handler), sleep=lambda _seconds: None
    ) as client:
        download = fetch_historical_candles(
            client,
            "ETH-USD",
            START,
            START + timedelta(minutes=5),
            60,
            page_candle_budget=2,
            page_delay_seconds=0,
        )

    assert requests == [
        (_unix(START), _unix(START + timedelta(minutes=2))),
        (_unix(START + timedelta(minutes=2)), _unix(START + timedelta(minutes=4))),
        (_unix(START + timedelta(minutes=4)), _unix(START + timedelta(minutes=5))),
    ]
    assert [candle.timestamp for candle in download.candles] == [
        START,
        START + timedelta(minutes=1),
        START + timedelta(minutes=2),
        START + timedelta(minutes=4),
    ]
    assert download.missing_timestamps == (START + timedelta(minutes=3),)
    assert download.dropped_out_of_range == 2
    assert download.request_count == 3
    assert download.candles[0].product_id == "ETH-USD"


def test_pagination_requests_the_product_path() -> None:
    seen: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.url.path)
        assert request.url.params["granularity"] == "60"
        assert "start" in request.url.params
        assert "end" in request.url.params
        return httpx.Response(200, json=[candle_row(START)])

    with CoinbaseRestClient(transport=httpx.MockTransport(handler)) as client:
        download = fetch_historical_candles(
            client,
            "BTC-USD",
            START,
            START + timedelta(minutes=1),
            60,
            page_delay_seconds=0,
        )

    assert seen == ["/products/BTC-USD/candles"]
    assert len(download.candles) == 1
    assert download.missing_timestamps == ()


def test_conflicting_duplicate_timestamps_are_rejected() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.params["start"] == _unix(START):
            return httpx.Response(200, json=[candle_row(START, close=30)])
        return httpx.Response(200, json=[candle_row(START, close=31)])

    with CoinbaseRestClient(transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(CandleValidationError, match="Conflicting"):
            fetch_historical_candles(
                client,
                "BTC-USD",
                START,
                START + timedelta(minutes=4),
                60,
                page_candle_budget=2,
                page_delay_seconds=0,
            )


def test_empty_page_is_kept_as_a_gap() -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=[])

    with CoinbaseRestClient(transport=httpx.MockTransport(handler)) as client:
        download = fetch_historical_candles(
            client,
            "BTC-USD",
            START,
            START + timedelta(minutes=2),
            60,
            page_delay_seconds=0,
        )

    assert download.candles == ()
    assert download.missing_timestamps == (START, START + timedelta(minutes=1))
    assert download.request_count == 1


def test_json_array_is_an_empty_page() -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=[])

    with CoinbaseRestClient(transport=httpx.MockTransport(handler)) as client:
        page = client.fetch_candle_page("BTC-USD", 60, START, START + timedelta(minutes=1))

    assert page == []


@pytest.mark.parametrize("body", [b"", b"   ", b"null"])
def test_empty_body_or_json_null_is_a_payload_error(body: bytes) -> None:
    attempts = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        return httpx.Response(200, content=body)

    with CoinbaseRestClient(transport=httpx.MockTransport(handler), max_retries=3) as client:
        with pytest.raises(CoinbasePayloadError):
            client.fetch_candle_page("BTC-USD", 60, START, START + timedelta(minutes=1))

    assert attempts == 1


def test_range_above_the_request_cap_does_not_call_http() -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        raise AssertionError("HTTP client should not be called")

    with CoinbaseRestClient(transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(HistoricalRangeError, match="cap"):
            fetch_historical_candles(
                client,
                "BTC-USD",
                START,
                START + timedelta(minutes=5),
                60,
                max_requests=2,
                page_candle_budget=2,
            )


def test_retry_after_is_honored_for_a_bounded_number_of_429s() -> None:
    attempts = 0
    delays: list[float] = []

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            return httpx.Response(
                429, headers={"Retry-After": "1.5"}, json={"message": "slow down"}
            )
        return httpx.Response(200, json=[candle_row(START)])

    with CoinbaseRestClient(
        transport=httpx.MockTransport(handler),
        max_retries=2,
        sleep=delays.append,
    ) as client:
        page = client.fetch_candle_page("BTC-USD", 60, START, START + timedelta(minutes=1))

    assert attempts == 3
    assert delays == [1.5, 1.5]
    assert page[0][3] == 20


def test_429_retries_stop_at_the_configured_bound() -> None:
    attempts = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        return httpx.Response(429, headers={"Retry-After": "120"}, json={"message": "slow down"})

    with CoinbaseRestClient(
        transport=httpx.MockTransport(handler),
        max_retries=1,
        retry_after_cap_seconds=30,
        sleep=lambda _seconds: None,
    ) as client:
        with pytest.raises(CoinbaseStatusError, match="429") as caught:
            client.fetch_candle_page("BTC-USD", 300, START, START + timedelta(minutes=5))

    assert attempts == 2
    assert caught.value.status_code == 429


def test_temporary_5xx_then_success() -> None:
    attempts = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return httpx.Response(503, json={"message": "unavailable"})
        return httpx.Response(200, json=[])

    with CoinbaseRestClient(
        transport=httpx.MockTransport(handler),
        max_retries=2,
        sleep=lambda _seconds: None,
        rng=random.Random(0),
    ) as client:
        assert client.fetch_candle_page("ETH-USD", 300, START, START + timedelta(minutes=5)) == []

    assert attempts == 2


def test_connection_errors_retry_then_succeed() -> None:
    attempts = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise httpx.ConnectError("connection refused")
        return httpx.Response(200, json=[])

    with CoinbaseRestClient(
        transport=httpx.MockTransport(handler),
        max_retries=2,
        sleep=lambda _seconds: None,
    ) as client:
        assert client.fetch_candle_page("BTC-USD", 60, START, START + timedelta(minutes=1)) == []

    assert attempts == 2


def test_connection_errors_are_bounded() -> None:
    attempts = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        raise httpx.ReadTimeout("timed out")

    with CoinbaseRestClient(
        transport=httpx.MockTransport(handler),
        max_retries=2,
        sleep=lambda _seconds: None,
    ) as client:
        with pytest.raises(CoinbaseConnectionError, match="3 attempts"):
            client.fetch_candle_page("BTC-USD", 60, START, START + timedelta(minutes=1))

    assert attempts == 3


def test_client_errors_and_invalid_json_are_not_retried() -> None:
    attempts = {"status": 0, "json": 0}

    def status_handler(_request: httpx.Request) -> httpx.Response:
        attempts["status"] += 1
        return httpx.Response(400, json={"message": "invalid granularity"})

    def json_handler(_request: httpx.Request) -> httpx.Response:
        attempts["json"] += 1
        return httpx.Response(200, content=b"{not-json")

    with CoinbaseRestClient(transport=httpx.MockTransport(status_handler), max_retries=3) as client:
        with pytest.raises(CoinbaseStatusError, match="400") as caught:
            client.fetch_candle_page("BTC-USD", 60, START, START + timedelta(minutes=1))
    assert attempts["status"] == 1
    assert caught.value.status_code == 400

    with CoinbaseRestClient(transport=httpx.MockTransport(json_handler), max_retries=3) as client:
        with pytest.raises(CoinbasePayloadError, match="invalid JSON"):
            client.fetch_candle_page("BTC-USD", 60, START, START + timedelta(minutes=1))
    assert attempts["json"] == 1


def test_non_finite_json_is_not_retried() -> None:
    attempts = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        return httpx.Response(200, content=b"[[1760000000, NaN, 2, 1, 1, 1]]")

    with CoinbaseRestClient(transport=httpx.MockTransport(handler), max_retries=3) as client:
        with pytest.raises(CoinbasePayloadError, match="non-finite"):
            client.fetch_candle_page("BTC-USD", 60, START, START + timedelta(minutes=1))

    assert attempts == 1


def test_malformed_candle_row_is_not_treated_as_a_transport_retry() -> None:
    attempts = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        return httpx.Response(200, json=[[1, 2, 3]])

    with CoinbaseRestClient(transport=httpx.MockTransport(handler), max_retries=3) as client:
        with pytest.raises(CandleValidationError):
            fetch_historical_candles(
                client,
                "BTC-USD",
                START,
                START + timedelta(minutes=1),
                60,
                page_delay_seconds=0,
            )

    assert attempts == 1


def test_snapshot_preserves_records_and_backfill_metadata(tmp_path) -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=[candle_row(START, volume="1.50")])

    with CoinbaseRestClient(transport=httpx.MockTransport(handler)) as client:
        download = fetch_historical_candles(
            client,
            "BTC-USD",
            START,
            START + timedelta(minutes=2),
            60,
            page_delay_seconds=0,
        )
    path = save_snapshot(download, tmp_path, retrieved_at=START + timedelta(hours=1))
    document = json.loads(path.read_text(encoding="utf-8"))

    assert path.name == "BTC-USD_60s_20261209T120000Z_20261209T120200Z.json"
    assert document["schema_version"] == 1
    assert document["source"] == "Coinbase Exchange REST"
    assert document["endpoint"] == "GET /products/{product_id}/candles"
    assert document["product_id"] == "BTC-USD"
    assert document["granularity_seconds"] == 60
    assert document["requested_start"] == "2026-12-09T12:00:00Z"
    assert document["requested_end"] == "2026-12-09T12:02:00Z"
    assert document["interval"] == "[start, end)"
    assert document["retrieved_at"] == "2026-12-09T13:00:00Z"
    assert document["provenance"] == "backfill"
    assert document["candle_count"] == 1
    assert document["missing_count"] == 1
    assert document["missing_timestamps"] == ["2026-12-09T12:01:00Z"]
    assert document["candles"][0]["low"] == "10"
    assert document["candles"][0]["open"] == "20"
    assert document["candles"][0]["volume"] == "1.50"
    assert document["candles"][0]["provenance"] == "backfill"


def test_cli_writes_a_snapshot_and_prints_the_summary(tmp_path, capsys) -> None:
    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=[candle_row(START)])

    output = tmp_path / "BTC-USD.json"
    with CoinbaseRestClient(
        transport=httpx.MockTransport(handler), sleep=lambda _seconds: None
    ) as client:
        code = run(
            [
                "--product",
                "ETH-USD",
                "--start",
                "2026-12-09T12:00:00Z",
                "--end",
                "2026-12-09T12:01:00Z",
                "--granularity",
                "60",
                "--output",
                str(output),
            ],
            client=client,
        )

    captured = capsys.readouterr()
    document = json.loads(output.read_text(encoding="utf-8"))
    assert code == 0
    assert "Product: ETH-USD" in captured.out
    assert "Candles: 1" in captured.out
    assert "Provenance: backfill" in captured.out
    assert f"Output: {output}" in captured.out
    assert document["provenance"] == "backfill"
    assert document["candle_count"] == 1


def test_cli_reports_invalid_timestamps(capsys) -> None:
    with pytest.raises(SystemExit) as caught:
        main(
            [
                "--product",
                "BTC-USD",
                "--start",
                "2026-12-09 12:00:00",
                "--end",
                "2026-12-09T13:00:00Z",
                "--granularity",
                "60",
            ]
        )

    assert caught.value.code == 1
    assert "timezone-aware" in capsys.readouterr().err


def _unix(value: datetime) -> str:
    delta = value.astimezone(UTC) - datetime(1970, 1, 1, tzinfo=UTC)
    return str(delta.days * 86400 + delta.seconds)
