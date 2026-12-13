"""Incremental sync, checkpoints, scheduling, and status.

HTTP is an in-process fake. Clocks and sleeps are injected, so scheduler
tests do not wait for a real interval. Nothing here calls Coinbase.
"""

from __future__ import annotations

import json
import logging
import os
import signal
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from unittest.mock import MagicMock

import httpx
import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import inspect, select, text

from marketwatch.database.errors import PersistenceError
from marketwatch.database.models import IngestionJob, SyncCheckpoint
from marketwatch.database.repository import (
    complete_ingestion_job,
    count_candles,
    get_checkpoint,
    insert_candles,
    list_ingestion_jobs,
    list_quality_gaps,
    start_ingestion_job,
    upsert_quality_gap,
)
from marketwatch.database.session import create_db_engine, create_session_factory
from marketwatch.ingestion.candles import Candle
from marketwatch.ingestion.client import CoinbaseRestClient
from marketwatch.ingestion.errors import HistoricalRangeError
from marketwatch.ingestion.history import HistoricalCandles
from marketwatch.services.cli import run as sync_run
from marketwatch.services.monitor import build_report, format_report
from marketwatch.services.policy import sync_lock
from marketwatch.services.schedule import run_schedule
from marketwatch.services.status import run as status_run
from marketwatch.services.sync import SyncRequest, plan_sync, run_once, run_series

NOW = datetime(2026, 12, 13, 10, 0, tzinfo=UTC)


def test_plan_excludes_the_open_bucket_and_bounds_an_empty_database() -> None:
    plan = plan_sync(
        now=datetime(2026, 12, 13, 10, 0, 30, tzinfo=UTC),
        granularity=60,
        covered_until=None,
        since=None,
        lookback_minutes=5,
        overlap_buckets=2,
    )
    assert plan.end == NOW
    assert plan.start == NOW - timedelta(minutes=5)
    assert plan.should_fetch
    with pytest.raises(HistoricalRangeError, match="Unlimited history"):
        plan_sync(
            now=NOW,
            granularity=60,
            covered_until=None,
            since=None,
            lookback_minutes=0,
            overlap_buckets=0,
        )


def test_plan_resumes_from_the_checkpoint_and_ignores_since() -> None:
    covered = NOW
    plan = plan_sync(
        now=NOW + timedelta(minutes=3),
        granularity=60,
        covered_until=covered,
        since=datetime(2026, 1, 1, tzinfo=UTC),
        lookback_minutes=120,
        overlap_buckets=2,
    )
    assert plan.start == covered - timedelta(seconds=120)
    assert plan.end == NOW + timedelta(minutes=3)


def test_schedule_interval_overlap_retry_and_cancel() -> None:
    clock = _Mono()
    calls: list[int] = []

    def execute() -> None:
        calls.append(1)
        if len(calls) == 1:
            raise RuntimeError("cycle failed")

    result = run_schedule(
        execute,
        interval_seconds=10,
        stop=lambda: False,
        sleep=clock.sleep,
        monotonic=clock.monotonic,
        max_cycles=2,
        slice_seconds=10,
    )
    assert calls == [1, 1]
    assert result.cycles == 2
    assert result.failed_cycles == 1
    assert clock.slept == [10]

    active = False

    def guarded() -> None:
        nonlocal active
        assert not active
        active = True
        active = False

    run_schedule(
        guarded,
        interval_seconds=5,
        stop=lambda: False,
        sleep=clock.sleep,
        monotonic=clock.monotonic,
        max_cycles=3,
        slice_seconds=5,
    )

    stopped = {"value": False}

    def cancel_sleep(seconds: float) -> None:
        clock.sleep(seconds)
        stopped["value"] = True

    cancelled = run_schedule(
        lambda: calls.append(1),
        interval_seconds=30,
        stop=lambda: stopped["value"],
        sleep=cancel_sleep,
        monotonic=clock.monotonic,
        max_cycles=5,
        slice_seconds=30,
    )
    assert cancelled.cycles == 1


def test_import_does_not_start_the_scheduler() -> None:
    import marketwatch.services as services
    import marketwatch.services.cli as cli

    assert "does not start" in (services.__doc__ or "")
    assert callable(cli.main)


def test_initial_sync_then_repeat_does_not_duplicate(factory, calls) -> None:
    client = _client(calls)
    first = _sync(factory, client, lookback_minutes=5)
    assert first.status == "succeeded"
    assert first.inserted == 5
    assert first.covered_until == NOW
    assert _candle_count(factory) == 5
    assert calls[0][1] == _epoch(NOW)
    assert calls[0][0] == _epoch(NOW - timedelta(minutes=5))

    before = len(calls)
    second = _sync(factory, client, lookback_minutes=5, overlap_buckets=2)
    assert second.inserted == 0
    assert second.skipped == 2
    assert second.request_count == 1
    assert calls[before][0] == _epoch(NOW - timedelta(minutes=2))
    assert _candle_count(factory) == 5
    with factory() as session:
        jobs = list_ingestion_jobs(session, "BTC-USD")
    assert [job.job_type for job in jobs] == ["incremental", "incremental"]
    assert jobs[0].status == "succeeded"


def test_advancing_the_clock_requests_only_the_new_interval(factory, calls) -> None:
    client = _client(calls)
    _sync(factory, client, since=NOW - timedelta(minutes=2), overlap_buckets=1)
    later = NOW + timedelta(minutes=3)
    outcome = _sync(
        factory, client, since=datetime(2026, 1, 1, tzinfo=UTC), now=later, overlap_buckets=1
    )
    assert calls[-1][0] == _epoch(NOW - timedelta(minutes=1))
    assert calls[-1][1] == _epoch(later)
    assert outcome.inserted == 3
    assert outcome.skipped == 1
    assert outcome.covered_until == later
    assert _candle_count(factory) == 5


def test_open_bucket_is_not_stored(factory, calls) -> None:
    client = _client(calls)
    moment = NOW + timedelta(seconds=30)
    outcome = _sync(factory, client, lookback_minutes=2, now=moment)
    assert calls[0][1] == _epoch(NOW)
    assert outcome.covered_until == NOW
    with factory() as session:
        stored = count_candles(session, "BTC-USD", 60, NOW, NOW + timedelta(minutes=1))
    assert stored == 0


def test_checkpoints_are_independent(factory, calls) -> None:
    client = _client(calls)
    moment = datetime(2026, 12, 13, 10, 7, tzinfo=UTC)
    outcomes = run_once(
        factory,
        client,
        [
            SyncRequest(
                "BTC-USD",
                60,
                lookback_minutes=5,
                overlap_buckets=0,
                page_delay_seconds=0,
                max_retries=0,
            ),
            SyncRequest(
                "ETH-USD",
                300,
                lookback_minutes=10,
                overlap_buckets=0,
                page_delay_seconds=0,
                max_retries=0,
            ),
        ],
        clock=lambda: moment,
        sleep=lambda _seconds: None,
    )
    assert {item.product_id: item.covered_until for item in outcomes} == {
        "BTC-USD": datetime(2026, 12, 13, 10, 7, tzinfo=UTC),
        "ETH-USD": datetime(2026, 12, 13, 10, 5, tzinfo=UTC),
    }
    products = {path.split("/")[2] for _start, _end, _granularity, path in calls}
    assert products == {"BTC-USD", "ETH-USD"}


def test_omission_is_unresolved_without_empty_evidence(factory, calls) -> None:
    hole = NOW - timedelta(minutes=1)
    client = _client(calls, omit={hole})
    outcome = _sync(factory, client, since=NOW - timedelta(minutes=2))
    assert outcome.empty == 0 and outcome.missing == 1
    assert outcome.covered_until == NOW
    assert outcome.inserted == 1
    assert _candle_count(factory) == 1
    with factory() as session:
        notes = list_quality_gaps(session, "BTC-USD")
    assert [(note.status, note.bucket_time) for note in notes] == [("unresolved", hole)]


def test_due_unresolved_candle_is_repaired_once(factory, calls) -> None:
    client = _client(calls)
    _sync(factory, client, since=NOW - timedelta(minutes=2), overlap_buckets=0)
    hole = NOW - timedelta(minutes=4)
    with factory() as session:
        upsert_quality_gap(
            session,
            "BTC-USD",
            kind="candle",
            status="unresolved",
            detected_at=NOW - timedelta(hours=2),
            granularity=60,
            bucket_time=hole,
            detail="left open",
        )
        session.commit()
    outcome = _sync(factory, client, overlap_buckets=1, lookback_minutes=10, gap_retry_seconds=0)
    assert calls[-1][0] == _epoch(hole)
    assert outcome.status == "succeeded"
    with factory() as session:
        note = list_quality_gaps(session, "BTC-USD")[-1]
    assert note.status == "resolved"
    assert get_checkpoint_value(factory) == NOW


def test_recent_unresolved_candle_is_not_requested_again(factory, calls) -> None:
    client = _client(calls)
    _sync(factory, client, since=NOW - timedelta(minutes=2), overlap_buckets=0)
    hole = NOW - timedelta(minutes=4)
    with factory() as session:
        upsert_quality_gap(
            session,
            "BTC-USD",
            kind="candle",
            status="unresolved",
            detected_at=NOW,
            granularity=60,
            bucket_time=hole,
        )
        session.commit()
    before = len(calls)
    _sync(factory, client, overlap_buckets=1, lookback_minutes=10, gap_retry_seconds=900)
    assert calls[before][0] == _epoch(NOW - timedelta(minutes=1))
    with factory() as session:
        assert list_quality_gaps(session, "BTC-USD")[-1].status == "unresolved"


def test_trade_id_gap_is_not_resolved_by_a_candle_sync(factory, calls) -> None:
    client = _client(calls)
    with factory() as session:
        upsert_quality_gap(
            session,
            "BTC-USD",
            kind="trade_id",
            status="unresolved",
            detected_at=NOW - timedelta(hours=1),
            from_trade_id=10,
            to_trade_id=12,
        )
        session.commit()
    _sync(factory, client, since=NOW - timedelta(minutes=2))
    with factory() as session:
        notes = [note for note in list_quality_gaps(session, "BTC-USD") if note.kind == "trade_id"]
    assert notes[0].status == "unresolved"


def test_same_ohlcv_different_provenance_is_skipped(factory, calls) -> None:
    _store_live(factory, volume="3")
    client = _client(calls)
    outcome = _sync(factory, client, since=NOW - timedelta(minutes=1))
    assert outcome.status == "succeeded"
    assert outcome.inserted == 0
    assert outcome.skipped == 1
    with factory() as session:
        rows = session.execute(text("SELECT provenance FROM candles")).scalars().all()
        notes = list_quality_gaps(session, "BTC-USD")
        report = build_report(session, now=NOW)
    assert report["provenance_conflicts"] == 1 and report["ohlcv_conflicts"] == 0
    assert report["data_complete"]
    assert rows == ["live"]
    assert notes[0].status == "conflict"


def test_different_ohlcv_does_not_overwrite_or_advance(factory, calls) -> None:
    _store_live(factory, volume="9")
    client = _client(calls)
    outcome = _sync(factory, client, since=NOW - timedelta(minutes=1))
    assert outcome.status == "failed"
    assert get_checkpoint_value(factory) is None
    with factory() as session:
        volume = session.execute(text("SELECT volume FROM candles")).scalar_one()
        job = session.get(IngestionJob, outcome.job_id)
        note = list_quality_gaps(session, "BTC-USD")[0]
        report = build_report(session, now=NOW)
    assert note.status == "conflict" and note.conflict_kind == "ohlcv"
    assert note.bucket_time == NOW - timedelta(minutes=1)
    assert report["ohlcv_conflicts"] == 1 and not report["data_complete"]
    assert Decimal(volume) == Decimal("9")
    assert job is not None and job.status == "failed"


def test_rest_failure_is_recorded_and_the_next_run_continues(factory, calls) -> None:
    down = _client(calls, fail=True)
    failed = _sync(factory, down, since=NOW - timedelta(minutes=2), max_retries=1)
    assert failed.status == "failed"
    assert failed.job_id is not None
    assert get_checkpoint_value(factory) is None
    assert _candle_count(factory) == 0
    with factory() as session:
        first = session.get(IngestionJob, failed.job_id)
    assert first is not None and first.status == "failed" and first.error_detail

    recovered = _sync(factory, _client(calls), since=NOW - timedelta(minutes=2), max_retries=0)
    assert recovered.status == "succeeded"
    assert recovered.inserted == 2
    with factory() as session:
        statuses = [job.status for job in list_ingestion_jobs(session, "BTC-USD")]
    assert statuses == ["failed", "succeeded"]


def test_database_failure_rolls_back_the_checkpoint(factory, calls) -> None:
    client = _client(calls)

    def explode(_session: object) -> None:
        raise PersistenceError("postgresql://marketwatch:secret@localhost:5432/marketwatch")

    outcome = run_series(
        factory,
        client,
        SyncRequest(
            "BTC-USD",
            60,
            since=NOW - timedelta(minutes=2),
            page_delay_seconds=0,
            max_retries=0,
        ),
        clock=lambda: NOW,
        sleep=lambda _seconds: None,
        on_before_commit=explode,
    )
    assert outcome.status == "failed"
    assert "secret" not in (outcome.error or "")
    assert "***" in (outcome.error or "")
    assert get_checkpoint_value(factory) is None
    assert _candle_count(factory) == 0


def test_transient_fetch_retries_then_succeeds(factory, calls) -> None:
    attempts = {"count": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        attempts["count"] += 1
        if attempts["count"] < 3:
            raise httpx.ConnectError("timeout")
        return _page(request, omit=set())

    client = CoinbaseRestClient(
        transport=httpx.MockTransport(handler),
        sleep=lambda _seconds: None,
        max_retries=0,
    )
    slept: list[float] = []
    outcome = run_series(
        factory,
        client,
        SyncRequest(
            "BTC-USD",
            60,
            since=NOW - timedelta(minutes=1),
            page_delay_seconds=0,
            max_retries=2,
        ),
        clock=lambda: NOW,
        sleep=slept.append,
    )
    assert outcome.status == "succeeded"
    assert attempts["count"] == 3
    assert slept == [0.5, 1.0]


def test_interrupted_running_job_is_left_for_inspection(factory, calls) -> None:
    with factory() as session:
        job = start_ingestion_job(
            session,
            HistoricalCandles(
                product_id="BTC-USD",
                granularity=60,
                start=NOW - timedelta(minutes=1),
                end=NOW,
                candles=(),
                missing_timestamps=(),
                dropped_out_of_range=0,
                request_count=0,
            ),
        )
        job.status = "running"
        session.commit()
        stale_id = job.id
    outcome = _sync(factory, _client(calls), since=NOW - timedelta(minutes=1))
    assert outcome.status == "succeeded"
    with factory() as session:
        stale = session.get(IngestionJob, stale_id)
    assert stale is not None and stale.status == "running"


def test_backfill_job_type_stays_available(factory) -> None:
    with factory() as session:
        job = start_ingestion_job(
            session,
            HistoricalCandles(
                product_id="ETH-USD",
                granularity=300,
                start=NOW - timedelta(minutes=5),
                end=NOW,
                candles=(),
                missing_timestamps=(),
                dropped_out_of_range=0,
                request_count=0,
            ),
        )
        session.commit()
        assert job.job_type == "backfill"
        assert job.skipped_count == 0


def test_second_process_does_not_start_a_job(factory, sync_url: str) -> None:
    engine = create_db_engine(sync_url)
    with sync_lock(engine) as acquired:
        assert acquired
        code = sync_run(
            ["--product", "BTC-USD", "--granularity", "60", "--lookback-minutes", "5"],
            client=_client([]),
            clock=lambda: NOW,
            sleep=lambda _seconds: None,
            database_url=sync_url,
        )
    engine.dispose()
    assert code == 2
    with factory() as session:
        assert list_ingestion_jobs(session, "BTC-USD") == []


def test_scheduler_runs_two_cycles_without_waiting(factory, calls, sync_url: str) -> None:
    clock = _Mono()
    code = sync_run(
        [
            "--product",
            "BTC-USD",
            "--granularity",
            "60",
            "--since",
            "2026-12-13T09:58:00Z",
            "--overlap",
            "0",
            "--schedule",
            "--interval",
            "15",
            "--max-cycles",
            "2",
            "--max-retries",
            "0",
        ],
        client=_client(calls),
        clock=lambda: NOW,
        sleep=clock.sleep,
        monotonic=clock.monotonic,
        database_url=sync_url,
    )
    assert code == 0
    assert clock.now == 15
    with factory() as session:
        jobs = list_ingestion_jobs(session, "BTC-USD")
    assert [job.status for job in jobs] == ["succeeded", "succeeded"]
    assert jobs[1].persisted_count == 0
    assert _candle_count(factory) == 2


def test_schedule_continues_after_a_failed_cycle(factory, sync_url: str) -> None:
    attempts = {"count": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        attempts["count"] += 1
        if attempts["count"] == 1:
            raise httpx.ConnectError("down")
        return _page(request, omit=set())

    clock = _Mono()
    client = CoinbaseRestClient(
        transport=httpx.MockTransport(handler),
        sleep=lambda _seconds: None,
        max_retries=0,
    )
    code = sync_run(
        [
            "--product",
            "BTC-USD",
            "--granularity",
            "60",
            "--since",
            "2026-12-13T09:59:00Z",
            "--overlap",
            "0",
            "--schedule",
            "--interval",
            "5",
            "--max-cycles",
            "2",
            "--max-retries",
            "0",
        ],
        client=client,
        clock=lambda: NOW,
        sleep=clock.sleep,
        monotonic=clock.monotonic,
        database_url=sync_url,
    )
    assert code == 1
    assert attempts["count"] == 2
    with factory() as session:
        statuses = [job.status for job in list_ingestion_jobs(session, "BTC-USD")]
    assert statuses == ["failed", "succeeded"]


def test_status_reports_success_failure_freshness_and_gaps(
    factory, calls, capsys, sync_url: str
) -> None:
    _sync(factory, _client(calls), since=NOW - timedelta(minutes=1))
    with factory() as session:
        report = build_report(
            session, now=NOW + timedelta(seconds=30), products=("ETH-USD",), granularities=(60,)
        )
    assert report["operational_health"] == "ok"
    assert report["data_complete"] is False
    assert report["processed_coverage_complete"] is True
    assert report["requested_series_covered"] is False
    series = report["series"]
    assert isinstance(series, list)
    assert series[0]["data_fresh"] is True
    assert series[0]["checkpoint"] == "2026-12-13T10:00:00Z"
    assert report["missing_checkpoints"] == [{"product_id": "ETH-USD", "granularity_seconds": 60}]
    text = format_report(report)
    assert "Operational health: ok" in text
    assert "Coverage has not been established" in text

    with factory() as session:
        row = session.scalar(select(SyncCheckpoint))
        assert row is not None
        row.covered_until = NOW - timedelta(hours=1)
        upsert_quality_gap(
            session,
            "BTC-USD",
            kind="candle",
            status="unresolved",
            detected_at=NOW,
            granularity=60,
            bucket_time=NOW - timedelta(hours=2),
        )
        session.commit()
        stale = build_report(session, now=NOW)
    assert stale["data_complete"] is False
    assert stale["unresolved_candle_gaps"] == 1
    assert stale["series"][0]["data_fresh"] is False
    assert stale["series"][0]["operationally_healthy"] is True
    rendered = json.dumps(stale)
    assert "unresolved_candle_gaps" in rendered

    code = status_run(["--json"], clock=lambda: NOW, database_url=sync_url)
    assert code == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["unresolved_candle_gaps"] == 1


def test_sync_log_names_the_job_and_hides_secrets(factory, calls, caplog) -> None:
    caplog.set_level(logging.INFO, logger="marketwatch.sync")
    _sync(factory, _client(calls), since=NOW - timedelta(minutes=1))
    assert "job_id=" in caplog.text
    assert "BTC-USD" in caplog.text
    assert "granularity=60" in caplog.text
    assert "marketwatch:marketwatch" not in caplog.text


def test_revision_upgrades_and_downgrades(new_database) -> None:
    url = new_database()
    _alembic(url, "upgrade", "0004_sync_checkpoints")
    engine = create_db_engine(url)
    try:
        with engine.begin() as conn:
            conn.execute(
                text("""
                INSERT INTO markets (product_id, base_asset, quote_asset)
                VALUES ('BTC-USD', 'BTC', 'USD')
            """)
            )
            for minute, detail in enumerate(
                [
                    "Coinbase omitted this closed bucket. No candle was invented.",
                    "no trades while covered",
                ]
            ):
                conn.execute(
                    text("""
                    INSERT INTO quality_gaps
                        (market_id, kind, status, granularity_seconds,
                         bucket_time, detected_at, detail)
                    SELECT id, 'candle', 'empty', 60, :bucket, :now, :detail FROM markets
                """),
                    dict(bucket=NOW - timedelta(minutes=minute + 1), now=NOW, detail=detail),
                )
        _alembic(url, "upgrade", "head")
        with engine.connect() as conn:
            assert conn.execute(
                text("SELECT status, detected_at, last_attempt_at FROM quality_gaps ORDER BY id")
            ).all() == [("unresolved", NOW, None), ("empty", NOW, None)]
        assert "sync_checkpoints" in inspect(engine).get_table_names()
        columns = {column["name"] for column in inspect(engine).get_columns("ingestion_jobs")}
        assert {"job_type", "skipped_count"} <= columns
    finally:
        engine.dispose()
    _alembic(url, "downgrade", "0003_quality_bounds")
    engine = create_db_engine(url)
    try:
        names = set(inspect(engine).get_table_names())
        assert "sync_checkpoints" not in names
        assert "quality_gaps" in names
        columns = {column["name"] for column in inspect(engine).get_columns("ingestion_jobs")}
        assert "job_type" not in columns
        assert "skipped_count" not in columns
    finally:
        engine.dispose()
    _alembic(url, "upgrade", "head")


@pytest.fixture(scope="module")
def sync_url(new_database) -> str:
    url = new_database()
    _alembic(url, "upgrade", "head")
    return url


@pytest.fixture
def factory(sync_url: str):
    engine = create_db_engine(sync_url)
    session_factory = create_session_factory(engine)
    with session_factory() as session:
        session.execute(
            text(
                "TRUNCATE TABLE sync_checkpoints, quality_gaps, ingestion_jobs, candles, markets "
                "RESTART IDENTITY CASCADE"
            )
        )
        session.commit()
    yield session_factory
    engine.dispose()


@pytest.fixture
def calls() -> list[tuple[int, int, int, str]]:
    return []


def _sync(factory, client, *, now: datetime = NOW, **overrides):
    request = SyncRequest(
        product_id=overrides.pop("product_id", "BTC-USD"),
        granularity=overrides.pop("granularity", 60),
        page_delay_seconds=0,
        max_retries=overrides.pop("max_retries", 0),
        **overrides,
    )
    return run_series(
        factory,
        client,
        request,
        clock=lambda: now,
        sleep=lambda _seconds: None,
    )


def _client(calls, *, omit: set[datetime] | None = None, fail: bool = False) -> CoinbaseRestClient:
    skipped = omit or set()

    def handler(request: httpx.Request) -> httpx.Response:
        if fail:
            raise httpx.ConnectError("down")
        calls.append(
            (
                int(request.url.params["start"]),
                int(request.url.params["end"]),
                int(request.url.params["granularity"]),
                request.url.path,
            )
        )
        return _page(request, omit=skipped)

    return CoinbaseRestClient(
        transport=httpx.MockTransport(handler),
        sleep=lambda _seconds: None,
        max_retries=0,
    )


def _page(request: httpx.Request, *, omit: set[datetime]) -> httpx.Response:
    start = int(request.url.params["start"])
    end = int(request.url.params["end"])
    granularity = int(request.url.params["granularity"])
    rows = []
    cursor = start
    while cursor < end:
        moment = datetime.fromtimestamp(cursor, UTC)
        if moment not in omit:
            rows.append([cursor, "1", "2", "1", "2", "3"])
        cursor += granularity
    return httpx.Response(200, json=rows)


def _store_live(factory, *, volume: str) -> None:
    candle = Candle(
        product_id="BTC-USD",
        timestamp=NOW - timedelta(minutes=1),
        open=Decimal("1"),
        high=Decimal("2"),
        low=Decimal("1"),
        close=Decimal("2"),
        volume=Decimal(volume),
        granularity=60,
        provenance="live",
    )
    with factory() as session:
        insert_candles(session, [candle])
        session.commit()


def _candle_count(factory) -> int:
    with factory() as session:
        return count_candles(
            session,
            "BTC-USD",
            60,
            NOW - timedelta(hours=1),
            NOW + timedelta(hours=1),
        )


def get_checkpoint_value(factory) -> datetime | None:
    with factory() as session:
        return get_checkpoint(session, "BTC-USD", 60)


def _epoch(moment: datetime) -> int:
    return int(moment.timestamp())


class _Mono:
    def __init__(self) -> None:
        self.now = 0.0
        self.slept: list[float] = []

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.slept.append(seconds)
        self.now += seconds


def _alembic(url: str, action: str, revision: str) -> None:
    previous = os.environ.get("DATABASE_URL")
    os.environ["DATABASE_URL"] = url
    try:
        config = Config("alembic.ini")
        if action == "upgrade":
            command.upgrade(config, revision)
        else:
            command.downgrade(config, revision)
    finally:
        if previous is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = previous


def test_retry_rolls_back_to_existing_checkpoint_without_refetch(factory, calls) -> None:
    client = _client(calls)
    _sync(factory, client, since=NOW - timedelta(minutes=1))
    delays = []

    def fail_once(session):
        if not delays:
            raise PersistenceError("temporary failure")

    def check_rollback(delay):
        assert get_checkpoint_value(factory) == NOW
        assert _candle_count(factory) == 1
        delays.append(delay)

    later = NOW + timedelta(minutes=1)
    result = run_series(
        factory,
        client,
        SyncRequest("BTC-USD", 60, overlap_buckets=0, max_retries=1),
        clock=lambda: later,
        sleep=check_rollback,
        on_before_commit=fail_once,
    )
    assert delays == [0.5]
    assert len(calls) == 2
    assert result.status == "succeeded" and result.inserted == 1
    assert get_checkpoint_value(factory) == later
    assert _candle_count(factory) == 2


def test_permanent_http_error_does_not_retry(factory, calls) -> None:
    def reject(request):
        calls.append(request)
        return httpx.Response(400, text="invalid")

    with CoinbaseRestClient(transport=httpx.MockTransport(reject)) as client:
        result = _sync(factory, client, max_retries=2)
    assert result.status == "failed"
    assert len(calls) == 1


def test_scheduler_sigint_finishes_active_job(factory, sync_url) -> None:
    original = signal.getsignal(signal.SIGINT)

    def interrupt(request):
        handler = signal.getsignal(signal.SIGINT)
        assert callable(handler) and handler is not original
        handler(signal.SIGINT, None)
        return _page(request, omit=set())

    with CoinbaseRestClient(transport=httpx.MockTransport(interrupt)) as client:
        code = sync_run(
            [
                "--product",
                "BTC-USD",
                "--lookback-minutes",
                "1",
                "--schedule",
                "--max-cycles",
                "2",
                "--interval",
                "0.01",
            ],
            client=client,
            database_url=sync_url,
            clock=lambda: NOW,
        )
    assert code == 130
    assert signal.getsignal(signal.SIGINT) is original
    with factory() as session:
        assert [j.status for j in list_ingestion_jobs(session, "BTC-USD")] == ["succeeded"]
    assert get_checkpoint_value(factory) == NOW


def test_status_product_alone_checks_both_intervals(factory, sync_url, capsys) -> None:
    assert status_run(["--product", "ETH-USD", "--json"], database_url=sync_url) == 0
    missing = json.loads(capsys.readouterr().out)["missing_checkpoints"]
    assert [item["granularity_seconds"] for item in missing] == [60, 300]


def test_invalid_request_budget_is_refused_before_job(factory, calls) -> None:
    outcome = _sync(factory, _client(calls), max_requests=25)
    assert outcome.status == "failed" and outcome.job_id is None
    assert not calls


@pytest.mark.parametrize("fail", [False, True])
def test_unrepaired_gap_preserves_detection_and_waits(factory, calls, fail):
    hole = NOW - timedelta(minutes=5)
    detected = NOW - timedelta(hours=1)
    _sync(factory, _client(calls), lookback_minutes=1)
    with factory.begin() as session:
        upsert_quality_gap(
            session,
            "BTC-USD",
            kind="candle",
            status="unresolved",
            detected_at=detected,
            granularity=60,
            bucket_time=hole,
            detail="original evidence",
        )
    result = _sync(factory, _client(calls, omit={hole}, fail=fail), overlap_buckets=0)
    assert result.status == ("failed" if fail else "succeeded")
    with factory() as session:
        note = list_quality_gaps(session, "BTC-USD")[0]
        assert note.status == "unresolved" and note.detail == "original evidence"
        assert note.detected_at == detected and note.last_attempt_at == NOW
        assert not build_report(session, now=NOW)["data_complete"]
    client = _client(calls)
    assert _sync(factory, client, overlap_buckets=0).request_count == 0
    _sync(factory, client, overlap_buckets=0, now=NOW + timedelta(seconds=899))
    assert calls[-1][0] == _epoch(NOW)
    _sync(factory, client, overlap_buckets=0, now=NOW + timedelta(seconds=900))
    assert calls[-1][0] == _epoch(hole)
    with factory() as session:
        assert list_quality_gaps(session, "BTC-USD")[0].status == "resolved"


@pytest.mark.parametrize("status", ["conflict", "empty"])
def test_omission_preserves_prior_evidence(factory, calls, status):
    hole = NOW - timedelta(minutes=1)
    with factory.begin() as session:
        upsert_quality_gap(
            session,
            "BTC-USD",
            kind="candle",
            status=status,
            detected_at=NOW,
            granularity=60,
            bucket_time=hole,
            detail="live evidence",
        )
    outcome = _sync(factory, _client(calls, omit={hole}), lookback_minutes=1)
    assert outcome.empty == int(status == "empty") and _candle_count(factory) == 0
    with factory() as session:
        note = list_quality_gaps(session, "BTC-USD")[0]
        assert note.status == status and note.detail == "live evidence"
        assert build_report(session, now=NOW)["data_complete"] == (status == "empty")


@pytest.mark.parametrize("fail", [False, True])
def test_overlap_refreshes_retry_time_without_forcing_dedicated_fetch(factory, calls, fail):
    hole = NOW - timedelta(minutes=1)
    client = _client(calls, omit={hole})
    _sync(factory, client, lookback_minutes=1)
    later = NOW + timedelta(minutes=1)
    result = _sync(factory, _client(calls, omit={hole}, fail=fail), now=later, overlap_buckets=1)
    assert result.status == ("failed" if fail else "succeeded")
    with factory() as session:
        note = list_quality_gaps(session, "BTC-USD")[0]
        assert note.detected_at == NOW and note.last_attempt_at == later
    _sync(factory, client, now=NOW + timedelta(minutes=15), overlap_buckets=0)
    assert calls[-1][0] == _epoch(NOW if fail else later)


def test_backfill_cannot_hide_incremental_failure(factory, calls):
    _sync(factory, _client(calls), lookback_minutes=1)
    failed = _sync(factory, _client(calls, fail=True))
    with factory.begin() as session:
        job = start_ingestion_job(
            session,
            HistoricalCandles(
                product_id="BTC-USD",
                granularity=60,
                start=NOW - timedelta(minutes=1),
                end=NOW,
                candles=(),
                missing_timestamps=(),
                dropped_out_of_range=0,
                request_count=0,
            ),
        )
        complete_ingestion_job(session, job.id, 0)
    with factory() as session:
        report = build_report(session, now=NOW, job_limit=1)
    assert report["recent_jobs"][0]["job_type"] == "backfill"
    assert report["operational_health"] == "attention"
    assert report["series"][0]["last_job"]["id"] == failed.job_id


@pytest.mark.parametrize("limit", ["-1", "0", "1001"])
def test_invalid_status_limit(limit):
    with pytest.raises(SystemExit) as exc:
        status_run(["--limit", limit])
    assert exc.value.code == 2


def test_status_read_error_is_sanitized(monkeypatch, capsys):
    from sqlalchemy.exc import OperationalError

    def unavailable(*args, **kwargs):
        raise OperationalError("password=secret", None, Exception("down"))

    monkeypatch.setattr("marketwatch.services.status.build_report", unavailable)
    assert status_run([], database_url="postgresql://user:secret@localhost/db") == 1
    err = capsys.readouterr().err
    assert "PostgreSQL" in err and "secret" not in err


@pytest.mark.parametrize("stage", ["get_checkpoint", "start_incremental_job"])
def test_setup_failure_isolated_per_series(factory, calls, monkeypatch, stage):
    from marketwatch.services import sync

    original = getattr(sync, stage)

    def unreliable(session, product, *args):
        if product == "BTC-USD":
            raise PersistenceError("password=secret")
        return original(session, product, *args)

    monkeypatch.setattr(sync, stage, unreliable)
    outcomes = run_once(
        factory,
        _client(calls),
        [SyncRequest(p, 60, lookback_minutes=1) for p in ("BTC-USD", "ETH-USD")],
        clock=lambda: NOW,
        sleep=lambda _: None,
    )
    assert [o.status for o in outcomes] == ["failed", "succeeded"]
    assert outcomes[0].job_id is None and "secret" not in outcomes[0].error


@pytest.mark.parametrize("granularity", [60, 300])
def test_initial_range_alignment(granularity):
    options = dict(
        now=NOW, granularity=granularity, covered_until=None, lookback_minutes=1, overlap_buckets=0
    )
    assert plan_sync(**options, since=None).start == NOW - timedelta(seconds=granularity)
    with pytest.raises(HistoricalRangeError, match="align"):
        plan_sync(**options, since=NOW - timedelta(seconds=61))


@pytest.mark.parametrize("setting", ["interval_seconds", "slice_seconds"])
@pytest.mark.parametrize("value", [0, -1, float("nan"), float("inf")])
def test_invalid_schedule_timing(setting, value):
    options = dict(interval_seconds=1, slice_seconds=0.25)
    options[setting] = value
    with pytest.raises(ValueError):
        run_schedule(
            lambda: None, stop=lambda: True, sleep=lambda _: None, monotonic=lambda: 0, **options
        )


@pytest.mark.parametrize(("header", "delay"), [("4", 4), ("999", 30), ("NaN", 0.5)])
def test_sync_retry_after(factory, header, delay):
    sleeps = []

    def handler(request):
        if not sleeps:
            return httpx.Response(429, headers={"Retry-After": header})
        return _page(request, omit=set())

    with CoinbaseRestClient(transport=httpx.MockTransport(handler), max_retries=0) as client:
        outcome = run_series(
            factory,
            client,
            SyncRequest("BTC-USD", 60, lookback_minutes=1, max_retries=1),
            clock=lambda: NOW,
            sleep=sleeps.append,
        )
    assert outcome.status == "succeeded" and sleeps == [delay]


def test_excessive_retries_rejected(factory, calls):
    result = _sync(factory, _client(calls), max_retries=9)
    assert result.status == "failed" and result.job_id is None and not calls


def test_lock_acquisition_error_closes_detached_connection():
    engine = MagicMock()
    conn = engine.connect.return_value
    conn.execute.side_effect = RuntimeError("acquire")
    conn.close.side_effect = RuntimeError("close")
    with pytest.raises(RuntimeError, match="acquire"), sync_lock(engine):
        pytest.fail("unreachable")
    conn.detach.assert_called_once()
    conn.close.assert_called_once()


@pytest.mark.parametrize("body_error", [True, False])
def test_unlock_failure_closes_and_preserves_body_exception(body_error):
    engine = MagicMock()
    conn = engine.connect.return_value
    conn.execute.side_effect = [MagicMock(), RuntimeError("unlock")]
    with pytest.raises(RuntimeError, match="body" if body_error else "unlock"), sync_lock(engine):
        if body_error:
            raise RuntimeError("body")
    conn.detach.assert_called_once()
    conn.close.assert_called_once()
