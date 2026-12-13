"""PostgreSQL integration tests for historical candle persistence."""

from __future__ import annotations

import logging
import os
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import httpx
import psycopg
import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import inspect, text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError, OperationalError

from marketwatch.database.errors import CandleConflictError, DatabaseConfigError, PersistenceError
from marketwatch.database.models import CandleRow
from marketwatch.database.persist import persist_historical_candles
from marketwatch.database.repository import (
    count_candles,
    get_or_create_market,
    insert_candles,
    list_ingestion_jobs,
    query_candles,
)
from marketwatch.database.session import create_db_engine, create_session_factory
from marketwatch.database.settings import load_database_settings
from marketwatch.ingestion.candles import parse_candle
from marketwatch.ingestion.cli import run
from marketwatch.ingestion.client import CoinbaseRestClient
from marketwatch.ingestion.history import HistoricalCandles

START = datetime(2026, 12, 9, 12, 0, tzinfo=UTC)
ADMIN_URL = "postgresql://marketwatch:marketwatch@localhost:5432/postgres"
TEST_DATABASE = "marketwatch_test"
MIGRATION_DATABASE = "marketwatch_migration"


def test_missing_database_url_is_rejected(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DATABASE_URL", raising=False)
    with pytest.raises(DatabaseConfigError, match="DATABASE_URL"):
        load_database_settings(load_env_file=False)


def test_plain_postgresql_url_uses_the_psycopg_driver() -> None:
    settings = load_database_settings(
        "postgresql://marketwatch:marketwatch@localhost:5432/marketwatch",
        load_env_file=False,
    )
    assert settings.url.startswith("postgresql+psycopg://")
    assert settings.url.endswith("/marketwatch")


def test_alembic_upgrade_and_downgrade_on_a_fresh_database() -> None:
    _recreate_database(MIGRATION_DATABASE)
    url = _sqlalchemy_url(MIGRATION_DATABASE)
    _alembic(url, "upgrade", "head")
    engine = create_db_engine(url)
    try:
        names = set(inspect(engine).get_table_names())
        assert {"markets", "candles", "ingestion_jobs", "quality_gaps"} <= names
        _alembic(url, "downgrade", "base")
        remaining = set(inspect(engine).get_table_names())
        assert "markets" not in remaining
        assert "candles" not in remaining
        assert "ingestion_jobs" not in remaining
        assert "quality_gaps" not in remaining
        _alembic(url, "upgrade", "head")
        restored = set(inspect(engine).get_table_names())
        assert {"markets", "candles", "ingestion_jobs", "quality_gaps"} <= restored
    finally:
        engine.dispose()


def test_market_is_created_once(db_session) -> None:
    first = get_or_create_market(db_session, "BTC-USD")
    second = get_or_create_market(db_session, "ETH-USD")
    again = get_or_create_market(db_session, "BTC-USD")
    db_session.commit()

    assert first.id == again.id
    assert first.base_asset == "BTC"
    assert first.quote_asset == "USD"
    assert second.base_asset == "ETH"
    assert second.product_id == "ETH-USD"


def test_batch_insert_query_order_and_decimal_precision(db_session) -> None:
    later = _candle(2, close="30.125", volume="12.34724375")
    earliest = _candle(0, close="30.00000001", volume="0.00000001")
    middle = _candle(1)
    with db_session.begin():
        counts = insert_candles(db_session, [later, earliest, middle])

    stored = query_candles(
        db_session,
        "BTC-USD",
        60,
        START,
        START + timedelta(minutes=3),
    )
    assert counts.inserted == 3
    assert [candle.timestamp for candle in stored] == [
        START,
        START + timedelta(minutes=1),
        START + timedelta(minutes=2),
    ]
    assert stored[0].timestamp.tzinfo is not None
    assert stored[0].close == Decimal("30.00000001")
    assert stored[2].volume == Decimal("12.34724375")
    assert stored[0].provenance == "backfill"
    window = query_candles(
        db_session,
        "BTC-USD",
        60,
        START + timedelta(minutes=1),
        START + timedelta(minutes=2),
    )
    assert [candle.timestamp for candle in window] == [START + timedelta(minutes=1)]
    assert count_candles(db_session, "BTC-USD", 60, START, START + timedelta(minutes=3)) == 3


def test_duplicate_batch_is_idempotent_and_conflict_rolls_back(db_session) -> None:
    with db_session.begin():
        insert_candles(db_session, [_candle(0, close="30")])

    with db_session.begin():
        second = insert_candles(db_session, [_candle(0, close="30"), _candle(1, close="31")])
    assert second.inserted == 1
    assert second.already_stored == 1
    assert count_candles(db_session, "BTC-USD", 60, START, START + timedelta(minutes=2)) == 2
    db_session.commit()

    with pytest.raises(CandleConflictError, match="not overwritten"):
        with db_session.begin():
            insert_candles(db_session, [_candle(0, close="35"), _candle(2, close="32")])

    stored = query_candles(db_session, "BTC-USD", 60, START, START + timedelta(minutes=3))
    assert [candle.timestamp for candle in stored] == [START, START + timedelta(minutes=1)]
    assert stored[0].close == Decimal("30")


def test_database_constraints_reject_invalid_rows(db_session) -> None:
    market = get_or_create_market(db_session, "BTC-USD")
    db_session.flush()
    db_session.add(
        CandleRow(
            market_id=market.id,
            bucket_time=START,
            granularity_seconds=60,
            open=Decimal("20"),
            high=Decimal("40"),
            low=Decimal("10"),
            close=Decimal("30"),
            volume=Decimal("-1"),
            provenance="backfill",
        )
    )
    with pytest.raises(IntegrityError):
        db_session.commit()
    db_session.rollback()


def test_pipeline_persistence_is_idempotent_and_records_jobs(
    db_session,
    postgres_url: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    download = HistoricalCandles(
        product_id="ETH-USD",
        granularity=60,
        start=START,
        end=START + timedelta(minutes=2),
        candles=(_candle(0, product="ETH-USD"),),
        missing_timestamps=(START + timedelta(minutes=1),),
        dropped_out_of_range=1,
        request_count=1,
    )
    first = persist_historical_candles(download, database_url=postgres_url)
    second = persist_historical_candles(download, database_url=postgres_url)

    assert first.status == "succeeded"
    assert first.persisted_count == 1
    assert first.received_count == 1
    assert first.missing_count == 1
    assert second.persisted_count == 0
    assert count_candles(db_session, "ETH-USD", 60, START, START + timedelta(minutes=2)) == 1
    jobs = list_ingestion_jobs(db_session, "ETH-USD")
    assert [job.status for job in jobs] == ["succeeded", "succeeded"]
    assert jobs[1].persisted_count == 0
    assert jobs[0].missing_count == 1

    conflict = HistoricalCandles(
        product_id="ETH-USD",
        granularity=60,
        start=START,
        end=START + timedelta(minutes=1),
        candles=(_candle(0, product="ETH-USD", close="35"),),
        missing_timestamps=(),
        dropped_out_of_range=0,
        request_count=1,
    )
    with pytest.raises(CandleConflictError):
        persist_historical_candles(conflict, database_url=postgres_url)
    db_session.expire_all()
    assert query_candles(db_session, "ETH-USD", 60, START, START + timedelta(minutes=1))[
        0
    ].close == Decimal("30")
    failed = list_ingestion_jobs(db_session, "ETH-USD")[-1]
    assert failed.status == "failed"
    assert failed.persisted_count == 0
    assert failed.error_detail

    monkeypatch.setenv("DATABASE_URL", postgres_url)

    def handler(_request: httpx.Request) -> httpx.Response:
        seconds = int((START - datetime(1970, 1, 1, tzinfo=UTC)).total_seconds())
        return httpx.Response(200, json=[[seconds, "10", "40", "20", "30", "1.50"]])

    with CoinbaseRestClient(
        transport=httpx.MockTransport(handler), sleep=lambda _s: None
    ) as client:
        code = run(
            [
                "--product",
                "BTC-USD",
                "--start",
                "2026-12-09T12:00:00Z",
                "--end",
                "2026-12-09T12:01:00Z",
                "--granularity",
                "60",
                "--persist",
                "database",
            ],
            client=client,
        )
    assert code == 0
    assert count_candles(db_session, "BTC-USD", 60, START, START + timedelta(minutes=1)) == 1


def test_compose_publishes_postgres_on_localhost_only() -> None:
    compose = Path("docker-compose.yml").read_text(encoding="utf-8")
    assert "${POSTGRES_BIND:-127.0.0.1}:${POSTGRES_PORT:-5432}:5432" in compose
    assert "marketwatch_postgres:/var/lib/postgresql/data" in compose
    assert "marketwatch_postgres:" in compose


def test_unreachable_database_raises_persistence_error() -> None:
    secret = "super-secret-password"
    download = _one_download()
    url = f"postgresql+psycopg://marketwatch:{secret}@127.0.0.1:1/marketwatch?connect_timeout=2"
    with pytest.raises(PersistenceError, match="PostgreSQL connection failed") as caught:
        persist_historical_candles(download, database_url=url)
    assert secret not in str(caught.value)


def test_job_creation_failure_does_not_mark_a_job(
    db_session,
    postgres_url: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    marked: list[int] = []

    def fail_start(_session, _download):
        raise OperationalError("INSERT", {}, Exception("connection to server failed"))

    monkeypatch.setattr("marketwatch.database.persist.start_ingestion_job", fail_start)
    monkeypatch.setattr(
        "marketwatch.database.persist._mark_failed",
        lambda _engine, job_id, _exc: marked.append(job_id),
    )

    with pytest.raises(PersistenceError, match="PostgreSQL connection failed"):
        persist_historical_candles(_one_download(), database_url=postgres_url)

    assert marked == []
    assert list_ingestion_jobs(db_session, "BTC-USD") == []


def test_failed_job_update_is_logged_without_credentials(
    db_session,
    postgres_url: str,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    secret = "super-secret-password"
    persist_historical_candles(_one_download(), database_url=postgres_url)

    def fail_update(_session, _job_id, _error):
        raise RuntimeError(f"postgresql://marketwatch:{secret}@127.0.0.1/marketwatch")

    monkeypatch.setattr("marketwatch.database.persist.fail_ingestion_job", fail_update)
    conflict = HistoricalCandles(
        product_id="BTC-USD",
        granularity=60,
        start=START,
        end=START + timedelta(minutes=1),
        candles=(_candle(0, close="35"),),
        missing_timestamps=(),
        dropped_out_of_range=0,
        request_count=1,
    )
    log = logging.getLogger("marketwatch.database.persist")
    previous_level = log.level
    was_disabled = log.disabled
    log.disabled = False
    log.addHandler(caplog.handler)
    log.setLevel(logging.ERROR)
    try:
        with pytest.raises(CandleConflictError):
            persist_historical_candles(conflict, database_url=postgres_url)
    finally:
        log.removeHandler(caplog.handler)
        log.setLevel(previous_level)
        log.disabled = was_disabled

    assert "Could not record failure for ingestion job" in caplog.text
    assert secret not in caplog.text
    assert "***@" in caplog.text
    db_session.expire_all()
    assert list_ingestion_jobs(db_session, "BTC-USD")[-1].status == "running"
    assert query_candles(db_session, "BTC-USD", 60, START, START + timedelta(minutes=1))[
        0
    ].close == Decimal("30")


def test_connection_error_after_job_creation_redacts_credentials(
    db_session,
    postgres_url: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    secret = "super-secret-password"

    def explode(_session, _candles):
        raise OperationalError(
            "INSERT",
            {},
            Exception(f"postgresql://marketwatch:{secret}@127.0.0.1/marketwatch"),
        )

    monkeypatch.setattr("marketwatch.database.persist.insert_candles", explode)
    with pytest.raises(PersistenceError, match="PostgreSQL connection failed") as caught:
        persist_historical_candles(_one_download(), database_url=postgres_url)

    assert secret not in str(caught.value)
    db_session.expire_all()
    failed = list_ingestion_jobs(db_session, "BTC-USD")[-1]
    assert failed.status == "failed"
    assert failed.persisted_count == 0
    assert secret not in (failed.error_detail or "")
    assert "***@" in (failed.error_detail or "")


def _one_download() -> HistoricalCandles:
    return HistoricalCandles(
        product_id="BTC-USD",
        granularity=60,
        start=START,
        end=START + timedelta(minutes=1),
        candles=(_candle(0),),
        missing_timestamps=(),
        dropped_out_of_range=0,
        request_count=1,
    )


@pytest.fixture(scope="session")
def postgres_url() -> str:
    _recreate_database(TEST_DATABASE)
    url = _sqlalchemy_url(TEST_DATABASE)
    _alembic(url, "upgrade", "head")
    return url


@pytest.fixture
def db_session(postgres_url: str):
    engine = create_db_engine(postgres_url)
    factory = create_session_factory(engine)
    with factory() as session:
        session.execute(
            text(
                "TRUNCATE TABLE quality_gaps, ingestion_jobs, candles, markets "
                "RESTART IDENTITY CASCADE"
            )
        )
        session.commit()
        yield session
        session.rollback()
    engine.dispose()


def _candle(
    minute: int,
    *,
    product: str = "BTC-USD",
    close: str = "30",
    volume: str = "1.50",
):
    moment = START + timedelta(minutes=minute)
    seconds = int((moment - datetime(1970, 1, 1, tzinfo=UTC)).total_seconds())
    return parse_candle(product, 60, [seconds, "10", "40", "20", close, volume])


def _recreate_database(name: str) -> None:
    try:
        connection = psycopg.connect(ADMIN_URL, autocommit=True)
    except psycopg.OperationalError as exc:
        pytest.fail(
            "PostgreSQL is not available at localhost:5432. "
            f"Start it with docker compose up -d --wait. {exc}"
        )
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


def _sqlalchemy_url(database: str) -> str:
    return (
        make_url(ADMIN_URL)
        .set(drivername="postgresql+psycopg", database=database)
        .render_as_string(hide_password=False)
    )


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
