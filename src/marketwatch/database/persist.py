"""Store a historical download and record the ingestion job.

The job row is committed before the candle batch. The candle batch then
runs in its own transaction. On success the job is marked succeeded. On
failure that transaction rolls back, so a conflict cannot leave a partial
batch, and a second transaction marks the job failed.

A connection failure while opening the engine or creating the job has no
job row to update. That failure is reported as ``PersistenceError`` and is
not followed by an attempt to mark a job failed.
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass

from sqlalchemy import Engine, text
from sqlalchemy.exc import OperationalError

from marketwatch.database.errors import DatabaseError, PersistenceError
from marketwatch.database.repository import (
    complete_ingestion_job,
    fail_ingestion_job,
    insert_candles,
    start_ingestion_job,
)
from marketwatch.database.session import create_db_engine, create_session_factory
from marketwatch.ingestion.history import HistoricalCandles

logger = logging.getLogger(__name__)

_URL_PASSWORD = re.compile(r"(://[^/\s:@]+:)[^@\s/]+@")
_PASSWORD_PARAM = re.compile(r"(?i)(password=)[^\s&]+")


@dataclass(frozen=True, slots=True)
class StoredIngestionJob:
    """The job row after a finished database persistence attempt."""

    id: int
    status: str
    received_count: int
    persisted_count: int
    missing_count: int
    error_detail: str | None = None


def persist_historical_candles(
    download: HistoricalCandles,
    *,
    database_url: str | None = None,
) -> StoredIngestionJob:
    """Insert ``download`` and return the completed job summary."""
    try:
        engine = create_db_engine(database_url)
    except DatabaseError:
        raise
    except OperationalError as exc:
        raise PersistenceError(_connection_message(exc)) from exc
    try:
        _verify_connection(engine)
        return _persist_with_engine(engine, download)
    finally:
        engine.dispose()


def _persist_with_engine(engine: Engine, download: HistoricalCandles) -> StoredIngestionJob:
    factory = create_session_factory(engine)
    try:
        with factory() as session:
            with session.begin():
                job = start_ingestion_job(session, download)
                job_id = job.id
                received = job.received_count
                missing = job.missing_count
    except DatabaseError:
        raise
    except OperationalError as exc:
        raise PersistenceError(_connection_message(exc)) from exc

    try:
        with factory() as session:
            with session.begin():
                counts = insert_candles(session, download.candles)
                finished = complete_ingestion_job(session, job_id, counts.inserted)
                return StoredIngestionJob(
                    id=finished.id,
                    status=finished.status,
                    received_count=received,
                    persisted_count=finished.persisted_count,
                    missing_count=missing,
                )
    except Exception as exc:
        _mark_failed(engine, job_id, exc)
        if isinstance(exc, DatabaseError):
            raise
        raise PersistenceError(_public_error(exc)) from exc


def _verify_connection(engine: Engine) -> None:
    """Open one connection before a job row exists."""
    try:
        with engine.connect() as connection:
            connection.execute(text("SELECT 1"))
    except OperationalError as exc:
        raise PersistenceError(_connection_message(exc)) from exc


def _mark_failed(engine: Engine, job_id: int, original: Exception) -> None:
    """Record ``original`` on an existing job.

    A failure here is logged and then discarded so the caller can raise
    ``original`` unchanged. The log text does not include database passwords.
    """
    factory = create_session_factory(engine)
    try:
        with factory() as session:
            with session.begin():
                fail_ingestion_job(session, job_id, _public_error(original))
    except Exception as mark_exc:
        logger.error(
            "Could not record failure for ingestion job %s: %s",
            job_id,
            _redact(f"{type(mark_exc).__name__}: {mark_exc}"),
        )


def _connection_message(exc: BaseException) -> str:
    return f"PostgreSQL connection failed: {_redact(str(exc))}"


def _public_error(exc: BaseException) -> str:
    if isinstance(exc, OperationalError):
        return _connection_message(exc)
    return _redact(str(exc))


def _redact(text: str) -> str:
    redacted = _URL_PASSWORD.sub(r"\1***@", text)
    return _PASSWORD_PARAM.sub(r"\1***", redacted)
