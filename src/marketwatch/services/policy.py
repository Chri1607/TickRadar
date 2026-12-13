"""Shared rules for incremental sync: secrets, retries, and the process lock.

Importing this module does not start a job or open a connection.
"""

from __future__ import annotations

import re
from collections.abc import Iterator
from contextlib import contextmanager

from sqlalchemy import Engine, text
from sqlalchemy.exc import OperationalError

from marketwatch.database.errors import CandleConflictError, PersistenceError
from marketwatch.ingestion.errors import (
    CandleValidationError,
    CoinbaseConnectionError,
    CoinbaseStatusError,
    HistoricalRangeError,
)

# One lock for the whole sync process. A second process sees it as busy.
# It is released when this connection closes, including after a crash.
# It does not mark another process's running job as failed.
ADVISORY_LOCK_KEY = 714071

_URL_PASSWORD = re.compile(r"(://[^:/?#]+:)[^@]+@")
_PASSWORD_PARAM = re.compile(r"(password=)[^&\s]+", re.IGNORECASE)


def redact_secrets(value: str) -> str:
    """Remove database passwords from a message before it is stored or logged."""
    redacted = _URL_PASSWORD.sub(r"\1***@", value)
    return _PASSWORD_PARAM.sub(r"\1***", redacted)


def is_transient(exc: BaseException) -> bool:
    """Return whether one more attempt might succeed.

    A value conflict, a rejected range, and a malformed candle are permanent
    for this run. Connection loss, a retryable HTTP status, and a database
    operational error are not.
    """
    if isinstance(exc, (CandleConflictError, HistoricalRangeError, CandleValidationError)):
        return False
    if isinstance(exc, CoinbaseStatusError):
        return exc.status_code in {408, 429} or 500 <= exc.status_code <= 599
    if isinstance(exc, (CoinbaseConnectionError, PersistenceError)):
        return True
    return isinstance(exc, OperationalError)


@contextmanager
def sync_lock(engine: Engine) -> Iterator[bool]:
    """Hold the PostgreSQL advisory lock for the life of this process.

    Detach this one long-lived connection before the first lock query.
    Closing it ends the physical session even if acquisition or unlock fails.
    """
    connection = engine.connect()
    primary = None
    acquired = False
    try:
        connection.detach()
        acquired = bool(
            connection.execute(
                text("SELECT pg_try_advisory_lock(:key)"),
                {"key": ADVISORY_LOCK_KEY},
            ).scalar()
        )
        connection.commit()
        yield acquired
    except BaseException as exc:
        primary = exc
        raise
    finally:
        cleanup = None
        try:
            if acquired:
                released = connection.execute(
                    text("SELECT pg_advisory_unlock(:key)"),
                    {"key": ADVISORY_LOCK_KEY},
                ).scalar()
                if not released:
                    raise PersistenceError("PostgreSQL no longer holds the sync lock.")
                connection.commit()
        except BaseException as exc:
            cleanup = exc
        try:
            connection.close()
        except BaseException as exc:
            cleanup = cleanup or exc
        if cleanup is not None:
            if primary is None:
                raise cleanup
            primary.add_note(f"Lock cleanup also failed ({type(cleanup).__name__}).")
