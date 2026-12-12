"""Database URL loading.

``DATABASE_URL`` is the application setting. A local ``.env`` file is read
with ``setdefault``, so an existing process environment wins. The file is
optional. JSON-only ingestion never calls this module.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from sqlalchemy.engine import make_url
from sqlalchemy.engine.url import URL

from marketwatch.database.errors import DatabaseConfigError

_ENV_FILE = Path(".env")


@dataclass(frozen=True, slots=True)
class DatabaseSettings:
    """Connection settings for one SQLAlchemy engine."""

    url: str


def load_database_settings(
    url: str | None = None,
    *,
    load_env_file: bool = True,
) -> DatabaseSettings:
    """Return the SQLAlchemy URL, rewritten to the psycopg driver."""
    if url is None:
        if load_env_file:
            load_local_env()
        url = os.environ.get("DATABASE_URL")
    if url is None or not url.strip():
        raise DatabaseConfigError(
            "DATABASE_URL is required. Copy .env.example to .env for the local "
            "Docker database, or set DATABASE_URL in the environment."
        )
    parsed = _parse_url(url.strip())
    return DatabaseSettings(url=parsed.render_as_string(hide_password=False))


def load_local_env(path: Path = _ENV_FILE) -> None:
    """Load KEY=VALUE lines that are not already set in the environment."""
    if not path.is_file():
        return
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


def _parse_url(url: str) -> URL:
    try:
        parsed = make_url(url)
    except Exception as exc:
        raise DatabaseConfigError(f"DATABASE_URL is not a valid database URL: {exc}") from exc
    driver = parsed.drivername
    if driver in {"postgresql", "postgres"}:
        parsed = parsed.set(drivername="postgresql+psycopg")
    elif driver != "postgresql+psycopg":
        raise DatabaseConfigError(
            "DATABASE_URL must use PostgreSQL. Example: "
            "postgresql+psycopg://marketwatch:marketwatch@localhost:5432/marketwatch"
        )
    if not parsed.database:
        raise DatabaseConfigError("DATABASE_URL must include a database name.")
    return parsed
