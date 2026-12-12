"""Engine and session construction.

Sessions are short-lived. Callers commit or roll back explicitly. This
module does not create tables; Alembic owns the schema.
"""

from __future__ import annotations

from sqlalchemy import Engine
from sqlalchemy.orm import Session, sessionmaker

from marketwatch.database.settings import load_database_settings


def create_db_engine(url: str | None = None) -> Engine:
    """Create an engine. ``pool_pre_ping`` drops connections PostgreSQL already closed."""
    settings = load_database_settings(url)
    from sqlalchemy import create_engine

    return create_engine(settings.url, pool_pre_ping=True)


def create_session_factory(engine: Engine) -> sessionmaker[Session]:
    """Return a session factory that keeps attributes available after commit."""
    return sessionmaker(bind=engine, expire_on_commit=False)
