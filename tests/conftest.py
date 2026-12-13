"""PostgreSQL databases owned exclusively by the current pytest session."""

from uuid import uuid4

import psycopg
import pytest
from psycopg import sql
from sqlalchemy.engine import make_url

ADMIN_URL = "postgresql://marketwatch:marketwatch@127.0.0.1:5432/postgres"


@pytest.fixture(scope="session")
def new_database():
    """Never recreate or disconnect users from a pre-existing database."""
    created = []

    def create() -> str:
        name = "marketwatch_test_" + uuid4().hex
        with psycopg.connect(ADMIN_URL, autocommit=True) as connection:
            connection.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
        created.append(name)
        return (
            make_url(ADMIN_URL)
            .set(drivername="postgresql+psycopg", database=name)
            .render_as_string(hide_password=False)
        )

    yield create
    with psycopg.connect(ADMIN_URL, autocommit=True) as connection:
        for name in created:
            connection.execute(
                sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(name))
            )
