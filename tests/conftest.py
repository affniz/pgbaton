import os
import uuid

import psycopg
import pytest
from psycopg_pool import AsyncConnectionPool

import pgbaton

DSN = os.environ.get("DATABASE_URL", "postgresql://postgres:postgres@localhost/pgbaton_test")


@pytest.fixture
def dsn() -> str:
    return DSN


@pytest.fixture
def schema():
    """A fresh pgbaton schema per test, dropped afterwards."""
    name = f"t_{uuid.uuid4().hex[:12]}"
    with psycopg.connect(DSN, autocommit=True) as conn:
        pgbaton.install(conn, name)
        # A table for tests' own "business" writes.
        conn.execute(f"CREATE TABLE {name}.work (id serial PRIMARY KEY, note text)")
    yield name
    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute(f"DROP SCHEMA {name} CASCADE")


# The connection fixtures depend on `schema` so they close before it's dropped: an open
# transaction would otherwise block the DROP.
@pytest.fixture
def conn(schema):
    with psycopg.connect(DSN) as c:
        yield c


@pytest.fixture
def autoconn(schema):
    with psycopg.connect(DSN, autocommit=True) as c:
        yield c


@pytest.fixture
async def aconn(schema):
    c = await psycopg.AsyncConnection.connect(DSN)
    yield c
    await c.close()


@pytest.fixture
async def pool(schema):
    p = AsyncConnectionPool(DSN, min_size=2, max_size=30, open=False)
    await p.open()
    yield p
    await p.close()


def scalar(dsn_or_conn, query, params=None):
    if isinstance(dsn_or_conn, str):
        with psycopg.connect(dsn_or_conn, autocommit=True) as c:
            return c.execute(query, params).fetchone()[0]
    return dsn_or_conn.execute(query, params).fetchone()[0]
