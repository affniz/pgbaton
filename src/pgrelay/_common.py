"""Shared helpers: schema names, JSON, and running queries without depending on the
caller's row factory."""

import json
import re
from collections.abc import Mapping, Sequence
from datetime import date, datetime, time
from decimal import Decimal
from typing import Any, Protocol
from uuid import UUID

from psycopg import AsyncConnection, Connection
from psycopg.pq import TransactionStatus
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from .errors import NotInTransaction

DEFAULT_SCHEMA = "pgrelay"
_IDENTIFIER = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")

Params = Sequence[Any] | Mapping[str, Any] | None


def schema_name(schema: str) -> str:
    """Validate a schema name. It's interpolated into SQL, so only plain identifiers."""
    if not _IDENTIFIER.match(schema):
        raise ValueError(
            f"invalid schema name {schema!r}: use lowercase letters, digits and underscores"
        )
    return schema


def q(template: str, schema: str) -> str:
    """Put the (validated) schema name into a query written with {s}."""
    return template.replace("{s}", schema_name(schema))


# ---------------------------------------------------------------------------------------
# JSON
# ---------------------------------------------------------------------------------------
def _default(value: Any) -> Any:
    if isinstance(value, datetime | date | time):
        return value.isoformat()
    if isinstance(value, UUID | Decimal):
        return str(value)
    if isinstance(value, set | frozenset):
        return sorted(value)
    raise TypeError(f"not JSON serializable: {type(value).__name__}")


def dumps(value: Any) -> str:
    return json.dumps(value, default=_default, separators=(",", ":"))


def canonical(value: Any) -> str:
    """Key order and whitespace don't change the result (for fingerprints)."""
    return json.dumps(value, default=_default, separators=(",", ":"), sort_keys=True)


def jsonb(value: Any) -> Jsonb:
    return Jsonb(value, dumps=dumps)


def normalize(value: Any) -> Any:
    """What a value looks like after a round trip through jsonb."""
    return json.loads(dumps(value))


# ---------------------------------------------------------------------------------------
# Connections
# ---------------------------------------------------------------------------------------
def require_transaction(conn: Connection | AsyncConnection, what: str) -> None:
    if conn.autocommit and conn.info.transaction_status == TransactionStatus.IDLE:
        raise NotInTransaction(
            f"{what} must run inside the transaction that makes your change "
            "(use `with conn.transaction():`), or it would commit on its own"
        )


def fetch(conn: Connection, query: str, params: Params = None) -> list[dict[str, Any]]:
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(query, params)
        return cur.fetchall() if cur.description else []


async def afetch(conn: AsyncConnection, query: str, params: Params = None) -> list[dict[str, Any]]:
    async with conn.cursor(row_factory=dict_row) as cur:
        await cur.execute(query, params)
        return await cur.fetchall() if cur.description else []


def rowcount(conn: Connection, query: str, params: Params = None) -> int:
    with conn.cursor() as cur:
        cur.execute(query, params)
        return cur.rowcount


async def arowcount(conn: AsyncConnection, query: str, params: Params = None) -> int:
    async with conn.cursor() as cur:
        await cur.execute(query, params)
        return cur.rowcount


class AsyncPool(Protocol):
    """Anything that lends async connections, like psycopg_pool.AsyncConnectionPool.

    The context manager must commit on a clean exit and roll back on an exception, as
    AsyncConnectionPool.connection() does.
    """

    def connection(self, timeout: float | None = None) -> Any: ...
