"""Idempotency keys: one request per key does the work, and duplicates get its response.

Claiming a key and doing the work happen in the same transaction:

    INSERT INTO idempotency_keys (scope, key, fingerprint) ... ON CONFLICT DO NOTHING

- Inserted: this request does the work, then complete() stores its response.
- Not inserted: it's a duplicate. The stored response is replayed if the fingerprint
  matches, and IdempotencyKeyReused is raised if it doesn't.
- Concurrent duplicates: while the first request's transaction is open, the duplicate's
  INSERT waits on the primary key. If the first one commits, the duplicate replays. If it
  rolls back, the duplicate goes ahead and does the work. No "409 in progress" state and no
  lock table: the unique index is the lock.
- Failures aren't cached. A request that raises rolls back its claim along with
  everything else, so a retry with the same key runs again. (Stripe caches errors
  instead. Not caching them means a request rejected for insufficient funds works when
  retried after a top-up.)

Run it under READ COMMITTED, the default. Under REPEATABLE READ or SERIALIZABLE, a duplicate
whose original committed after the duplicate's snapshot gets a serialization failure
instead of a replay. That's safe, but you then have to retry.

Keys live in their own table with a created_at index, so prune() can expire them. Stripe
keeps them for 24 hours.
"""

import hashlib
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

from psycopg import AsyncConnection, Connection

from ._common import (
    DEFAULT_SCHEMA,
    afetch,
    arowcount,
    canonical,
    fetch,
    jsonb,
    q,
    require_transaction,
    rowcount,
)
from .errors import ClaimAlreadyCompleted, IdempotencyKeyReused

MAX_KEY_LENGTH = 255

_INSERT = """
INSERT INTO {s}.idempotency_keys (scope, key, fingerprint) VALUES (%s, %s, %s)
ON CONFLICT (scope, key) DO NOTHING
RETURNING created_at
"""
_EXISTING = """
SELECT fingerprint, response, created_at, completed_at
  FROM {s}.idempotency_keys WHERE scope = %s AND key = %s
"""
_COMPLETE = """
UPDATE {s}.idempotency_keys SET response = %s, completed_at = now()
 WHERE scope = %s AND key = %s AND completed_at IS NULL
RETURNING response
"""
_PRUNE = """
DELETE FROM {s}.idempotency_keys
 WHERE ctid = ANY (ARRAY(SELECT ctid FROM {s}.idempotency_keys
                          WHERE created_at < now() - make_interval(secs => %s)
                          LIMIT %s))
"""


def fingerprint(request: Any) -> str:
    """SHA-256 of the request's canonical JSON. Key order doesn't matter.

    If one key can be sent to more than one operation, put the operation in the request
    (e.g. {"op": "transfer", **body}), so reusing a key across operations is caught too.
    """
    return hashlib.sha256(canonical(request).encode()).hexdigest()


def _check_key(key: str) -> None:
    if not key or len(key) > MAX_KEY_LENGTH:
        raise ValueError(f"an idempotency key must be 1 to {MAX_KEY_LENGTH} characters")


@dataclass
class _ClaimBase:
    scope: str
    key: str
    fingerprint: str
    #: True if an earlier request already did the work; `response` is what it stored.
    replayed: bool
    response: Any = None
    created_at: datetime | None = None
    schema: str = DEFAULT_SCHEMA
    _completed: bool = field(default=False, repr=False)

    def _completing(self, response: Any) -> tuple:
        if self.replayed or self._completed:
            raise ClaimAlreadyCompleted(
                f"idempotency key {self.key!r} already has a response"
                + (" (this claim is a replay)" if self.replayed else "")
            )
        self._completed = True
        return (jsonb(response), self.scope, self.key)

    def _completed_with(self, rows: list[dict]) -> Any:
        if not rows:
            raise ClaimAlreadyCompleted(f"idempotency key {self.key!r} already has a response")
        # What jsonb stored, not our copy: jsonb reorders object keys, and replays must be
        # identical to this, key order included.
        self.response = rows[0]["response"]
        return self.response


@dataclass
class Claim(_ClaimBase):
    conn: Connection | None = field(default=None, repr=False)

    def complete(self, response: Any = None) -> Any:
        """Store the response to replay. Call it in the same transaction as the claim.

        Returns the response as it will be replayed (after a JSON round trip), so the
        first caller and every duplicate see the same thing.
        """
        assert self.conn is not None
        params = self._completing(response)
        return self._completed_with(fetch(self.conn, q(_COMPLETE, self.schema), params))


@dataclass
class AsyncClaim(_ClaimBase):
    conn: AsyncConnection | None = field(default=None, repr=False)

    async def complete(self, response: Any = None) -> Any:
        """Store the response to replay. Call it in the same transaction as the claim.

        Returns the response as it will be replayed (after a JSON round trip), so the
        first caller and every duplicate see the same thing.
        """
        assert self.conn is not None
        params = self._completing(response)
        rows = await afetch(self.conn, q(_COMPLETE, self.schema), params)
        return self._completed_with(rows)


def _replay(rows: list[dict], scope: str, key: str, fp: str) -> dict | None:
    if not rows:
        return None
    existing = rows[0]
    if existing["fingerprint"] != fp:
        raise IdempotencyKeyReused(scope, key)
    return existing


def claim(
    conn: Connection, key: str, request: Any, *, scope: str = "", schema: str = DEFAULT_SCHEMA
) -> Claim:
    """Claim `key` for this request, inside the caller's transaction.

    If `claim.replayed`, return `claim.response`. Otherwise do the work and call
    `claim.complete(response)` before the transaction commits.
    """
    require_transaction(conn, "pgbaton.idempotency.claim()")
    _check_key(key)
    fp = fingerprint(request)
    while True:
        inserted = fetch(conn, q(_INSERT, schema), (scope, key, fp))
        if inserted:
            return Claim(scope, key, fp, False, None, inserted[0]["created_at"], schema, conn=conn)
        # The row can only vanish in between if prune() deleted it: then claim it again.
        existing = _replay(fetch(conn, q(_EXISTING, schema), (scope, key)), scope, key, fp)
        if existing is not None:
            return Claim(
                scope,
                key,
                fp,
                True,
                existing["response"],
                existing["created_at"],
                schema,
                conn=conn,
            )


async def aclaim(
    conn: AsyncConnection,
    key: str,
    request: Any,
    *,
    scope: str = "",
    schema: str = DEFAULT_SCHEMA,
) -> AsyncClaim:
    """Claim `key` for this request, inside the caller's transaction.

    If `claim.replayed`, return `claim.response`. Otherwise do the work and
    `await claim.complete(response)` before the transaction commits.
    """
    require_transaction(conn, "pgbaton.idempotency.aclaim()")
    _check_key(key)
    fp = fingerprint(request)
    while True:
        inserted = await afetch(conn, q(_INSERT, schema), (scope, key, fp))
        if inserted:
            return AsyncClaim(
                scope, key, fp, False, None, inserted[0]["created_at"], schema, conn=conn
            )
        rows = await afetch(conn, q(_EXISTING, schema), (scope, key))
        existing = _replay(rows, scope, key, fp)
        if existing is not None:
            return AsyncClaim(
                scope,
                key,
                fp,
                True,
                existing["response"],
                existing["created_at"],
                schema,
                conn=conn,
            )


def idempotent(
    conn: Connection,
    key: str,
    request: Any,
    work: Callable[[Connection], Any],
    *,
    scope: str = "",
    schema: str = DEFAULT_SCHEMA,
) -> tuple[Any, bool]:
    """Run `work(conn)` once per key, in a transaction with the claim. Returns
    (response, replayed). If `work` raises, nothing is stored and the error propagates."""
    with conn.transaction():
        c = claim(conn, key, request, scope=scope, schema=schema)
        if c.replayed:
            return c.response, True
        return c.complete(work(conn)), False


async def aidempotent(
    conn: AsyncConnection,
    key: str,
    request: Any,
    work: Callable[[AsyncConnection], Awaitable[Any]],
    *,
    scope: str = "",
    schema: str = DEFAULT_SCHEMA,
) -> tuple[Any, bool]:
    """Run `await work(conn)` once per key, in a transaction with the claim. Returns
    (response, replayed). If `work` raises, nothing is stored and the error propagates."""
    async with conn.transaction():
        c = await aclaim(conn, key, request, scope=scope, schema=schema)
        if c.replayed:
            return c.response, True
        return await c.complete(await work(conn)), False


def prune(
    conn: Connection,
    older_than: timedelta,
    *,
    batch_size: int = 5000,
    schema: str = DEFAULT_SCHEMA,
) -> int:
    """Delete keys created more than `older_than` ago, in batches. Returns how many."""
    total = 0
    while True:
        with conn.transaction():
            n = rowcount(conn, q(_PRUNE, schema), (older_than.total_seconds(), batch_size))
        total += n
        if n < batch_size:
            return total


async def aprune(
    conn: AsyncConnection,
    older_than: timedelta,
    *,
    batch_size: int = 5000,
    schema: str = DEFAULT_SCHEMA,
) -> int:
    """Delete keys created more than `older_than` ago, in batches. Returns how many."""
    total = 0
    while True:
        async with conn.transaction():
            n = await arowcount(conn, q(_PRUNE, schema), (older_than.total_seconds(), batch_size))
        total += n
        if n < batch_size:
            return total
