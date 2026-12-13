"""A transactional outbox.

Write side: emit() runs inside the caller's transaction, so a message commits if and only
if the change it describes commits. There's no "commit, then publish" gap to lose messages
in, and nothing is announced for a change that later rolls back.

Read side: a Dispatcher sends due messages through the handler registered for their
destination:

1. Claim. One statement, `UPDATE ... WHERE id IN (SELECT ... FOR UPDATE SKIP LOCKED)`,
   increments `attempts` and pushes `next_attempt_at` forward as a lease. Concurrent
   dispatchers get disjoint batches. If a dispatcher dies mid-send, its lease lapses and
   another one retries. Delivery is therefore at least once, so consumers dedupe on the
   message id.
2. Send, with no transaction open and the pooled connection returned, so a slow consumer
   can't hold locks or starve the pool.
3. Record each outcome as soon as its send finishes, `WHERE id = ... AND attempts = <the
   claimed attempt>`. If the lease lapsed and a newer attempt has started, the stale
   outcome is discarded instead of overwriting it.

run() keeps up to `concurrency` sends in flight and claims more as slots free up, so one
slow send holds up only its own slot.

Order isn't guaranteed. Retries reorder messages, and ids follow insert order, not commit
order.
"""

import asyncio
import logging
import random
import time
from collections.abc import Awaitable, Callable, Iterable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, Literal

from psycopg import AsyncConnection, Connection

from ._common import (
    DEFAULT_SCHEMA,
    AsyncPool,
    afetch,
    arowcount,
    dumps,
    fetch,
    jsonb,
    q,
    require_transaction,
    rowcount,
)
from .errors import PermanentFailure

log = logging.getLogger("pgbaton.outbox")


# ---------------------------------------------------------------------------------------
# Write side (inside the caller's transaction)
# ---------------------------------------------------------------------------------------
@dataclass(frozen=True, slots=True)
class Envelope:
    """One message to emit. A fan-out is one Envelope per destination."""

    topic: str
    payload: Any
    destination: str = "default"
    key: str | None = None
    headers: Mapping[str, str] | None = None
    #: Don't send before this much time has passed.
    delay: timedelta | None = None


_EMIT = """
INSERT INTO {s}.outbox (destination, topic, key, payload, headers, next_attempt_at)
VALUES (%s, %s, %s, %s, %s, now() + make_interval(secs => %s))
RETURNING id
"""
_EMIT_MANY = """
INSERT INTO {s}.outbox (destination, topic, key, payload, headers, next_attempt_at)
SELECT m.destination, m.topic, m.key, m.payload::jsonb, m.headers::jsonb,
       now() + make_interval(secs => m.delay)
  FROM unnest(%s::text[], %s::text[], %s::text[], %s::text[], %s::text[], %s::float8[])
       WITH ORDINALITY AS m(destination, topic, key, payload, headers, delay, n)
 ORDER BY m.n
RETURNING id
"""


def _emit_params(
    topic: str,
    payload: Any,
    destination: str,
    key: str | None,
    headers: Mapping[str, str] | None,
    delay: timedelta | None,
) -> tuple:
    return (
        destination,
        topic,
        key,
        jsonb(payload),
        jsonb(dict(headers or {})),
        delay.total_seconds() if delay else 0.0,
    )


def _emit_many_params(envelopes: list[Envelope]) -> tuple:
    return (
        [e.destination for e in envelopes],
        [e.topic for e in envelopes],
        [e.key for e in envelopes],
        [dumps(e.payload) for e in envelopes],
        [dumps(dict(e.headers or {})) for e in envelopes],
        [e.delay.total_seconds() if e.delay else 0.0 for e in envelopes],
    )


def emit(
    conn: Connection,
    topic: str,
    payload: Any,
    *,
    destination: str = "default",
    key: str | None = None,
    headers: Mapping[str, str] | None = None,
    delay: timedelta | None = None,
    schema: str = DEFAULT_SCHEMA,
) -> int:
    """Add a message to the outbox, in the caller's transaction. Returns its id."""
    require_transaction(conn, "pgbaton.outbox.emit()")
    params = _emit_params(topic, payload, destination, key, headers, delay)
    return fetch(conn, q(_EMIT, schema), params)[0]["id"]


async def aemit(
    conn: AsyncConnection,
    topic: str,
    payload: Any,
    *,
    destination: str = "default",
    key: str | None = None,
    headers: Mapping[str, str] | None = None,
    delay: timedelta | None = None,
    schema: str = DEFAULT_SCHEMA,
) -> int:
    """Add a message to the outbox, in the caller's transaction. Returns its id."""
    require_transaction(conn, "pgbaton.outbox.aemit()")
    params = _emit_params(topic, payload, destination, key, headers, delay)
    return (await afetch(conn, q(_EMIT, schema), params))[0]["id"]


def emit_many(
    conn: Connection, envelopes: Iterable[Envelope], *, schema: str = DEFAULT_SCHEMA
) -> list[int]:
    """Add several messages in one round trip. Returns their ids, in order."""
    require_transaction(conn, "pgbaton.outbox.emit_many()")
    envelopes = list(envelopes)
    if not envelopes:
        return []
    rows = fetch(conn, q(_EMIT_MANY, schema), _emit_many_params(envelopes))
    return [r["id"] for r in rows]


async def aemit_many(
    conn: AsyncConnection, envelopes: Iterable[Envelope], *, schema: str = DEFAULT_SCHEMA
) -> list[int]:
    """Add several messages in one round trip. Returns their ids, in order."""
    require_transaction(conn, "pgbaton.outbox.aemit_many()")
    envelopes = list(envelopes)
    if not envelopes:
        return []
    rows = await afetch(conn, q(_EMIT_MANY, schema), _emit_many_params(envelopes))
    return [r["id"] for r in rows]


# ---------------------------------------------------------------------------------------
# Operating the outbox
# ---------------------------------------------------------------------------------------
_RETRY = """
UPDATE {s}.outbox
   SET status = 'pending', attempts = 0, next_attempt_at = now(), last_error = NULL
 WHERE id = %s AND status = 'failed'
"""
_PRUNE = """
DELETE FROM {s}.outbox
 WHERE id = ANY (ARRAY(SELECT id FROM {s}.outbox
                        WHERE status = ANY (%s)
                          AND created_at < now() - make_interval(secs => %s)
                        ORDER BY id
                        LIMIT %s))
"""
_BACKLOG = """
SELECT destination,
       count(*) FILTER (WHERE status = 'pending') AS pending,
       count(*) FILTER (WHERE status = 'pending' AND next_attempt_at <= now()) AS due,
       count(*) FILTER (WHERE status = 'failed') AS failed,
       min(created_at) FILTER (WHERE status = 'pending') AS oldest_pending_at
  FROM {s}.outbox
 WHERE status <> 'delivered'
 GROUP BY destination
 ORDER BY destination
"""


def retry(conn: Connection, message_id: int, *, schema: str = DEFAULT_SCHEMA) -> bool:
    """Give a failed message a fresh round of attempts. False if it isn't failed."""
    return rowcount(conn, q(_RETRY, schema), (message_id,)) == 1


async def aretry(conn: AsyncConnection, message_id: int, *, schema: str = DEFAULT_SCHEMA) -> bool:
    """Give a failed message a fresh round of attempts. False if it isn't failed."""
    return await arowcount(conn, q(_RETRY, schema), (message_id,)) == 1


def _statuses(include_failed: bool) -> list[str]:
    return ["delivered", "failed"] if include_failed else ["delivered"]


def prune(
    conn: Connection,
    older_than: timedelta,
    *,
    include_failed: bool = False,
    batch_size: int = 5000,
    schema: str = DEFAULT_SCHEMA,
) -> int:
    """Delete delivered (and optionally failed) messages older than `older_than`.

    Batched by id from the oldest end, so it needs no extra index. Returns how many."""
    total = 0
    params = (_statuses(include_failed), older_than.total_seconds(), batch_size)
    while True:
        with conn.transaction():
            n = rowcount(conn, q(_PRUNE, schema), params)
        total += n
        if n < batch_size:
            return total


async def aprune(
    conn: AsyncConnection,
    older_than: timedelta,
    *,
    include_failed: bool = False,
    batch_size: int = 5000,
    schema: str = DEFAULT_SCHEMA,
) -> int:
    """Delete delivered (and optionally failed) messages older than `older_than`.

    Batched by id from the oldest end, so it needs no extra index. Returns how many."""
    total = 0
    params = (_statuses(include_failed), older_than.total_seconds(), batch_size)
    while True:
        async with conn.transaction():
            n = await arowcount(conn, q(_PRUNE, schema), params)
        total += n
        if n < batch_size:
            return total


def backlog(conn: Connection, *, schema: str = DEFAULT_SCHEMA) -> list[dict[str, Any]]:
    """Per destination: pending, due now, failed, and the oldest pending message's age.

    Scans undelivered rows, so prune delivered ones regularly."""
    return fetch(conn, q(_BACKLOG, schema))


async def abacklog(conn: AsyncConnection, *, schema: str = DEFAULT_SCHEMA) -> list[dict[str, Any]]:
    """Per destination: pending, due now, failed, and the oldest pending message's age."""
    return await afetch(conn, q(_BACKLOG, schema))


# ---------------------------------------------------------------------------------------
# Dispatcher (read side)
# ---------------------------------------------------------------------------------------
@dataclass(frozen=True, slots=True)
class Message:
    """A message as a handler receives it. `id` is stable across retries: dedupe on it."""

    id: int
    destination: str
    topic: str
    key: str | None
    payload: Any
    headers: dict[str, str]
    #: 1 on the first try.
    attempt: int
    created_at: datetime


@dataclass(frozen=True)
class RetryPolicy:
    """Seconds to wait after failed attempt 1, 2, ... The attempt after the last delay is
    the final one. Each delay gets +/- `jitter`, so a consumer that comes back up isn't hit
    by every retry at the same instant. The default is 8 attempts over about 9 hours."""

    delays: tuple[float, ...] = (5, 30, 120, 600, 1800, 7200, 21600)
    jitter: float = 0.2

    @property
    def max_attempts(self) -> int:
        return len(self.delays) + 1

    def delay(self, attempt: int) -> float:
        if not self.delays:
            return 0.0
        base = self.delays[min(attempt, len(self.delays)) - 1]
        return base * random.uniform(1 - self.jitter, 1 + self.jitter)


Handler = Callable[[Message], Awaitable[None]]
Status = Literal["pending", "delivered", "failed"]


@dataclass(frozen=True, slots=True)
class Attempt:
    """One send, as on_attempt receives it."""

    message: Message
    #: The message's status after this attempt. "pending" means it will be retried.
    status: Status
    error: str | None
    #: Seconds until the next attempt, when status is "pending".
    retry_in: float | None
    started_at: datetime
    #: Seconds the handler took.
    duration: float
    #: False if the outcome was discarded because the lease had lapsed and a newer attempt
    #: had started. The send still happened.
    recorded: bool


AttemptHook = Callable[[AsyncConnection, Attempt], Awaitable[None]]

_CLAIM = """
UPDATE {s}.outbox
   SET attempts = attempts + 1,
       last_attempt_at = now(),
       next_attempt_at = now() + make_interval(secs => %(lease)s)
 WHERE id IN (SELECT id FROM {s}.outbox
               WHERE status = 'pending' AND next_attempt_at <= now()
                 AND destination = ANY (%(destinations)s)
               ORDER BY next_attempt_at
               LIMIT %(limit)s
                 FOR UPDATE SKIP LOCKED)
RETURNING id, destination, topic, key, payload, headers, attempts, created_at
"""
_RECORD = """
UPDATE {s}.outbox
   SET status = %(status)s,
       delivered_at = CASE WHEN %(status)s = 'delivered' THEN now() END,
       next_attempt_at = CASE WHEN %(delay)s::float8 IS NOT NULL
                              THEN now() + make_interval(secs => %(delay)s::float8)
                              ELSE next_attempt_at END,
       last_error = %(error)s
 WHERE id = %(id)s AND attempts = %(attempt)s AND status = 'pending'
"""


@dataclass
class Dispatcher:
    """Sends outbox messages through registered handlers. Run one in every worker
    process: SKIP LOCKED hands each its own messages.

        dispatcher = Dispatcher(pool)

        @dispatcher.handler("webhooks")
        async def send(message: Message) -> None:
            ...  # raise to retry later; raise PermanentFailure to give up now

        await dispatcher.run()
    """

    pool: AsyncPool
    schema: str = DEFAULT_SCHEMA
    #: Most messages claimed by one query.
    batch_size: int = 50
    #: Most sends run() keeps in flight. It claims more as slots free up.
    concurrency: int = 50
    #: Seconds to sleep when there's nothing due.
    interval: float = 1.0
    #: How long a claim lasts before another dispatcher may retry it.
    lease: float = 60.0
    #: Handler time limit. Must be shorter than the lease.
    timeout: float = 30.0
    retry: RetryPolicy = field(default_factory=RetryPolicy)
    #: Called after each attempt's outcome is written, on the same connection and in the
    #: same transaction (unless the pool hands out autocommit connections), so a row it
    #: writes commits with the outcome. If it raises, its writes are rolled back to a
    #: savepoint and the error is logged; the outcome still commits.
    on_attempt: AttemptHook | None = None
    handlers: dict[str, Handler] = field(default_factory=dict)
    _stop: asyncio.Event = field(default_factory=asyncio.Event, init=False, repr=False)

    def __post_init__(self) -> None:
        if self.timeout >= self.lease:
            raise ValueError(
                "timeout must be shorter than lease, or a slow send could be "
                "retried by another dispatcher while it's still running"
            )
        if self.batch_size < 1 or self.concurrency < 1:
            raise ValueError("batch_size and concurrency must be at least 1")

    def handler(self, destination: str = "default") -> Callable[[Handler], Handler]:
        def register(fn: Handler) -> Handler:
            self.add_handler(destination, fn)
            return fn

        return register

    def add_handler(self, destination: str, fn: Handler) -> None:
        if destination in self.handlers:
            raise ValueError(f"destination {destination!r} already has a handler")
        self.handlers[destination] = fn

    async def _claim(self, limit: int) -> list[Message]:
        async with self.pool.connection() as conn:
            rows = await afetch(
                conn,
                q(_CLAIM, self.schema),
                {"lease": self.lease, "destinations": list(self.handlers), "limit": limit},
            )
        return [
            Message(
                r["id"],
                r["destination"],
                r["topic"],
                r["key"],
                r["payload"],
                r["headers"],
                r["attempts"],
                r["created_at"],
            )
            for r in sorted(rows, key=lambda r: r["id"])
        ]

    async def _attempt(self, message: Message) -> tuple[Status, str | None, float | None]:
        """(status, error, retry delay) for one send."""
        try:
            async with asyncio.timeout(self.timeout):
                await self.handlers[message.destination](message)
            return "delivered", None, None
        except PermanentFailure as exc:
            error = _describe(exc)
            log.warning("outbox message %s failed permanently: %s", message.id, error)
            return "failed", error, None
        except TimeoutError:
            error = f"timed out after {self.timeout:g}s"
        except Exception as exc:
            error = _describe(exc)
        if message.attempt >= self.retry.max_attempts:
            log.warning(
                "outbox message %s failed after %d attempts: %s", message.id, message.attempt, error
            )
            return "failed", error, None
        log.info("outbox message %s attempt %d failed: %s", message.id, message.attempt, error)
        return "pending", error, self.retry.delay(message.attempt)

    async def _send(self, message: Message) -> None:
        """Send one message and record its outcome. Doesn't raise."""
        started_at = datetime.now(UTC)
        clock = time.monotonic()
        status, error, delay = await self._attempt(message)
        duration = time.monotonic() - clock
        error = error[:1000] if error else None
        try:
            async with self.pool.connection() as conn:
                recorded = (
                    await arowcount(
                        conn,
                        q(_RECORD, self.schema),
                        {
                            "id": message.id,
                            "attempt": message.attempt,
                            "status": status,
                            "error": error,
                            "delay": delay,
                        },
                    )
                    == 1
                )
                if self.on_attempt is not None:
                    attempt = Attempt(message, status, error, delay, started_at, duration, recorded)
                    try:
                        async with conn.transaction():  # a savepoint, if a transaction is open
                            await self.on_attempt(conn, attempt)
                    except Exception:
                        log.exception("on_attempt failed for outbox message %s", message.id)
        except Exception:
            log.exception(
                "couldn't record outbox message %s; it's retried when its lease lapses",
                message.id,
            )

    async def dispatch_once(self) -> int:
        """Claim up to batch_size messages, send them, and record each outcome as its send
        finishes. Returns how many messages were attempted.

        The pooled connection is returned while sends are in flight."""
        if not self.handlers:
            return 0
        batch = await self._claim(self.batch_size)
        await asyncio.gather(*(self._send(m) for m in batch))
        return len(batch)

    async def run(self) -> None:
        """Dispatch until stop() is called, keeping up to `concurrency` sends in flight.
        Errors are logged, and it carries on."""
        in_flight: set[asyncio.Task[None]] = set()
        stopping = asyncio.ensure_future(self._stop.wait())
        try:
            while not self._stop.is_set():
                free = self.concurrency - len(in_flight)
                more_due = False
                if free > 0 and self.handlers:
                    want = min(free, self.batch_size)
                    try:
                        batch = await self._claim(want)
                    except Exception:
                        log.exception("outbox claim failed; retrying in %gs", self.interval)
                        batch = []
                    for message in batch:
                        task = asyncio.create_task(
                            self._send(message), name=f"pgbaton outbox {message.id}"
                        )
                        in_flight.add(task)
                        task.add_done_callback(in_flight.discard)
                    # A full claim means more may be due.
                    more_due = len(batch) == want
                if more_due and len(in_flight) < self.concurrency:
                    continue
                if more_due or free <= 0:
                    # Every slot is busy: claim again as soon as one frees up.
                    await asyncio.wait({stopping, *in_flight}, return_when=asyncio.FIRST_COMPLETED)
                else:
                    await asyncio.wait({stopping}, timeout=self.interval)
        except asyncio.CancelledError:
            for task in in_flight:
                task.cancel()
            raise
        finally:
            stopping.cancel()
            if in_flight:
                await asyncio.gather(*in_flight, return_exceptions=True)
            self._stop.clear()

    def stop(self) -> None:
        """Ask run() to return once the sends in flight are recorded. If run() hasn't
        started yet, it returns as soon as it does."""
        self._stop.set()


def _describe(exc: BaseException) -> str:
    text = str(exc)
    return f"{type(exc).__name__}: {text}" if text else type(exc).__name__
