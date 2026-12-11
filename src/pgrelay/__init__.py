"""Transactional outbox, idempotency keys and scheduled jobs on Postgres, for psycopg 3.

    import pgrelay
    from pgrelay import idempotency, jobs, outbox

Write-side calls come in sync and async forms (emit / aemit, claim / aclaim, ...). They take
your connection and run inside your transaction. The workers (outbox.Dispatcher and
jobs.Scheduler) are asyncio and take an AsyncConnectionPool.
"""

from . import idempotency, jobs, outbox
from .errors import (
    ClaimAlreadyCompleted,
    IdempotencyKeyReused,
    NotInTransaction,
    PermanentFailure,
    PgRelayError,
    SchemaNotInstalled,
)
from .idempotency import aclaim, aidempotent, claim, idempotent
from .jobs import Outcome, Scheduler, daily, every
from .outbox import Dispatcher, Envelope, Message, RetryPolicy, aemit, aemit_many, emit, emit_many
from .schema import acheck, ainstall, check, install, schema_sql

__version__ = "0.1.0"

__all__ = [
    "ClaimAlreadyCompleted",
    "Dispatcher",
    "Envelope",
    "IdempotencyKeyReused",
    "Message",
    "NotInTransaction",
    "Outcome",
    "PermanentFailure",
    "PgRelayError",
    "RetryPolicy",
    "Scheduler",
    "SchemaNotInstalled",
    "acheck",
    "aclaim",
    "aemit",
    "aemit_many",
    "aidempotent",
    "ainstall",
    "check",
    "claim",
    "daily",
    "emit",
    "emit_many",
    "every",
    "idempotency",
    "idempotent",
    "install",
    "jobs",
    "outbox",
    "schema_sql",
]
