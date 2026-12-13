"""Transactional outbox, idempotency keys and scheduled jobs on Postgres, for psycopg 3.

    import pgbaton
    from pgbaton import idempotency, jobs, outbox

Write-side calls come in sync and async forms (emit / aemit, claim / aclaim, ...). They take
your connection and run inside your transaction. The workers (outbox.Dispatcher and
jobs.Scheduler) are asyncio and take an AsyncConnectionPool.
"""

from importlib.metadata import version as _version

from . import idempotency, jobs, outbox
from .errors import (
    ClaimAlreadyCompleted,
    IdempotencyKeyReused,
    NotInTransaction,
    PermanentFailure,
    PgBatonError,
    SchemaNotInstalled,
)
from .idempotency import aclaim, aidempotent, claim, idempotent
from .jobs import Outcome, Scheduler, daily, every
from .outbox import (
    Attempt,
    Dispatcher,
    Envelope,
    Message,
    RetryPolicy,
    aemit,
    aemit_many,
    emit,
    emit_many,
)
from .schema import acheck, ainstall, check, install, schema_sql

__version__ = _version("pgbaton")  # from pyproject.toml, so there's one place to bump it

__all__ = [
    "Attempt",
    "ClaimAlreadyCompleted",
    "Dispatcher",
    "Envelope",
    "IdempotencyKeyReused",
    "Message",
    "NotInTransaction",
    "Outcome",
    "PermanentFailure",
    "PgBatonError",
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
