"""pgbaton's tables, and installing or upgrading them.

Everything lives in one Postgres schema ("pgbaton" unless you choose another), so it never
collides with your own tables. install() applies whatever migrations are missing, under an
advisory lock so two processes starting at once don't race. If you manage migrations with
another tool (Alembic, Django, sqitch...), take the SQL from schema_sql() instead.

Plain bigint identity keys, not uuidv7(), so it runs on Postgres 13 and later.
"""

from psycopg import AsyncConnection, Connection

from ._common import afetch, fetch, q, schema_name
from .errors import SchemaNotInstalled

MIGRATIONS: tuple[str, ...] = (
    # 1: outbox, idempotency keys, job schedules and job runs.
    """
    CREATE TABLE {s}.outbox (
        id              bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
        -- Which handler sends it: one dispatcher can serve many destinations, and a
        -- fan-out is one row per destination.
        destination     text        NOT NULL CHECK (length(destination) BETWEEN 1 AND 200),
        topic           text        NOT NULL CHECK (length(topic) BETWEEN 1 AND 200),
        -- Optional, e.g. a Kafka partition key or the id of the resource that changed.
        key             text        CHECK (length(key) <= 500),
        payload         jsonb       NOT NULL,
        headers         jsonb       NOT NULL DEFAULT '{}',
        status          text        NOT NULL DEFAULT 'pending'
                                    CHECK (status IN ('pending', 'delivered', 'failed')),
        attempts        integer     NOT NULL DEFAULT 0 CHECK (attempts >= 0),
        -- When it's next due. A dispatcher that claims a message pushes this forward as a
        -- lease, so a crashed dispatcher's claim just expires and another one retries.
        next_attempt_at timestamptz NOT NULL DEFAULT now(),
        last_attempt_at timestamptz,
        last_error      text        CHECK (length(last_error) <= 1000),
        delivered_at    timestamptz,
        created_at      timestamptz NOT NULL DEFAULT now(),
        CONSTRAINT outbox_delivered_at_matches_status
            CHECK ((status = 'delivered') = (delivered_at IS NOT NULL))
    );
    -- The dispatcher's only lookup. Partial, so delivered rows cost it nothing.
    CREATE INDEX outbox_due_idx ON {s}.outbox (next_attempt_at) WHERE status = 'pending';

    CREATE TABLE {s}.idempotency_keys (
        scope        text        NOT NULL CHECK (length(scope) <= 200),
        key          text        NOT NULL CHECK (length(key) BETWEEN 1 AND 255),
        -- SHA-256 of the request, to catch a key reused for something else.
        fingerprint  text        NOT NULL,
        -- What the first request returned, replayed to duplicates.
        response     jsonb,
        created_at   timestamptz NOT NULL DEFAULT now(),
        completed_at timestamptz,
        -- The primary key is the lock: a duplicate's INSERT waits on it until the first
        -- request commits (then it replays) or rolls back (then it does the work).
        PRIMARY KEY (scope, key)
    );
    CREATE INDEX idempotency_keys_created_at_idx ON {s}.idempotency_keys (created_at);

    CREATE TABLE {s}.job_schedules (
        name         text        PRIMARY KEY CHECK (length(name) BETWEEN 1 AND 200),
        -- The schedule's description. When it changes, next_run_at is recomputed.
        schedule     text        NOT NULL,
        next_run_at  timestamptz NOT NULL,
        -- Set while a run is in progress, so runs never overlap. It's a lease: a worker
        -- that dies mid-run leaves it to expire after the job's timeout.
        locked_until timestamptz,
        updated_at   timestamptz NOT NULL DEFAULT now()
    );

    CREATE TABLE {s}.job_runs (
        id          bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
        job         text        NOT NULL,
        status      text        NOT NULL CHECK (status IN (
                        'running', 'succeeded', 'warning', 'failed', 'skipped')),
        started_at  timestamptz NOT NULL DEFAULT now(),
        finished_at timestamptz,
        result      jsonb       NOT NULL DEFAULT '{}',
        error       text        CHECK (length(error) <= 2000),
        CONSTRAINT job_runs_finished_at_matches_status
            CHECK ((status = 'running') = (finished_at IS NULL))
    );
    CREATE INDEX job_runs_job_id_idx ON {s}.job_runs (job, id);
    CREATE INDEX job_runs_started_at_idx ON {s}.job_runs (started_at);
    """,
    # 2: look up a resource's messages by key. IF NOT EXISTS, so on a large outbox you can
    # build it CONCURRENTLY yourself first and this finds nothing to do.
    """
    CREATE INDEX IF NOT EXISTS outbox_key_idx ON {s}.outbox (key, id) WHERE key IS NOT NULL;
    """,
)
VERSION = len(MIGRATIONS)

_PREAMBLE = """
CREATE SCHEMA IF NOT EXISTS {s};
CREATE TABLE IF NOT EXISTS {s}.schema_version (
    singleton boolean     PRIMARY KEY DEFAULT true CHECK (singleton),
    version   integer     NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
);
"""
_LOCK = "SELECT pg_advisory_xact_lock(hashtext('pgbaton:' || %s))"
_CURRENT = "SELECT version FROM {s}.schema_version"
_SET_VERSION = """
INSERT INTO {s}.schema_version (version) VALUES (%s)
ON CONFLICT (singleton) DO UPDATE SET version = EXCLUDED.version, updated_at = now()
"""
_EXISTS = "SELECT to_regclass('{s}.schema_version') IS NOT NULL AS installed"


def schema_sql(schema: str = "pgbaton", *, from_version: int = 0) -> str:
    """The DDL for migrations after `from_version`, for your own migration tool."""
    schema_name(schema)
    parts = [q(_PREAMBLE, schema)] if from_version == 0 else []
    parts += [q(m, schema) for m in MIGRATIONS[from_version:]]
    parts.append(q(_SET_VERSION, schema).replace("%s", str(VERSION)).strip() + ";")
    return "\n".join(parts)


def install(conn: Connection, schema: str = "pgbaton") -> int:
    """Create or upgrade pgbaton's tables. Idempotent. Returns the schema version."""
    with conn.transaction():
        fetch(conn, _LOCK, (schema_name(schema),))
        conn.execute(q(_PREAMBLE, schema))
        rows = fetch(conn, q(_CURRENT, schema))
        current = rows[0]["version"] if rows else 0
        for migration in MIGRATIONS[current:]:
            conn.execute(q(migration, schema))
        if current < VERSION:
            conn.execute(q(_SET_VERSION, schema), (VERSION,))
    return VERSION


async def ainstall(conn: AsyncConnection, schema: str = "pgbaton") -> int:
    """Create or upgrade pgbaton's tables. Idempotent. Returns the schema version."""
    async with conn.transaction():
        await afetch(conn, _LOCK, (schema_name(schema),))
        await conn.execute(q(_PREAMBLE, schema))
        rows = await afetch(conn, q(_CURRENT, schema))
        current = rows[0]["version"] if rows else 0
        for migration in MIGRATIONS[current:]:
            await conn.execute(q(migration, schema))
        if current < VERSION:
            await conn.execute(q(_SET_VERSION, schema), (VERSION,))
    return VERSION


def _checked(rows: list[dict], schema: str) -> int:
    version = rows[0]["version"] if rows else None
    if version is None or version < VERSION:
        raise SchemaNotInstalled(
            f"pgbaton schema {schema!r} is at version {version or 0}, this library needs "
            f"{VERSION}: run pgbaton.install() (or `pgbaton install`)"
        )
    return version


def check(conn: Connection, schema: str = "pgbaton") -> int:
    """Raise SchemaNotInstalled unless the tables are installed and current."""
    installed = fetch(conn, q(_EXISTS, schema))[0]["installed"]
    return _checked(fetch(conn, q(_CURRENT, schema)) if installed else [], schema)


async def acheck(conn: AsyncConnection, schema: str = "pgbaton") -> int:
    """Raise SchemaNotInstalled unless the tables are installed and current."""
    installed = (await afetch(conn, q(_EXISTS, schema)))[0]["installed"]
    return _checked(await afetch(conn, q(_CURRENT, schema)) if installed else [], schema)
