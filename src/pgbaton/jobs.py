"""Scheduled jobs that report how they went, coordinated through Postgres.

There's no Celery beat and no Redis. Each job has a row in job_schedules holding its
next_run_at. Every worker runs a Scheduler, and the scheduler claims due jobs with
FOR UPDATE SKIP LOCKED, so each occurrence runs once however many workers there are.

- Catch-up, not pile-up. A host that slept through a job's time runs it once when it
  wakes, then schedules the next occurrence after *now*. Missed occurrences aren't
  replayed. A daily job set for 07:00 on a host that wakes at 10:00 runs at 10:00.
- No overlap. A claim sets locked_until = now() + the job's timeout, and nobody claims
  the job again until the run ends or that lease expires. The run is also cancelled at the
  timeout, so a lapsed lease means a dead worker, not a slow job.
- Every run is recorded in job_runs: when it started and finished, what it returned, and
  the error if it failed. The record is written on its own connection, apart from the job's
  work, so a job that fails half-way and rolls back still leaves it.
- A job returns a dict (succeeded), Outcome.skipped(...) when there was nothing to do, or
  Outcome.warning(...) when it finished but not all of it worked. Exceptions are failures.
- on_alert fires on the first failed or warning run after a success (or the first run
  ever). Repeating it every hour wouldn't help, so it waits until the job has worked again.
- health() lists problems for a status page: a job that's failing, a run that never
  finished, and a job overdue because no worker is running it.
"""

import asyncio
import contextlib
import logging
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta
from datetime import time as dtime
from typing import Any, Literal, Protocol
from zoneinfo import ZoneInfo

from psycopg import AsyncConnection, Connection

from ._common import DEFAULT_SCHEMA, AsyncPool, afetch, arowcount, fetch, jsonb, q, rowcount

log = logging.getLogger("pgbaton.jobs")

Status = Literal["running", "succeeded", "warning", "failed", "skipped"]
FINISHED: tuple[Status, ...] = ("succeeded", "warning", "failed")  # skipped says nothing


# ---------------------------------------------------------------------------------------
# Schedules
# ---------------------------------------------------------------------------------------
class Schedule(Protocol):
    def first_run(self, now: datetime) -> datetime:
        """When a newly registered job is first due. May be in the past (= due now)."""
        ...

    def next_run(self, now: datetime) -> datetime:
        """The next occurrence strictly after `now`."""
        ...

    def describe(self) -> str:
        """Human-readable. Stored, and when it changes next_run_at is recomputed."""
        ...


@dataclass(frozen=True)
class Every:
    interval: timedelta

    def first_run(self, now: datetime) -> datetime:
        return now

    def next_run(self, now: datetime) -> datetime:
        return now + self.interval

    def describe(self) -> str:
        seconds = int(self.interval.total_seconds())
        for unit, size in (("day", 86400), ("hour", 3600), ("minute", 60)):
            if seconds % size == 0:
                n = seconds // size
                return f"Every {unit}" if n == 1 else f"Every {n} {unit}s"
        return f"Every {seconds} seconds"


def every(
    interval: timedelta | None = None,
    *,
    days: float = 0,
    hours: float = 0,
    minutes: float = 0,
    seconds: float = 0,
) -> Every:
    """Run every `interval`, measured from when the last run was claimed."""
    interval = interval or timedelta(days=days, hours=hours, minutes=minutes, seconds=seconds)
    if interval < timedelta(seconds=1):
        raise ValueError("the interval must be at least a second")
    return Every(interval)


@dataclass(frozen=True)
class Daily:
    hour: int
    minute: int = 0
    tz: str = "UTC"

    def _at(self, day: date) -> datetime:
        # Wall-clock time in tz. In a DST gap (02:30 on a spring-forward day) this lands an
        # hour later. In an overlap it's the first of the two.
        zone = ZoneInfo(self.tz)
        local = datetime.combine(day, dtime(self.hour, self.minute), tzinfo=zone)
        return local.astimezone(ZoneInfo("UTC")).astimezone(zone)

    def first_run(self, now: datetime) -> datetime:
        # Today's occurrence, even if it's already past: deploying at 10:00 runs today's
        # 07:00 job now instead of waiting for tomorrow.
        return self._at(now.astimezone(ZoneInfo(self.tz)).date())

    def next_run(self, now: datetime) -> datetime:
        today = now.astimezone(ZoneInfo(self.tz)).date()
        candidate = self._at(today)
        return candidate if candidate > now else self._at(today + timedelta(days=1))

    def describe(self) -> str:
        return f"Daily at {self.hour:02d}:{self.minute:02d} ({self.tz})"


def daily(hour: int, minute: int = 0, *, tz: str = "UTC") -> Daily:
    """Run once a day from hour:minute (in `tz`) on, or as soon as a worker is up after."""
    if not (0 <= hour < 24 and 0 <= minute < 60):
        raise ValueError("hour must be 0-23 and minute 0-59")
    ZoneInfo(tz)  # fail now on an unknown zone
    return Daily(hour, minute, tz)


# ---------------------------------------------------------------------------------------
# Outcomes and runs
# ---------------------------------------------------------------------------------------
@dataclass(frozen=True)
class Outcome:
    """How a run went, when it's more than "succeeded"."""

    status: Literal["succeeded", "warning", "skipped"]
    result: dict[str, Any] = field(default_factory=dict)
    message: str | None = None

    @classmethod
    def succeeded(cls, **result: Any) -> "Outcome":
        return cls("succeeded", result)

    @classmethod
    def skipped(cls, reason: str, **result: Any) -> "Outcome":
        """There was nothing to do. Doesn't count for or against the job's health."""
        return cls("skipped", {"skipped": reason, **result}, None)

    @classmethod
    def warning(cls, problem: str, **result: Any) -> "Outcome":
        """It finished, but not all of it worked. Alerts like a failure."""
        return cls("warning", result, problem)

    @classmethod
    def of(cls, returned: Any) -> "Outcome":
        if isinstance(returned, Outcome):
            return returned
        if returned is None:
            return cls("succeeded")
        if isinstance(returned, Mapping):
            return cls("succeeded", dict(returned))
        raise TypeError(
            f"a job must return None, a dict or an Outcome, not {type(returned).__name__}"
        )


@dataclass(frozen=True)
class JobRun:
    id: int
    job: str
    status: Status
    started_at: datetime
    finished_at: datetime | None
    result: dict[str, Any]
    error: str | None


_RUN_COLUMNS = "id, job, status, started_at, finished_at, result, error"

JobFn = Callable[[AsyncConnection], Awaitable[Any]]
AlertFn = Callable[[JobRun], Awaitable[None]]


@dataclass(frozen=True)
class Job:
    name: str
    fn: JobFn
    schedule: Schedule
    timeout: timedelta


# ---------------------------------------------------------------------------------------
# Scheduler
# ---------------------------------------------------------------------------------------
_NOW = "SELECT now() AS now"
_REGISTER = """
INSERT INTO {s}.job_schedules AS j (name, schedule, next_run_at)
SELECT * FROM unnest(%s::text[], %s::text[], %s::timestamptz[])
ON CONFLICT (name) DO UPDATE
   SET schedule = EXCLUDED.schedule, next_run_at = EXCLUDED.next_run_at, updated_at = now()
 WHERE j.schedule IS DISTINCT FROM EXCLUDED.schedule
"""
_DUE = """
SELECT name, now() AS now FROM {s}.job_schedules
 WHERE name = ANY (%s) AND next_run_at <= now()
   AND (locked_until IS NULL OR locked_until <= now())
 ORDER BY next_run_at
   FOR UPDATE SKIP LOCKED
"""
_LOCK = """
UPDATE {s}.job_schedules s
   SET next_run_at = c.next_run_at,
       locked_until = now() + make_interval(secs => c.timeout),
       updated_at = now()
  FROM unnest(%s::text[], %s::timestamptz[], %s::float8[]) AS c(name, next_run_at, timeout)
 WHERE s.name = c.name
RETURNING s.name, s.locked_until
"""
_START = f"""
INSERT INTO {{s}}.job_runs (job, status) VALUES (%s, 'running') RETURNING {_RUN_COLUMNS}
"""
_FINISH = f"""
UPDATE {{s}}.job_runs SET status = %s, finished_at = now(), result = %s, error = %s
 WHERE id = %s
RETURNING {_RUN_COLUMNS}
"""
# Only clear our own lock: if our lease lapsed, a newer run may hold the job now.
_UNLOCK = """
UPDATE {s}.job_schedules SET locked_until = NULL WHERE name = %s AND locked_until = %s
"""
_PREVIOUS_FINISHED = """
SELECT status FROM {s}.job_runs
 WHERE job = %s AND id < %s AND status IN ('succeeded', 'warning', 'failed')
 ORDER BY id DESC LIMIT 1
"""


@dataclass
class Scheduler:
    """Runs registered jobs on their schedules. Run one in every worker process.

        scheduler = Scheduler(pool)

        @scheduler.job(every(hours=1))
        async def purge_trash(conn: AsyncConnection) -> dict:
            ...
            return {"deleted": n}

        await scheduler.run()

    A job gets a pooled connection. It's committed if the job returns and rolled back if
    it raises.
    """

    pool: AsyncPool
    schema: str = DEFAULT_SCHEMA
    #: Seconds between checks for due jobs.
    interval: float = 15.0
    on_alert: AlertFn | None = None
    jobs: dict[str, Job] = field(default_factory=dict)
    _stop: asyncio.Event = field(default_factory=asyncio.Event, init=False, repr=False)
    _running: set[asyncio.Task] = field(default_factory=set, init=False, repr=False)

    def job(
        self,
        schedule: Schedule,
        *,
        name: str | None = None,
        timeout: timedelta = timedelta(hours=1),
    ) -> Callable[[JobFn], JobFn]:
        def register(fn: JobFn) -> JobFn:
            self.add(name or fn.__name__, fn, schedule, timeout=timeout)
            return fn

        return register

    def add(
        self, name: str, fn: JobFn, schedule: Schedule, *, timeout: timedelta = timedelta(hours=1)
    ) -> None:
        if name in self.jobs:
            raise ValueError(f"a job named {name!r} is already registered")
        if timeout <= timedelta(0):
            raise ValueError("timeout must be positive")
        self.jobs[name] = Job(name, fn, schedule, timeout)

    async def register(self) -> None:
        """Write the jobs' schedules. New jobs, and jobs whose schedule changed, get their
        first run time; the rest keep theirs. run() calls this first."""
        if not self.jobs:
            return
        async with self.pool.connection() as conn:
            now = (await afetch(conn, _NOW))[0]["now"]
            jobs = list(self.jobs.values())
            await conn.execute(
                q(_REGISTER, self.schema),
                (
                    [j.name for j in jobs],
                    [j.schedule.describe() for j in jobs],
                    [j.schedule.first_run(now) for j in jobs],
                ),
            )

    async def claim_due(self) -> list[tuple[Job, datetime]]:
        """Claim every due job this scheduler knows. Returns (job, lock token) pairs."""
        if not self.jobs:
            return []
        async with self.pool.connection() as conn:
            due = await afetch(conn, q(_DUE, self.schema), (list(self.jobs),))
            if not due:
                return []
            jobs = [self.jobs[row["name"]] for row in due]
            now = due[0]["now"]
            locked = await afetch(
                conn,
                q(_LOCK, self.schema),
                (
                    [j.name for j in jobs],
                    [j.schedule.next_run(now) for j in jobs],
                    [j.timeout.total_seconds() for j in jobs],
                ),
            )
        tokens = {row["name"]: row["locked_until"] for row in locked}
        return [(job, tokens[job.name]) for job in jobs]

    async def run_job(self, job: Job, lock_token: datetime | None = None) -> JobRun:
        """Run one job now and record the run. Doesn't raise: a failure is recorded."""
        async with self.pool.connection() as conn:
            started = JobRun(**(await afetch(conn, q(_START, self.schema), (job.name,)))[0])
        log.info("job %s#%d started", job.name, started.id)
        try:
            async with asyncio.timeout(job.timeout.total_seconds()):
                async with self.pool.connection() as conn:
                    outcome = Outcome.of(await job.fn(conn))
            status, result, error = outcome.status, outcome.result, outcome.message
        except TimeoutError:
            status, result = "failed", {}
            error = f"timed out after {job.timeout}"
            log.error("job %s#%d %s", job.name, started.id, error)
        except Exception as exc:
            status, result = "failed", {}
            error = f"{type(exc).__name__}: {exc}" if str(exc) else type(exc).__name__
            log.exception("job %s#%d failed", job.name, started.id)

        async with self.pool.connection() as conn:
            rows = await afetch(
                conn,
                q(_FINISH, self.schema),
                (status, jsonb(result), error[:2000] if error else None, started.id),
            )
            run = JobRun(**rows[0])
            if lock_token is not None:
                await conn.execute(q(_UNLOCK, self.schema), (job.name, lock_token))
            alert = False
            if status in ("failed", "warning"):
                previous = await afetch(
                    conn, q(_PREVIOUS_FINISHED, self.schema), (job.name, run.id)
                )
                alert = not previous or previous[0]["status"] == "succeeded"
        if status == "warning":
            log.warning("job %s#%d finished with a problem: %s", job.name, run.id, error)
        elif status != "failed":
            log.info("job %s#%d %s", job.name, run.id, status)
        if alert and self.on_alert is not None:
            try:
                await self.on_alert(run)
            except Exception:
                log.exception("on_alert failed for job %s#%d", job.name, run.id)
        return run

    async def tick(self) -> list[asyncio.Task[JobRun]]:
        """Claim due jobs and start them in the background. Returns their tasks."""
        tasks = []
        for job, token in await self.claim_due():
            task = asyncio.create_task(self.run_job(job, token), name=f"pgbaton job {job.name}")
            self._running.add(task)
            task.add_done_callback(self._running.discard)
            tasks.append(task)
        return tasks

    async def run(self) -> None:
        """Run jobs as they come due until stop() is called, then wait for running jobs
        to finish."""
        registered = False
        try:
            while not self._stop.is_set():
                try:
                    if not registered:
                        await self.register()
                        registered = True
                    await self.tick()
                except Exception:
                    log.exception("job scheduling failed; retrying in %gs", self.interval)
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self._stop.wait(), self.interval)
        finally:
            if self._running:
                await asyncio.gather(*self._running, return_exceptions=True)
            self._stop.clear()

    def stop(self) -> None:
        """Ask run() to return. Jobs already running are finished first. If run() hasn't
        started yet, it returns as soon as it does."""
        self._stop.set()


# ---------------------------------------------------------------------------------------
# Operating jobs: run now, forget, prune, health
# ---------------------------------------------------------------------------------------
_TRIGGER = "UPDATE {s}.job_schedules SET next_run_at = now(), updated_at = now() WHERE name = %s"
_FORGET = "DELETE FROM {s}.job_schedules WHERE name = %s"
_PRUNE_RUNS = """
DELETE FROM {s}.job_runs
 WHERE started_at < now() - make_interval(secs => %s) AND status <> 'running'
"""


def trigger(conn: Connection, name: str, *, schema: str = DEFAULT_SCHEMA) -> bool:
    """Make a job due now. A worker runs it on its next check (unless it's running)."""
    return rowcount(conn, q(_TRIGGER, schema), (name,)) == 1


async def atrigger(conn: AsyncConnection, name: str, *, schema: str = DEFAULT_SCHEMA) -> bool:
    """Make a job due now. A worker runs it on its next check (unless it's running)."""
    return await arowcount(conn, q(_TRIGGER, schema), (name,)) == 1


def forget(conn: Connection, name: str, *, schema: str = DEFAULT_SCHEMA) -> bool:
    """Remove a job you no longer run, so health() stops reporting it overdue. Its run
    records stay until pruned."""
    return rowcount(conn, q(_FORGET, schema), (name,)) == 1


async def aforget(conn: AsyncConnection, name: str, *, schema: str = DEFAULT_SCHEMA) -> bool:
    """Remove a job you no longer run, so health() stops reporting it overdue."""
    return await arowcount(conn, q(_FORGET, schema), (name,)) == 1


def prune_runs(
    conn: Connection, older_than: timedelta = timedelta(days=30), *, schema: str = DEFAULT_SCHEMA
) -> int:
    """Delete run records older than `older_than`. Returns how many."""
    return rowcount(conn, q(_PRUNE_RUNS, schema), (older_than.total_seconds(),))


async def aprune_runs(
    conn: AsyncConnection,
    older_than: timedelta = timedelta(days=30),
    *,
    schema: str = DEFAULT_SCHEMA,
) -> int:
    """Delete run records older than `older_than`. Returns how many."""
    return await arowcount(conn, q(_PRUNE_RUNS, schema), (older_than.total_seconds(),))


@dataclass(frozen=True)
class JobHealth:
    name: str
    schedule: str
    next_run_at: datetime
    running: bool
    last_run: JobRun | None
    last_success_at: datetime | None
    problems: list[str]


_HEALTH = f"""
SELECT s.name, s.schedule, s.next_run_at, s.locked_until, now() AS now,
       to_jsonb(last) AS last_run,
       done.status AS done_status, done.error AS done_error, done.started_at AS done_at,
       ok.finished_at AS last_success_at
  FROM {{s}}.job_schedules s
  LEFT JOIN LATERAL (SELECT {_RUN_COLUMNS} FROM {{s}}.job_runs r
                      WHERE r.job = s.name ORDER BY r.id DESC LIMIT 1) last ON true
  LEFT JOIN LATERAL (SELECT status, error, started_at FROM {{s}}.job_runs r
                      WHERE r.job = s.name AND r.status IN ('succeeded', 'warning', 'failed')
                      ORDER BY r.id DESC LIMIT 1) done ON true
  LEFT JOIN LATERAL (SELECT finished_at FROM {{s}}.job_runs r
                      WHERE r.job = s.name AND r.status = 'succeeded'
                      ORDER BY r.id DESC LIMIT 1) ok ON true
 ORDER BY s.name
"""


def _run_from_json(data: dict | None) -> JobRun | None:
    if data is None:
        return None
    parse = datetime.fromisoformat
    return JobRun(
        id=data["id"],
        job=data["job"],
        status=data["status"],
        started_at=parse(data["started_at"]),
        finished_at=parse(data["finished_at"]) if data["finished_at"] else None,
        result=data["result"],
        error=data["error"],
    )


def _health(rows: list[dict], overdue_after: timedelta) -> list[JobHealth]:
    report = []
    for row in rows:
        now, problems = row["now"], []
        last = _run_from_json(row["last_run"])
        locked = row["locked_until"] is not None and row["locked_until"] > now
        if last is not None and last.status == "running" and not locked:
            problems.append(
                f"started at {last.started_at:%Y-%m-%d %H:%M %Z} and never finished: "
                "the worker may have stopped while it ran"
            )
        if row["done_status"] in ("failed", "warning"):
            what = "failed" if row["done_status"] == "failed" else "had a problem"
            problems.append(f"{what} at {row['done_at']:%Y-%m-%d %H:%M %Z}: {row['done_error']}")
        if not locked and row["next_run_at"] < now - overdue_after:
            problems.append(
                f"was due at {row['next_run_at']:%Y-%m-%d %H:%M %Z} and hasn't run: "
                "check that a worker is running"
            )
        report.append(
            JobHealth(
                row["name"],
                row["schedule"],
                row["next_run_at"],
                locked,
                last,
                row["last_success_at"],
                problems,
            )
        )
    return report


def health(
    conn: Connection,
    *,
    overdue_after: timedelta = timedelta(minutes=15),
    schema: str = DEFAULT_SCHEMA,
) -> list[JobHealth]:
    """Every scheduled job, its last run, and its problems, for a status page."""
    return _health(fetch(conn, q(_HEALTH, schema)), overdue_after)


async def ahealth(
    conn: AsyncConnection,
    *,
    overdue_after: timedelta = timedelta(minutes=15),
    schema: str = DEFAULT_SCHEMA,
) -> list[JobHealth]:
    """Every scheduled job, its last run, and its problems, for a status page."""
    return _health(await afetch(conn, q(_HEALTH, schema)), overdue_after)


def maintenance(
    *,
    outbox_after: timedelta | None = timedelta(days=7),
    idempotency_keys_after: timedelta | None = None,
    job_runs_after: timedelta | None = timedelta(days=30),
    schema: str = DEFAULT_SCHEMA,
) -> JobFn:
    """A job that prunes delivered outbox messages, old idempotency keys and old run
    records. Idempotency keys are kept unless you say how long: that's a promise to your
    clients, so it's your call.

        scheduler.add("pgbaton_maintenance", maintenance(), every(hours=1))
    """
    from . import idempotency, outbox

    async def pgbaton_maintenance(conn: AsyncConnection) -> dict[str, int]:
        result = {}  # each prune commits its own batches
        if outbox_after is not None:
            result["outbox"] = await outbox.aprune(conn, outbox_after, schema=schema)
        if idempotency_keys_after is not None:
            result["idempotency_keys"] = await idempotency.aprune(
                conn, idempotency_keys_after, schema=schema
            )
        if job_runs_after is not None:
            result["job_runs"] = await aprune_runs(conn, job_runs_after, schema=schema)
        return result

    return pgbaton_maintenance
