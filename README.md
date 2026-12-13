# pgbaton

[![CI](https://github.com/affniz/pgbaton/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/affniz/pgbaton/actions/workflows/ci.yml)
[![PyPI](https://img.shields.io/pypi/v/pgbaton)](https://pypi.org/project/pgbaton/)
[![Python versions](https://img.shields.io/pypi/pyversions/pgbaton)](https://pypi.org/project/pgbaton/)
[![License](https://img.shields.io/github/license/affniz/pgbaton)](https://github.com/affniz/pgbaton/blob/main/LICENSE)

Transactional outbox, idempotency keys and scheduled jobs on Postgres, for psycopg 3.

Three things most services end up building, done once, on the database you already have.
There's no broker, no Redis and no Celery beat:

- **Outbox**: record a message in the same transaction as the change it describes. A
  dispatcher sends it afterwards, at least once, with retries.
- **Idempotency keys**: one request per key does the work. Duplicates, including
  concurrent ones, get the first response back.
- **Scheduled jobs**: each run happens once however many workers there are. A host that
  slept catches up once, runs never overlap, every run is recorded, and you get alerts and
  a health report.

[docs/DESIGN.md](https://github.com/affniz/pgbaton/blob/main/docs/DESIGN.md) explains how each piece works and why.

Requires Python 3.11+ and Postgres 13+.

## Quickstart

You need Docker and Python 3.11+. Start a Postgres, then run the example that uses all three
parts:

```bash
docker run -d --name pgbaton-postgres -e POSTGRES_PASSWORD=postgres -p 5432:5432 postgres:17
```

```bash
git clone https://github.com/affniz/pgbaton && cd pgbaton
```

```bash
pip install -e ".[binary]"
```

```bash
DATABASE_URL=postgresql://postgres:postgres@localhost/postgres python examples/quickstart.py
```

```text
first request:  {'item': 'coffee', 'order_id': 1}  replayed=False
same key again: {'item': 'coffee', 'order_id': 1}  replayed=True
delivered message 1: order.placed {'item': 'coffee', 'order_id': 1}
job count_orders: succeeded {'orders': 1}
health count_orders: next run 10:24, problems=[]
```

The same request sent twice did its work once. The message written with the order was
delivered, and a scheduled job ran and reported healthy. [examples/quickstart.py](https://github.com/affniz/pgbaton/blob/main/examples/quickstart.py)
is about 60 lines.

## Install

```bash
pip install "pgbaton[binary]"
```

The `binary` extra installs psycopg's prebuilt binaries. Leave it out if your project
already installs psycopg its own way.

```bash
pgbaton install postgresql://localhost/myapp
```

`pgbaton install` creates a `pgbaton` schema with five tables, and running it again is
safe. You can also do this from code with `pgbaton.install(conn)` / `await
pgbaton.ainstall(conn)`. If you use your own migration tool, `pgbaton sql` prints the DDL.
Pass `--schema` / `schema=` to use a different schema name.

Write-side calls come in sync and async forms (`emit`/`aemit`, `claim`/`aclaim`, …) and run
inside your own transaction. The two workers, `Dispatcher` and `Scheduler`, are asyncio and
take a `psycopg_pool.AsyncConnectionPool`.

## Examples

- [examples/quickstart.py](https://github.com/affniz/pgbaton/blob/main/examples/quickstart.py): all three parts in one script that
  runs and exits.
- [examples/fastapi_app.py](https://github.com/affniz/pgbaton/blob/main/examples/fastapi_app.py): an orders service. `POST /orders`
  takes an `Idempotency-Key` header and writes an `order.placed` message in the same
  transaction as the order. The dispatcher and scheduler start and stop with the app, and
  `/ops/jobs` and `/ops/outbox` show job health and the outbox backlog. Run it with
  `uvicorn examples.fastapi_app:app`.

Both examples are run by the test suite, so they stay working.

## Outbox

```python
import pgbaton

with conn.transaction():
    order_id = create_order(conn, ...)
    pgbaton.emit(conn, "order.created", {"order_id": order_id}, destination="webhooks")
```

The message commits only if the order does, and rolls back with it. Calling `emit` on an
autocommit connection outside a transaction raises `NotInTransaction` rather than
committing on its own. Use `emit_many` to write several messages in one round trip. Each
message has a `key` (for example a partition key), `headers`, and an optional `delay`.

Send messages from a worker:

```python
from psycopg_pool import AsyncConnectionPool
from pgbaton import Dispatcher, Message, PermanentFailure

pool = AsyncConnectionPool("postgresql://localhost/myapp")
dispatcher = Dispatcher(pool)

@dispatcher.handler("webhooks")
async def send(message: Message) -> None:
    response = await http.post(url, json=message.payload,
                               headers={"Idempotency-Key": str(message.id)})
    if response.status_code == 410:
        raise PermanentFailure("endpoint gone")  # stop retrying
    response.raise_for_status()                   # any exception: retry later

await dispatcher.run()  # dispatcher.stop() to finish
```

- Run a dispatcher in as many processes as you like. `SKIP LOCKED` gives each one
  different messages.
- Each dispatcher keeps up to `concurrency` sends in flight (50 by default) and claims
  more as they finish, so a slow send holds up only itself. Each outcome is written as
  soon as its send finishes.
- For a history of attempts, pass `on_attempt=`. It gets the connection and an `Attempt`
  (message, status, error, retry delay, start time, duration) after each outcome is
  written, in the same transaction, so you can insert into a table of your own:

  ```python
  from pgbaton import Attempt

  async def log_attempt(conn, attempt: Attempt) -> None:
      await conn.execute("INSERT INTO delivery_log VALUES (%s, %s, %s, %s)",
                         (attempt.message.id, attempt.message.attempt,
                          attempt.status, attempt.error))

  dispatcher = Dispatcher(pool, on_attempt=log_attempt)
  ```
- `outbox.key` is indexed (where set), so you can find a resource's messages by key.
- Delivery is **at least once**. Consumers should dedupe on `message.id`.
- The default retry schedule is 5 s, 30 s, 2 min, 10 min, 30 min, 2 h and 6 h, each ±20%:
  8 attempts over about 9 hours. After that the message is `failed`, and
  `outbox.retry(conn, id)` starts a new round. Pass `RetryPolicy(...)` to change it.
- **Order isn't guaranteed**: retries reorder messages. Consumers should treat a message as
  "this changed" and use the payload's state, or re-fetch the resource.
- `outbox.backlog(conn)` returns pending, due and failed counts per destination.
  `outbox.prune(conn, older_than)` deletes delivered messages.

## Idempotency keys

```python
from pgbaton import IdempotencyKeyReused, idempotent

def transfer(conn, key: str, body: dict) -> tuple[dict, bool]:
    return idempotent(
        conn, key, {"op": "transfer", **body},
        lambda c: do_transfer(c, body),   # runs at most once per key
        scope=tenant_id,
    )

response, replayed = transfer(conn, request.headers["Idempotency-Key"], body)
# replayed -> set an "Idempotent-Replayed: true" header
# IdempotencyKeyReused (same key, different body) -> 422
```

- Duplicates replay the stored response, which is identical to what the first caller got,
  down to key order. Both come back from the database as jsonb, so UUIDs, datetimes and
  Decimals are strings in both cases.
- Concurrent duplicates wait on the key's primary key until the first request finishes.
  If it commits, the duplicates replay its response. If it rolls back, one of them does
  the work.
- **Failures aren't cached.** If `work` raises, the claim rolls back with everything else,
  so a retry with the same key runs again.
- To do it by hand, call `c = claim(conn, key, request)` in your transaction. If
  `c.replayed`, return `c.response`. Otherwise do the work and call `c.complete(response)`.
- Keys are kept until you prune them with `idempotency.prune(conn, older_than)`. Stripe
  keeps them for 24 hours.
- Use READ COMMITTED (the default). Under REPEATABLE READ, a racing duplicate gets a
  serialization failure instead of a replay. That's safe, but you then have to retry it.

## Scheduled jobs

```python
from datetime import timedelta
from pgbaton import Outcome, Scheduler, daily, every, jobs

async def email_admins(run: jobs.JobRun) -> None:
    ...  # called on the first failed or warning run after a success

scheduler = Scheduler(pool, on_alert=email_admins)

@scheduler.job(every(hours=1))
async def purge_trash(conn) -> dict:
    cur = await conn.execute("DELETE FROM trash WHERE deleted_at < now() - interval '30 days'")
    return {"purged": cur.rowcount}

@scheduler.job(daily(7, tz="Europe/London"), timeout=timedelta(minutes=20))
async def morning_report(conn):
    if not await anything_to_report(conn):
        return Outcome.skipped("nothing new")
    sent, bounced = await send_reports(conn)
    if bounced:
        return Outcome.warning(f"{bounced} emails bounced", sent=sent)
    return {"sent": sent}

scheduler.add("pgbaton_maintenance", jobs.maintenance(), every(hours=1))
await scheduler.run()  # scheduler.stop() to finish
```

- **Once per occurrence, across all workers.** Workers claim due jobs with `FOR UPDATE SKIP
  LOCKED`.
- **Catch-up, not pile-up.** A host that slept through 07:00 runs the job once when it
  wakes. A job registered after its daily hour runs today, not tomorrow.
- **No overlap.** A running job is locked until it finishes or its `timeout` (default 1 h)
  runs out. At the timeout the job is cancelled, so a lock that has expired means the
  worker died.
- **Every run is recorded** in `job_runs`: status, `result` and `error`. A job gets a pooled
  connection that is committed if it returns and rolled back if it raises. The run record
  is written separately, so it survives the rollback.
- **Health for a status page:** `jobs.health(conn)` lists every job with its last run, last
  success and problems. A problem is a job that's failing, a run that never finished, or
  a job overdue because no worker is running.
- `jobs.trigger(conn, name)` makes a job run on the next check. `jobs.forget(conn, name)`
  removes a job you've deleted from your code.

Any object with `first_run(now)`, `next_run(now)` and `describe()` works as a schedule, so
you can plug in cron expressions.

## Running the workers

The dispatcher and the scheduler are independent. Run them in your web process or in a
worker process of their own:

```python
async with AsyncConnectionPool(DSN) as pool:
    await asyncio.gather(dispatcher.run(), scheduler.run())
```

## How it compares

pgbaton is deliberately small. Other Postgres-backed Python libraries cover more ground,
and they're the better choice in some cases:

- **You want a general task queue**, where you enqueue functions with arguments and
  workers wake instantly. [Procrastinate](https://github.com/procrastinate-org/procrastinate)
  (sync and async, periodic tasks, Django integration) and
  [PgQueuer](https://github.com/janbjorge/pgqueuer) (asyncio, `LISTEN/NOTIFY` wake-ups,
  cron schedules, transactional enqueue) are both mature. pgbaton's dispatcher polls,
  every second by default, and doesn't use `LISTEN/NOTIFY`.
- **You use SQLAlchemy's `AsyncSession` with asyncpg.** The unrelated
  [pgrelay](https://pypi.org/project/pgrelay/) enqueues into your session, and has lease
  heartbeats, a dead-letter state and an admin API.

pgbaton is for when you want these together, in one schema with no extra process:

- **API idempotency keys** that replay the first response to duplicate requests, stored in
  the same transaction as your writes.
- **An outbox** whose messages commit with your change, delivered by per-destination
  handlers with retries.
- **Scheduled jobs** with recorded runs, skipped and warning outcomes, alerts on the first
  failure, and a health report for a status page.
- **Plain psycopg 3**, with sync and async versions of every call you make inside your
  transactions.

These comparisons reflect each project's own description as of December 2026.

## Development

```bash
createdb pgbaton_test
```

```bash
uv sync && uv run pytest
```

The tests need a Postgres at `$DATABASE_URL` (default
`postgresql://postgres:postgres@localhost/pgbaton_test`). Each test installs into a
throwaway schema.

## Releasing

1. Update `version` in `pyproject.toml` and the heading in `CHANGELOG.md`, then commit.
2. Tag the commit and push the tag:

   ```bash
   git tag v0.1.0 && git push origin v0.1.0
   ```

The release workflow runs the tests, checks the tag matches the version, builds the
package and publishes it to PyPI through trusted publishing. No API token is needed.

## License

MIT. See [LICENSE](https://github.com/affniz/pgbaton/blob/main/LICENSE).
