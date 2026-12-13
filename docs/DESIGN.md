# Design

How each of pgbaton's three parts works, and why it's built that way.

## Shared choices

- **Its own schema.** Everything lives in one Postgres schema (`pgbaton` by default), so
  it can't collide with your tables. The schema name is validated as a plain lowercase
  identifier, because it's interpolated into SQL.
- **bigint identity keys.** pgbaton doesn't use `uuidv7()`, which needs Postgres 18. It
  supports Postgres 13 and up. Ids follow insert order, not commit order: a transaction
  that commits late can have a lower id than one already seen.
- **The caller's row factory is never relied on.** pgbaton opens its own cursors with
  `dict_row`, so it works with connections configured however your application likes.
- **Write-side calls refuse autocommit.** `emit()` and `claim()` are only correct if
  they commit with your change. On an autocommit connection outside a transaction block
  they raise `NotInTransaction` instead of quietly committing on their own.
- **Sync and async write side, async workers.** Applications use either style, so the
  calls you make inside your transactions come in both forms. The workers need
  concurrency, so they're asyncio only.
- **Leases, guarded by a token.** The outbox and the scheduler both claim work by pushing
  a timestamp forward, so a crashed worker's claim simply expires. Both also refuse to
  apply a late result from a claim that has since expired. For the outbox, the guard is
  the attempt number. For the scheduler, it's the lock time.

## Outbox

**The problem it solves** is the dual write. If you commit a change and then publish an
event, a crash between the two loses the event. If you publish first, you announce a
change that might still roll back. `emit()` inserts the message in the caller's
transaction, so it commits if and only if the change does.

**Delivery** is done by dispatchers, in three steps:

1. **Claim.** One statement, `UPDATE … WHERE id IN (SELECT … FOR UPDATE SKIP LOCKED)`,
   increments `attempts` and pushes `next_attempt_at` forward as a lease. Concurrent
   dispatchers get disjoint batches. If a dispatcher dies mid-send, its lease lapses and
   another one retries. That makes delivery at least once, so consumers dedupe on the
   message id.
2. **Send** with no transaction open and the pooled connection returned, so a slow
   consumer can't hold locks or starve the pool. The handler's timeout must be shorter
   than the lease, which the constructor enforces. Otherwise a slow send could still be
   running when another dispatcher retries it.
3. **Record** each outcome as soon as its send finishes, guarded by
   `attempts = <claimed attempt>`. If the lease lapsed and a newer attempt has started,
   the stale outcome is discarded instead of overwriting it. Recording per message, not
   per batch, means a delivered message never reads `pending` while another send in its
   batch is still running.

**Concurrency.** `run()` keeps up to `concurrency` sends in flight and claims more as
slots free up, at most `batch_size` per query. A slow send holds up only its own slot.
Waiting for a whole batch before claiming the next, as 0.1 did, let a few sends hanging
until their timeout stall everything behind them.

**Attempt history.** The table keeps only the latest attempt count and error. For a full
history, pass `on_attempt`: it's called after each outcome is written, on the same
connection and in the same transaction, so a row it writes commits with the outcome. If
it raises, its writes roll back to a savepoint and the outcome still commits. An attempt
cut short by a crash is never reported, since nothing survives to report it. pgbaton
doesn't keep its own attempts table: most applications don't need one, and it would add
a write to every send.

**Retries** wait 5 s, 30 s, 2 min, 10 min, 30 min, 2 h and 6 h, each with ±20% jitter, so a
consumer that comes back up isn't hit by every retry at once. That's 8 attempts over about
9 hours, after which the message is marked `failed`. A handler can give up at once by
raising `PermanentFailure`.

**Destinations.** Each message names a destination, and each destination has a handler in
code. A fan-out is one row per destination. pgbaton doesn't model subscriptions, because
those differ in every application. For the same reason, HTTP, request signing and SSRF
protection belong in the handler.

**One table.** There's only `outbox`. If you also want an immutable event log for clients
to page through, write it in the same transaction. It's a product feature, not part of
the outbox mechanism.

**Ordering isn't guaranteed.** Retries reorder messages, and ids follow insert order, not
commit order. Consumers should treat a message as "this changed", and either use the
payload's state or re-fetch the resource.

**Pruning** deletes delivered rows in id order from the oldest end, so it needs no extra
index on the hot path. Besides the partial index on pending rows, which the
dispatcher uses, there's a partial index on `(key, id)` where `key` is set, so you can
look up a resource's messages by key.

**Not done:** `LISTEN/NOTIFY` wake-ups. They would cut latency below the poll interval,
but they add a statement to every transaction that emits. An extra statement per
transaction has a measurable throughput cost, so this would need measuring first.

## Idempotency keys

**The INSERT is both the check and the claim:**

```sql
INSERT INTO idempotency_keys (scope, key, fingerprint) VALUES (...)
ON CONFLICT (scope, key) DO NOTHING RETURNING ...
```

- **Inserted:** this request does the work, and `complete()` stores its response in the
  same transaction.
- **Not inserted:** it's a duplicate. If the fingerprint matches, the stored response is
  replayed. If not, `IdempotencyKeyReused` is raised: reusing a key for a different
  request is a client bug, so it shouldn't silently replay the wrong thing.
- **Concurrent duplicates** wait on the primary key until the first request commits (then
  they replay) or rolls back (then one of them does the work). There's no in-progress
  state and no lock table. The test sends 25 identical requests at once.

**Failures aren't cached.** A request that raises rolls back its claim along with
everything else, so a retry with the same key runs again. Stripe caches errors instead.
Not caching them means a request rejected for, say, insufficient funds succeeds when
retried after a top-up.

**Replays are identical.** `complete()` stores the response and returns it as the
database stored it, not the caller's copy. jsonb reorders object keys, so returning the
caller's copy would give the first caller a differently ordered body from every
duplicate. The test compares the serialized JSON.

**The fingerprint** is a SHA-256 of the request's canonical JSON, so key order doesn't
matter. To catch a key reused across operations, put the operation in the request, as in
`{"op": "transfer", **body}`.

**Scope** is whatever you pass: a tenant, a user, or nothing. Two tenants can then both
send `order-1001`.

**Retention.** Keys have their own table with an index on `created_at`, so `prune()` can
expire them. How long to keep them is a promise to your clients, so pgbaton doesn't pick a
default.

**Isolation.** Use READ COMMITTED. Under REPEATABLE READ, a duplicate whose original
committed after the duplicate's snapshot gets a serialization failure instead of a
replay. That's safe, but you then have to retry it.

## Scheduled jobs

**The schedule lives in Postgres.** Each job has a row in `job_schedules` holding its
`next_run_at`, and workers claim due rows with `FOR UPDATE SKIP LOCKED`. Each occurrence
runs once however many workers there are, with no Celery beat and no Redis.

**Catch-up, not pile-up.** The next occurrence is computed from the database's `now()`,
not from the previous occurrence. If a host slept through several occurrences, it runs
the job once when it wakes. A daily job registered after its hour runs today instead of
waiting for tomorrow. This matters on hosts that sleep when idle, such as free hosting
tiers. Using the database's clock means workers with skewed clocks still agree.

**No overlap.** A claim sets `locked_until = now() + timeout`, and nobody claims the job
again until the run finishes or the lease expires. The run is also cancelled at its
timeout, so an expired lease means a dead worker, not a slow job. Unlocking checks the
token, so a run whose lease lapsed can't unlock a newer run.

**Every run is recorded** in `job_runs`: start, finish, status, result and error. A job
gets a pooled connection that is committed if it returns and rolled back if it raises.
The run record is written on separate connections, so a job that fails half-way still
leaves its record.

**Outcomes:**

- **succeeded:** the job returned a dict or nothing.
- **skipped** (`Outcome.skipped`): there was nothing to do. This doesn't count for or
  against the job's health.
- **warning** (`Outcome.warning`): it finished, but not all of it worked. It alerts like
  a failure.
- **failed:** the job raised an exception or timed out.

**Alerts** fire only on the first failed or warning run after a success, or on the first
run ever. Repeating an alert every hour wouldn't help, so it waits until the job has worked
again. Skipped runs are ignored when deciding. The alert is a hook (`on_alert`), and errors
in the hook are logged rather than breaking the scheduler.

**Health** (`jobs.health()`) reports three problems per job, for a status page:

- **failing:** the last finished run failed or had a warning.
- **stuck:** a run started and never finished, and its lease has lapsed, so the worker
  probably died while it ran.
- **overdue:** the job was due more than `overdue_after` ago (15 minutes by default) and
  isn't running. This catches a worker that's down, and also one that's alive but has
  stopped running this particular job.

**Removed jobs** stay in `job_schedules` and would show as overdue. `jobs.forget()`
removes them. The scheduler doesn't delete unknown jobs itself, because several services
can share one schema, each with its own set of jobs.
