# Changelog

## 0.2.0 (2026-12-13)

- **The dispatcher no longer waits for a whole batch.** `Dispatcher.run()` keeps up to
  `concurrency` sends in flight (default 50) and claims more as slots free up, so one
  slow send no longer stalls everything behind it. `batch_size` is now the most messages
  claimed by one query.
- **Each outcome is recorded as soon as its send finishes**, in `run()` and in
  `dispatch_once()`, so a delivered message no longer reads `pending` while the rest of
  its batch is in flight.
- **`on_attempt` hook** on `Dispatcher`, called with the connection and an `Attempt`
  after each outcome is written, in the same transaction, for keeping attempt history.
- **A `stop()` that arrives before `run()` is no longer lost**, for both `Dispatcher`
  and `Scheduler`. `run()` returns at once, and resets the flag on the way out so it
  can be started again.
- **Schema version 2** adds a partial index on `outbox (key, id) WHERE key IS NOT NULL`.
  `pgbaton install` (or `pgbaton sql` for your own migration tool) applies it. It blocks
  writes to the outbox while it builds. On a large outbox, build it first with
  `CREATE INDEX CONCURRENTLY outbox_key_idx ON pgbaton.outbox (key, id) WHERE key IS NOT NULL`,
  and the upgrade skips it.

## 0.1.1 (2026-12-11)

Documentation only. No code changes.

- The README, which is also the PyPI project page, now installs from PyPI rather than
  GitHub, and has CI, version, Python and license badges.

## 0.1.0 (2026-12-11)

First release.

- Transactional outbox: `emit` / `aemit` inside your transaction, and a `Dispatcher` that
  delivers messages through per-destination handlers, at least once, with retries.
- Idempotency keys: `idempotent` / `aidempotent` and `claim` / `aclaim`. Concurrent
  duplicates replay the first response byte for byte, and failures aren't cached.
- Scheduled jobs: a `Scheduler` coordinated through Postgres, with `every()` and `daily()`
  schedules, catch-up after downtime, no overlapping runs, run records, alerts and
  `health()`.
- `pgbaton install` and `pgbaton sql` commands.
