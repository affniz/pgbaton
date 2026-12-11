# Changelog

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
