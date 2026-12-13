import asyncio
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

import pytest

from pgbaton import Outcome, Scheduler, daily, every, jobs

from .conftest import scalar

LONDON = ZoneInfo("Europe/London")


@pytest.fixture
def conn(autoconn):
    return autoconn


def schedule_row(conn, schema, name):
    return conn.execute(
        f"SELECT next_run_at, locked_until, schedule FROM {schema}.job_schedules WHERE name = %s",
        (name,),
    ).fetchone()


def runs(conn, schema, columns="job, status, result, error"):
    return conn.execute(f"SELECT {columns} FROM {schema}.job_runs ORDER BY id").fetchall()


def make_due(conn, schema, name):
    conn.execute(
        f"UPDATE {schema}.job_schedules SET next_run_at = now() - interval '1 second'"
        " WHERE name = %s",
        (name,),
    )


async def tick(scheduler):
    return [await t for t in await scheduler.tick()]


# ---------------------------------------------------------------------------------------
# Schedules
# ---------------------------------------------------------------------------------------
def test_every():
    now = datetime(2026, 1, 1, tzinfo=UTC)
    s = every(minutes=15)
    assert s.first_run(now) == now
    assert s.next_run(now) == now + timedelta(minutes=15)
    assert s.describe() == "Every 15 minutes"
    assert every(hours=1).describe() == "Every hour"
    assert every(seconds=90).describe() == "Every 90 seconds"
    with pytest.raises(ValueError):
        every(seconds=0.5)


def test_daily_runs_today_if_registered_after_its_hour():
    s = daily(7, tz="Europe/London")
    morning = datetime(2026, 6, 1, 5, 0, tzinfo=LONDON)
    late = datetime(2026, 6, 1, 10, 0, tzinfo=LONDON)
    assert s.first_run(morning) == datetime(2026, 6, 1, 7, 0, tzinfo=LONDON)
    assert s.first_run(late) == datetime(2026, 6, 1, 7, 0, tzinfo=LONDON)  # due now
    assert s.next_run(late) == datetime(2026, 6, 2, 7, 0, tzinfo=LONDON)
    assert s.next_run(morning) == datetime(2026, 6, 1, 7, 0, tzinfo=LONDON)
    assert s.describe() == "Daily at 07:00 (Europe/London)"


def test_daily_keeps_wall_clock_time_across_dst():
    s = daily(7, tz="Europe/London")
    before = datetime(2026, 3, 28, 8, 0, tzinfo=LONDON)  # clocks go forward on the 29th
    nxt = s.next_run(before)
    assert nxt.astimezone(LONDON).hour == 7
    assert nxt.astimezone(UTC) - s._at(before.date()).astimezone(UTC) == timedelta(hours=23)
    # 01:30 doesn't exist that day: it runs at 02:30 local instead of being skipped
    gap = daily(1, 30, tz="Europe/London").next_run(datetime(2026, 3, 29, 0, 0, tzinfo=LONDON))
    assert gap.astimezone(LONDON).hour == 2 and gap.date().day == 29


def test_daily_validates():
    with pytest.raises(ValueError):
        daily(24)
    with pytest.raises(Exception):  # noqa: B017 (ZoneInfoNotFoundError)
        daily(7, tz="Mars/Olympus")


# ---------------------------------------------------------------------------------------
# Running
# ---------------------------------------------------------------------------------------
async def test_a_due_job_runs_once_and_is_rescheduled(conn, pool, schema):
    s = Scheduler(pool, schema=schema)

    @s.job(every(hours=1))
    async def count_things(c):
        await c.execute(f"INSERT INTO {schema}.work (note) VALUES ('ran')")
        return {"counted": 3}

    await s.register()
    [run] = await tick(s)
    assert (run.job, run.status, run.result) == ("count_things", "succeeded", {"counted": 3})
    assert await tick(s) == []  # not due again for an hour
    next_run_at, locked_until, schedule = schedule_row(conn, schema, "count_things")
    assert locked_until is None
    assert schedule == "Every hour"
    assert timedelta(minutes=59) < next_run_at - run.started_at <= timedelta(hours=1)
    assert scalar(conn, f"SELECT count(*) FROM {schema}.work") == 1


async def test_registering_keeps_the_schedule_unless_it_changed(conn, pool, schema):
    s = Scheduler(pool, schema=schema)
    s.add("j", lambda c: asyncio.sleep(0), every(hours=1))
    await s.register()
    conn.execute(f"UPDATE {schema}.job_schedules SET next_run_at = '2099-01-01'")
    await s.register()
    assert schedule_row(conn, schema, "j")[0].year == 2099

    s2 = Scheduler(pool, schema=schema)
    s2.add("j", lambda c: asyncio.sleep(0), every(hours=2))
    await s2.register()
    next_run_at, _, schedule = schedule_row(conn, schema, "j")
    assert (next_run_at.year, schedule) == (datetime.now().year, "Every 2 hours")


async def test_a_host_that_slept_catches_up_once(conn, pool, schema):
    s = Scheduler(pool, schema=schema)
    s.add("hourly", lambda c: asyncio.sleep(0), every(hours=1))
    await s.register()
    conn.execute(f"UPDATE {schema}.job_schedules SET next_run_at = now() - interval '3 days'")
    assert len(await tick(s)) == 1
    assert await tick(s) == []  # not 72 runs
    assert schedule_row(conn, schema, "hourly")[0] > datetime.now(UTC)


async def test_workers_racing_for_a_job_run_it_once(conn, pool, schema):
    ran = []

    def make():
        s = Scheduler(pool, schema=schema)

        @s.job(every(hours=1))
        async def contended(c):
            ran.append(1)
            await asyncio.sleep(0.05)

        return s

    schedulers = [make() for _ in range(6)]
    await schedulers[0].register()
    await asyncio.gather(*(tick(s) for s in schedulers))
    assert len(ran) == 1


async def test_runs_never_overlap(conn, pool, schema):
    release = asyncio.Event()
    s = Scheduler(pool, schema=schema)

    @s.job(every(seconds=1))
    async def slow(c):
        await release.wait()

    await s.register()
    [task] = await s.tick()
    await asyncio.sleep(0.05)
    make_due(conn, schema, "slow")
    assert await s.tick() == []  # still running: locked
    release.set()
    await task
    make_due(conn, schema, "slow")
    assert len(await tick(s)) == 1


async def test_outcomes(conn, pool, schema):
    s = Scheduler(pool, schema=schema)
    s.add(
        "skips",
        lambda c: asyncio.sleep(0, Outcome.skipped("nothing to do", checked=4)),
        every(hours=1),
    )
    s.add(
        "warns",
        lambda c: asyncio.sleep(0, Outcome.warning("2 of 5 emails bounced", sent=3)),
        every(hours=1),
    )
    s.add("none", lambda c: asyncio.sleep(0), every(hours=1))
    await s.register()
    await tick(s)
    assert sorted(runs(conn, schema)) == [
        ("none", "succeeded", {}, None),
        ("skips", "skipped", {"skipped": "nothing to do", "checked": 4}, None),
        ("warns", "warning", {"sent": 3}, "2 of 5 emails bounced"),
    ]


async def test_a_failed_job_rolls_back_its_work_but_keeps_its_record(conn, pool, schema):
    s = Scheduler(pool, schema=schema)

    @s.job(every(hours=1))
    async def breaks(c):
        await c.execute(f"INSERT INTO {schema}.work (note) VALUES ('half')")
        raise ValueError("bad row 17")

    await s.register()
    [run] = await tick(s)
    assert (run.status, run.error) == ("failed", "ValueError: bad row 17")
    assert run.finished_at is not None
    assert scalar(conn, f"SELECT count(*) FROM {schema}.work") == 0
    assert schedule_row(conn, schema, "breaks")[1] is None  # unlocked


async def test_a_job_is_cancelled_at_its_timeout(conn, pool, schema):
    s = Scheduler(pool, schema=schema)

    @s.job(every(hours=1), timeout=timedelta(seconds=0.1))
    async def hangs(c):
        await c.execute("SELECT pg_sleep(10)")

    await s.register()
    [run] = await asyncio.wait_for(tick(s), 5)
    assert run.status == "failed" and run.error.startswith("timed out after")


async def test_alerts_fire_on_the_first_bad_run_in_a_row(conn, pool, schema):
    alerts = []
    script = iter(["fail", "fail", "skip", "ok", "warn", "fail"])

    async def on_alert(run):
        alerts.append(run.status)

    s = Scheduler(pool, schema=schema, on_alert=on_alert)

    @s.job(every(hours=1))
    async def flaky(c):
        match next(script):
            case "fail":
                raise RuntimeError("down")
            case "skip":
                return Outcome.skipped("quiet")
            case "warn":
                return Outcome.warning("partly")

    await s.register()
    for _ in range(6):
        make_due(conn, schema, "flaky")
        await tick(s)
    # fail (alert), fail (no: still failing), skip, ok, warn (alert), fail (no)
    assert alerts == ["failed", "warning"]


async def test_a_broken_alert_hook_does_not_break_the_scheduler(conn, pool, schema):
    async def on_alert(run):
        raise RuntimeError("smtp down")

    s = Scheduler(pool, schema=schema, on_alert=on_alert)
    s.add("f", lambda c: asyncio.sleep(0, Outcome.warning("x")), every(hours=1))
    await s.register()
    [run] = await tick(s)
    assert run.status == "warning"


async def test_run_and_stop(conn, pool, schema):
    s = Scheduler(pool, schema=schema, interval=0.05)
    done = asyncio.Event()

    @s.job(every(hours=1))
    async def once(c):
        done.set()

    task = asyncio.create_task(s.run())
    await asyncio.wait_for(done.wait(), 5)
    s.stop()
    await asyncio.wait_for(task, 5)
    assert [r[1] for r in runs(conn, schema)] == ["succeeded"]


async def test_a_stop_before_run_is_kept(conn, pool, schema):
    s = Scheduler(pool, schema=schema, interval=0.05)
    s.add("never", lambda c: asyncio.sleep(0), every(hours=1))
    s.stop()
    await asyncio.wait_for(s.run(), 1)
    assert runs(conn, schema) == []


def test_names_must_be_unique(pool):
    s = Scheduler(pool)
    s.add("a", lambda c: asyncio.sleep(0), every(hours=1))
    with pytest.raises(ValueError):
        s.add("a", lambda c: asyncio.sleep(0), every(hours=1))


async def test_a_job_must_return_a_dict_none_or_outcome(conn, pool, schema):
    s = Scheduler(pool, schema=schema)
    s.add("bad", lambda c: asyncio.sleep(0, 42), every(hours=1))
    await s.register()
    [run] = await tick(s)
    assert run.status == "failed" and "not int" in run.error


# ---------------------------------------------------------------------------------------
# Operating
# ---------------------------------------------------------------------------------------
async def test_trigger_forget_and_prune(conn, pool, schema):
    s = Scheduler(pool, schema=schema)
    s.add("daily_report", lambda c: asyncio.sleep(0), daily(7))
    await s.register()
    conn.execute(f"UPDATE {schema}.job_schedules SET next_run_at = now() + interval '1 day'")
    assert await tick(s) == []
    assert jobs.trigger(conn, "daily_report", schema=schema)
    assert len(await tick(s)) == 1
    assert not jobs.trigger(conn, "nope", schema=schema)

    conn.execute(f"UPDATE {schema}.job_runs SET started_at = now() - interval '31 days'")
    assert jobs.prune_runs(conn, schema=schema) == 1
    assert jobs.forget(conn, "daily_report", schema=schema)
    assert jobs.health(conn, schema=schema) == []


async def test_health(conn, pool, schema):
    s = Scheduler(pool, schema=schema)
    s.add("fine", lambda c: asyncio.sleep(0, {"ok": 1}), every(hours=1))

    async def broken(c):
        raise RuntimeError("no route to host")

    s.add("broken", broken, every(hours=1))
    s.add("stuck", lambda c: asyncio.sleep(0), every(hours=1))
    s.add("overdue", lambda c: asyncio.sleep(0), every(hours=1))
    await s.register()
    conn.execute(
        f"UPDATE {schema}.job_schedules SET next_run_at = now() + interval '1 hour'"
        " WHERE name IN ('stuck', 'overdue')"
    )
    await tick(s)
    # "stuck": a run that started and whose worker died (its lease has lapsed)
    conn.execute(
        f"INSERT INTO {schema}.job_runs (job, status, started_at)"
        " VALUES ('stuck', 'running', now() - interval '2 hours')"
    )
    # "overdue": due an hour ago and nobody ran it
    conn.execute(
        f"UPDATE {schema}.job_schedules SET next_run_at = now() - interval '1 hour'"
        " WHERE name = 'overdue'"
    )

    report = {h.name: h for h in jobs.health(conn, schema=schema)}
    assert report["fine"].problems == []
    assert report["fine"].last_success_at is not None
    assert report["fine"].last_run.result == {"ok": 1}
    [problem] = report["broken"].problems
    assert problem.startswith("failed at") and "no route to host" in problem
    assert report["broken"].last_success_at is None
    [problem] = report["stuck"].problems
    assert "never finished" in problem
    [problem] = report["overdue"].problems
    assert "check that a worker is running" in problem
    assert report["overdue"].last_run is None

    async with pool.connection() as c:
        assert [h.name for h in await jobs.ahealth(c, schema=schema)] == sorted(report)


async def test_maintenance_job(conn, pool, schema):
    import pgbaton

    with conn.transaction():
        pgbaton.emit(conn, "t", {}, schema=schema)
        pgbaton.claim(conn, "k", {}, schema=schema).complete(1)
    conn.execute(
        f"UPDATE {schema}.outbox SET status = 'delivered', delivered_at = now(),"
        " created_at = now() - interval '8 days'"
    )
    conn.execute(f"UPDATE {schema}.idempotency_keys SET created_at = now() - interval '2 days'")
    s = Scheduler(pool, schema=schema)
    s.add(
        "maintenance",
        jobs.maintenance(idempotency_keys_after=timedelta(days=1), schema=schema),
        every(hours=1),
    )
    await s.register()
    [run] = await tick(s)
    assert run.result == {"outbox": 1, "idempotency_keys": 1, "job_runs": 0}
