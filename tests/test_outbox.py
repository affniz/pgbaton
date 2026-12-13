import asyncio
from collections import Counter
from datetime import timedelta

import pytest

import pgbaton
from pgbaton import Attempt, Dispatcher, Envelope, Message, PermanentFailure, RetryPolicy, outbox

from .conftest import scalar

NO_WAIT = RetryPolicy(delays=(0, 0), jitter=0)  # 3 attempts, each due again at once


@pytest.fixture
def conn(autoconn):
    """Autocommit, so the dispatcher's pool sees what the test writes."""
    return autoconn


def rows(conn, schema, columns="id, destination, topic, status, attempts, last_error"):
    return conn.execute(f"SELECT {columns} FROM {schema}.outbox ORDER BY id").fetchall()


# ---------------------------------------------------------------------------------------
# Write side
# ---------------------------------------------------------------------------------------
def test_a_message_commits_and_rolls_back_with_the_change(conn, schema):
    with conn.transaction():
        conn.execute(f"INSERT INTO {schema}.work (note) VALUES ('kept')")
        kept = pgbaton.emit(conn, "thing.created", {"n": 1}, schema=schema)
    with pytest.raises(RuntimeError), conn.transaction():
        conn.execute(f"INSERT INTO {schema}.work (note) VALUES ('lost')")
        pgbaton.emit(conn, "thing.created", {"n": 2}, schema=schema)
        raise RuntimeError("rolled back")
    assert [r[0] for r in rows(conn, schema)] == [kept]


def test_emit_refuses_to_commit_on_its_own(autoconn, schema):
    with pytest.raises(pgbaton.NotInTransaction):
        pgbaton.emit(autoconn, "t", {}, schema=schema)


def test_emit_many_keeps_order_and_fields(conn, schema):
    with conn.transaction():
        ids = pgbaton.emit_many(
            conn,
            [
                Envelope("a", {"x": 1}),
                Envelope("b", [1, 2], destination="kafka", key="acct-1", headers={"h": "v"}),
                Envelope("c", None, delay=timedelta(hours=1)),
            ],
            schema=schema,
        )
        assert pgbaton.emit_many(conn, [], schema=schema) == []
    assert ids == sorted(ids)
    got = rows(
        conn,
        schema,
        "topic, destination, key, payload, headers, "
        "next_attempt_at > now() + interval '59 minutes'",
    )
    assert got == [
        ("a", "default", None, {"x": 1}, {}, False),
        ("b", "kafka", "acct-1", [1, 2], {"h": "v"}, False),
        ("c", "default", None, None, {}, True),
    ]


# ---------------------------------------------------------------------------------------
# Dispatcher
# ---------------------------------------------------------------------------------------
def emit_committed(conn, schema, *envelopes):
    with conn.transaction():
        return pgbaton.emit_many(conn, envelopes, schema=schema)


async def test_dispatcher_delivers_through_the_destination_handler(conn, pool, schema):
    [mid] = emit_committed(conn, schema, Envelope("t", {"v": 1}, key="k", headers={"a": "b"}))
    seen: list[Message] = []
    d = Dispatcher(pool, schema=schema)

    @d.handler()
    async def handle(message: Message) -> None:
        seen.append(message)

    assert await d.dispatch_once() == 1
    assert await d.dispatch_once() == 0
    [m] = seen
    assert (m.id, m.topic, m.key, m.payload, m.headers, m.attempt) == (
        mid,
        "t",
        "k",
        {"v": 1},
        {"a": "b"},
        1,
    )
    assert rows(conn, schema, "status, delivered_at IS NOT NULL") == [("delivered", True)]


async def test_only_destinations_with_a_handler_are_claimed(conn, pool, schema):
    emit_committed(
        conn,
        schema,
        Envelope("t", 1, destination="mine"),
        Envelope("t", 2, destination="someone-elses"),
    )
    d = Dispatcher(pool, schema=schema)
    d.add_handler("mine", lambda m: asyncio.sleep(0))
    assert await d.dispatch_once() == 1
    assert [r[3] for r in rows(conn, schema)] == ["delivered", "pending"]


async def test_failures_are_retried_with_backoff(conn, pool, schema):
    emit_committed(conn, schema, Envelope("t", {}))
    d = Dispatcher(pool, schema=schema, retry=RetryPolicy(delays=(600,), jitter=0))

    @d.handler()
    async def handle(message):
        raise ConnectionError("receiver down")

    assert await d.dispatch_once() == 1
    [(status, attempts, error, wait)] = rows(
        conn, schema, "status, attempts, last_error, extract(epoch FROM next_attempt_at - now())"
    )
    assert (status, attempts, error) == ("pending", 1, "ConnectionError: receiver down")
    assert 590 < wait <= 600
    assert await d.dispatch_once() == 0  # not due yet


async def test_a_message_fails_after_its_last_attempt(conn, pool, schema):
    emit_committed(conn, schema, Envelope("t", {}))
    d = Dispatcher(pool, schema=schema, retry=NO_WAIT)
    attempts = []

    @d.handler()
    async def handle(message):
        attempts.append(message.attempt)
        raise RuntimeError

    for _ in range(5):
        await d.dispatch_once()
    assert attempts == [1, 2, 3]
    assert rows(conn, schema, "status, attempts, last_error") == [("failed", 3, "RuntimeError")]

    # retry() gives it a fresh round
    with conn.transaction():
        assert outbox.retry(conn, rows(conn, schema)[0][0], schema=schema)
    handle_ok = []
    d.handlers["default"] = lambda m: asyncio.sleep(0, handle_ok.append(m.attempt))
    await d.dispatch_once()
    assert handle_ok == [1]
    assert rows(conn, schema, "status") == [("delivered",)]


async def test_permanent_failure_stops_retries(conn, pool, schema):
    emit_committed(conn, schema, Envelope("t", {}))
    d = Dispatcher(pool, schema=schema, retry=NO_WAIT)

    @d.handler()
    async def handle(message):
        raise PermanentFailure("410 Gone")

    await d.dispatch_once()
    assert await d.dispatch_once() == 0
    assert rows(conn, schema, "status, attempts, last_error") == [
        ("failed", 1, "PermanentFailure: 410 Gone")
    ]


async def test_a_slow_handler_times_out_and_is_retried(conn, pool, schema):
    emit_committed(conn, schema, Envelope("t", {}))
    d = Dispatcher(pool, schema=schema, timeout=0.1, retry=NO_WAIT)

    @d.handler()
    async def handle(message):
        await asyncio.sleep(5)

    await d.dispatch_once()
    assert rows(conn, schema, "status, last_error") == [("pending", "timed out after 0.1s")]


async def test_a_stale_outcome_does_not_overwrite_a_newer_attempt(conn, pool, schema):
    """If our lease lapsed and another dispatcher re-claimed the message, our result is
    discarded."""
    emit_committed(conn, schema, Envelope("t", {}))
    d = Dispatcher(pool, schema=schema)

    @d.handler()
    async def handle(message):
        # meanwhile, another dispatcher claims it again
        async with pool.connection() as c:
            await c.execute(f"UPDATE {schema}.outbox SET attempts = attempts + 1")

    await d.dispatch_once()
    assert rows(conn, schema, "status, attempts") == [("pending", 2)]


async def test_concurrent_dispatchers_deliver_each_message_once(conn, pool, schema):
    emit_committed(conn, schema, *(Envelope("t", {"i": i}) for i in range(40)))
    delivered = Counter()

    def make():
        d = Dispatcher(pool, schema=schema, batch_size=3)

        @d.handler()
        async def handle(message):
            await asyncio.sleep(0.01)
            delivered[message.id] += 1

        return d

    dispatchers = [make() for _ in range(6)]

    async def drain(d):
        while await d.dispatch_once():
            pass

    await asyncio.gather(*(drain(d) for d in dispatchers))
    assert len(delivered) == 40
    assert set(delivered.values()) == {1}


async def test_run_until_stopped(conn, pool, schema):
    d = Dispatcher(pool, schema=schema, interval=0.05)
    got = asyncio.Queue()
    d.add_handler("default", got.put)
    task = asyncio.create_task(d.run())
    emit_committed(conn, schema, Envelope("t", {"late": True}))
    message = await asyncio.wait_for(got.get(), 5)
    assert message.payload == {"late": True}
    d.stop()
    await asyncio.wait_for(task, 5)


async def test_an_outcome_is_recorded_as_soon_as_its_send_finishes(conn, pool, schema):
    """A slow send in the same batch doesn't leave a finished message reading pending."""
    [fast, slow] = emit_committed(conn, schema, Envelope("t", "fast"), Envelope("t", "slow"))
    release = asyncio.Event()
    d = Dispatcher(pool, schema=schema)

    @d.handler()
    async def handle(message):
        if message.payload == "slow":
            await release.wait()

    task = asyncio.create_task(d.dispatch_once())
    try:
        for _ in range(100):
            if rows(conn, schema, "id, status") == [(fast, "delivered"), (slow, "pending")]:
                break
            await asyncio.sleep(0.02)
        else:
            pytest.fail(f"fast message not recorded: {rows(conn, schema, 'id, status')}")
    finally:
        release.set()
    assert await task == 2
    assert rows(conn, schema, "status") == [("delivered",), ("delivered",)]


async def test_run_keeps_sending_while_one_send_hangs(conn, pool, schema):
    """One slow send holds up only its own slot, and in-flight sends never exceed
    `concurrency`."""
    emit_committed(conn, schema, Envelope("t", "slow"))
    d = Dispatcher(pool, schema=schema, batch_size=3, concurrency=4, interval=0.05, timeout=5)
    release = asyncio.Event()
    fast_done = asyncio.Event()
    in_flight = peak = delivered = 0

    @d.handler()
    async def handle(message):
        nonlocal in_flight, peak, delivered
        in_flight += 1
        peak = max(peak, in_flight)
        try:
            if message.payload == "slow":
                await release.wait()
            else:
                await asyncio.sleep(0.005)
                delivered += 1
                if delivered == 30:
                    fast_done.set()
        finally:
            in_flight -= 1

    task = asyncio.create_task(d.run())
    await asyncio.sleep(0.1)  # the slow send is in flight
    emit_committed(conn, schema, *(Envelope("t", i) for i in range(30)))
    try:
        await asyncio.wait_for(fast_done.wait(), 5)
    finally:
        release.set()
        d.stop()
        await asyncio.wait_for(task, 5)
    assert peak <= 4
    assert scalar(conn, f"SELECT count(*) FROM {schema}.outbox WHERE status = 'delivered'") == 31


async def test_on_attempt_sees_every_attempt_in_the_recording_transaction(conn, pool, schema):
    conn.execute(f"CREATE TABLE {schema}.attempts (message_id bigint, attempt int, status text)")
    [mid] = emit_committed(conn, schema, Envelope("t", {}))
    seen: list[Attempt] = []

    async def on_attempt(c, attempt: Attempt) -> None:
        seen.append(attempt)
        await c.execute(
            f"INSERT INTO {schema}.attempts VALUES (%s, %s, %s)",
            (attempt.message.id, attempt.message.attempt, attempt.status),
        )

    d = Dispatcher(pool, schema=schema, retry=NO_WAIT, on_attempt=on_attempt)
    calls = 0

    @d.handler()
    async def handle(message):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise ConnectionError("down")

    await d.dispatch_once()
    await d.dispatch_once()
    assert [(a.message.attempt, a.status, a.error, a.recorded) for a in seen] == [
        (1, "pending", "ConnectionError: down", True),
        (2, "delivered", None, True),
    ]
    assert seen[0].retry_in == 0 and seen[1].retry_in is None
    assert all(a.duration >= 0 and a.started_at.tzinfo for a in seen)
    got = conn.execute(f"SELECT * FROM {schema}.attempts ORDER BY attempt").fetchall()
    assert got == [(mid, 1, "pending"), (mid, 2, "delivered")]


async def test_a_failing_on_attempt_does_not_lose_the_outcome(conn, pool, schema):
    conn.execute(f"CREATE TABLE {schema}.attempts (n int)")
    emit_committed(conn, schema, Envelope("t", {}))

    async def on_attempt(c, attempt):
        await c.execute(f"INSERT INTO {schema}.attempts VALUES (1)")
        raise RuntimeError("history table full")

    d = Dispatcher(pool, schema=schema, on_attempt=on_attempt)
    d.add_handler("default", lambda m: asyncio.sleep(0))
    await d.dispatch_once()
    assert rows(conn, schema, "status") == [("delivered",)]
    assert scalar(conn, f"SELECT count(*) FROM {schema}.attempts") == 0  # rolled back


async def test_on_attempt_is_told_when_an_outcome_was_stale(conn, pool, schema):
    emit_committed(conn, schema, Envelope("t", {}))
    seen = []
    d = Dispatcher(pool, schema=schema, on_attempt=lambda c, a: asyncio.sleep(0, seen.append(a)))

    @d.handler()
    async def handle(message):
        async with pool.connection() as c:
            await c.execute(f"UPDATE {schema}.outbox SET attempts = attempts + 1")

    await d.dispatch_once()
    assert [(a.status, a.recorded) for a in seen] == [("delivered", False)]


async def test_a_stop_before_run_is_kept(conn, pool, schema):
    emit_committed(conn, schema, Envelope("t", {}))
    d = Dispatcher(pool, schema=schema, interval=0.05)
    got = asyncio.Queue()
    d.add_handler("default", got.put)
    d.stop()
    await asyncio.wait_for(d.run(), 1)
    assert got.empty()
    # and it can run again afterwards
    task = asyncio.create_task(d.run())
    await asyncio.wait_for(got.get(), 5)
    d.stop()
    await asyncio.wait_for(task, 5)


def test_timeout_must_be_shorter_than_the_lease(pool):
    with pytest.raises(ValueError):
        Dispatcher(pool, lease=10, timeout=10)


@pytest.mark.parametrize("bad", [{"batch_size": 0}, {"concurrency": 0}])
def test_batch_size_and_concurrency_must_be_positive(pool, bad):
    with pytest.raises(ValueError):
        Dispatcher(pool, **bad)


def test_retry_policy_jitter():
    policy = RetryPolicy(delays=(10, 100), jitter=0.2)
    assert policy.max_attempts == 3
    assert all(8 <= policy.delay(1) <= 12 for _ in range(100))
    assert all(80 <= policy.delay(5) <= 120 for _ in range(100))  # last delay repeats


# ---------------------------------------------------------------------------------------
# Operating it
# ---------------------------------------------------------------------------------------
async def test_prune_and_backlog(conn, pool, schema):
    emit_committed(
        conn, schema, *(Envelope("t", i) for i in range(5)), Envelope("t", "x", destination="other")
    )
    d = Dispatcher(pool, schema=schema, batch_size=3)
    d.add_handler("default", lambda m: asyncio.sleep(0))
    await d.dispatch_once()  # 3 delivered, 2 pending
    conn.execute(f"UPDATE {schema}.outbox SET created_at = now() - interval '8 days'")

    backlog = {r["destination"]: r for r in outbox.backlog(conn, schema=schema)}
    assert (backlog["default"]["pending"], backlog["default"]["failed"]) == (2, 0)
    assert backlog["other"]["due"] == 1

    assert outbox.prune(conn, timedelta(days=7), batch_size=2, schema=schema) == 3
    assert scalar(conn, f"SELECT count(*) FROM {schema}.outbox") == 3
    async with pool.connection() as c:
        assert await outbox.aprune(c, timedelta(days=7), schema=schema) == 0
