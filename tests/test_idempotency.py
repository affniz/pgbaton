import asyncio
import json
import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import psycopg
import pytest

import pgbaton
from pgbaton import idempotency

from .conftest import DSN, scalar


def _record(conn, schema, note):
    conn.execute(f"INSERT INTO {schema}.work (note) VALUES (%s)", (note,))
    return {"note": note, "n": scalar(conn, f"SELECT count(*) FROM {schema}.work")}


def test_first_request_does_the_work_and_duplicates_replay_it(conn, schema):
    request = {"op": "transfer", "amount": 100}
    first, replayed = pgbaton.idempotent(
        conn, "k1", request, lambda c: _record(c, schema, "a"), schema=schema
    )
    assert not replayed
    second, replayed = pgbaton.idempotent(
        conn, "k1", request, lambda c: _record(c, schema, "b"), schema=schema
    )
    assert replayed
    assert second == first
    assert scalar(conn, f"SELECT count(*) FROM {schema}.work") == 1


def test_key_order_does_not_change_the_fingerprint():
    assert idempotency.fingerprint({"a": 1, "b": [1, 2]}) == idempotency.fingerprint(
        {"b": [1, 2], "a": 1}
    )
    assert idempotency.fingerprint({"a": 1}) != idempotency.fingerprint({"a": 2})


def test_reusing_a_key_for_a_different_request_is_an_error(conn, schema):
    pgbaton.idempotent(conn, "k1", {"amount": 100}, lambda c: {"ok": 1}, schema=schema)
    with pytest.raises(pgbaton.IdempotencyKeyReused):
        pgbaton.idempotent(conn, "k1", {"amount": 200}, lambda c: {"ok": 2}, schema=schema)


def test_scopes_keep_keys_apart(conn, schema):
    a, _ = pgbaton.idempotent(conn, "k1", {}, lambda c: "a", scope="tenant-a", schema=schema)
    b, replayed = pgbaton.idempotent(conn, "k1", {}, lambda c: "b", scope="tenant-b", schema=schema)
    assert (a, b, replayed) == ("a", "b", False)


def test_failures_are_not_cached(conn, schema):
    def fail(c):
        _record(c, schema, "partial")
        raise RuntimeError("insufficient funds")

    with pytest.raises(RuntimeError):
        pgbaton.idempotent(conn, "k1", {}, fail, schema=schema)
    # the claim and the partial work rolled back together
    assert scalar(conn, f"SELECT count(*) FROM {schema}.work") == 0
    assert scalar(conn, f"SELECT count(*) FROM {schema}.idempotency_keys") == 0
    result, replayed = pgbaton.idempotent(
        conn, "k1", {}, lambda c: _record(c, schema, "retry"), schema=schema
    )
    assert not replayed and result["note"] == "retry"


def test_the_first_response_and_its_replays_are_identical(conn, schema):
    value = {
        "id": uuid.UUID(int=7),
        "at": datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC),
        "amount": Decimal("10.50"),
    }
    first, _ = pgbaton.idempotent(conn, "k1", {}, lambda c: value, schema=schema)
    again, replayed = pgbaton.idempotent(conn, "k1", {}, lambda c: value, schema=schema)
    assert replayed
    assert (
        first
        == again
        == {
            "id": "00000000-0000-0000-0000-000000000007",
            "at": "2026-01-02T03:04:05+00:00",
            "amount": "10.50",
        }
    )


def test_replays_serialize_byte_for_byte_like_the_first_response(conn, schema):
    """jsonb reorders object keys, so the first response must come back from the database
    too, or the two HTTP bodies would differ."""
    value = {"order_id": 1, "item": "coffee", "a": {"zz": 1, "b": 2}}
    first, _ = pgbaton.idempotent(conn, "k1", {}, lambda c: value, schema=schema)
    again, replayed = pgbaton.idempotent(conn, "k1", {}, lambda c: value, schema=schema)
    assert replayed
    assert json.dumps(first) == json.dumps(again)


def test_claim_and_complete_by_hand(conn, schema):
    with conn.transaction():
        c = pgbaton.claim(conn, "k1", {"x": 1}, schema=schema)
        assert not c.replayed
        assert c.complete({"done": True}) == {"done": True}
        with pytest.raises(pgbaton.ClaimAlreadyCompleted):
            c.complete({"again": True})
    with conn.transaction():
        c = pgbaton.claim(conn, "k1", {"x": 1}, schema=schema)
        assert c.replayed and c.response == {"done": True}
        with pytest.raises(pgbaton.ClaimAlreadyCompleted):
            c.complete({})


def test_claim_refuses_to_commit_on_its_own(autoconn, schema):
    with pytest.raises(pgbaton.NotInTransaction):
        pgbaton.claim(autoconn, "k1", {}, schema=schema)


def test_claim_works_in_an_implicit_transaction(conn, schema):
    # autocommit off: the first statement opens a transaction, the caller commits
    c = pgbaton.claim(conn, "k1", {}, schema=schema)
    c.complete("ok")
    conn.rollback()
    assert scalar(conn, f"SELECT count(*) FROM {schema}.idempotency_keys") == 0


@pytest.mark.parametrize("key", ["", "x" * 256])
def test_key_length_is_checked(conn, schema, key):
    with pytest.raises(ValueError):
        pgbaton.claim(conn, key, {}, schema=schema)


def test_prune_deletes_old_keys(conn, schema):
    for key in ("old", "new"):
        pgbaton.idempotent(conn, key, {}, lambda c: 1, schema=schema)
    conn.execute(
        f"UPDATE {schema}.idempotency_keys SET created_at = now() - interval '2 days'"
        " WHERE key = 'old'"
    )
    conn.commit()
    assert idempotency.prune(conn, timedelta(days=1), schema=schema, batch_size=1) == 1
    assert scalar(conn, f"SELECT array_agg(key) FROM {schema}.idempotency_keys") == ["new"]


async def test_async_replay(aconn, schema):
    async def work(c):
        await c.execute(f"INSERT INTO {schema}.work (note) VALUES ('a')")
        return {"ok": True}

    assert await pgbaton.aidempotent(aconn, "k", {}, work, schema=schema) == ({"ok": True}, False)
    assert await pgbaton.aidempotent(aconn, "k", {}, work, schema=schema) == ({"ok": True}, True)
    assert await idempotency.aprune(aconn, timedelta(0), schema=schema) == 1


async def test_concurrent_duplicates_execute_exactly_once(schema):
    """25 identical requests at once: exactly one does the work, all get its response."""

    async def request(i):
        async with await psycopg.AsyncConnection.connect(DSN) as c:

            async def work(c):
                await c.execute(f"INSERT INTO {schema}.work (note) VALUES (%s)", (str(i),))
                await asyncio.sleep(0.2)  # hold the claim while the others arrive
                return {"done_by": i}

            return await pgbaton.aidempotent(c, "same", {"amount": 5}, work, schema=schema)

    results = await asyncio.gather(*(request(i) for i in range(25)))
    assert scalar(DSN, f"SELECT count(*) FROM {schema}.work") == 1
    assert len({r["done_by"] for r, _ in results}) == 1
    assert sum(not replayed for _, replayed in results) == 1


async def test_a_duplicate_takes_over_when_the_first_attempt_rolls_back(schema):
    started = asyncio.Event()

    async def first():
        async with await psycopg.AsyncConnection.connect(DSN) as c:

            async def work(c):
                started.set()
                await asyncio.sleep(0.2)
                raise RuntimeError("boom")

            with pytest.raises(RuntimeError):
                await pgbaton.aidempotent(c, "k", {}, work, schema=schema)

    async def second():
        await started.wait()
        async with await psycopg.AsyncConnection.connect(DSN) as c:

            async def work(c):
                return "second"

            return await pgbaton.aidempotent(c, "k", {}, work, schema=schema)

    _, result = await asyncio.gather(first(), second())
    assert result == ("second", False)
