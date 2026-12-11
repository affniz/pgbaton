"""The examples run against the test database. They use the default `pgbaton` schema and an
`orders` table, so each test starts and ends by dropping both."""

import asyncio
import importlib.util
import os
import subprocess
import sys
import uuid
from pathlib import Path

import httpx
import psycopg
import pytest

from .conftest import DSN

EXAMPLES = Path(__file__).parent.parent / "examples"


def _reset() -> None:
    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute("DROP SCHEMA IF EXISTS pgbaton CASCADE")
        conn.execute("DROP TABLE IF EXISTS orders")


@pytest.fixture
def clean_db():
    _reset()
    yield
    _reset()


def test_quickstart(clean_db):
    result = subprocess.run(
        [sys.executable, str(EXAMPLES / "quickstart.py")],
        env={**os.environ, "DATABASE_URL": DSN},
        capture_output=True,
        text=True,
        timeout=60,
        check=True,
    )
    lines = result.stdout.splitlines()
    assert lines[0].startswith("first request:") and lines[0].endswith("replayed=False")
    assert lines[1].startswith("same key again:") and lines[1].endswith("replayed=True")

    # the replay is the same response, printed the same way
    def response(line):
        return line.split(":", 1)[1].rsplit("replayed", 1)[0].strip()

    assert response(lines[0]) == response(lines[1])
    assert lines[2].startswith("delivered message 1: order.placed")
    assert lines[3] == "job count_orders: succeeded {'orders': 1}"
    assert lines[4].endswith("problems=[]")


@pytest.fixture
def fastapi_app(clean_db, monkeypatch):
    monkeypatch.setenv("DATABASE_URL", DSN)
    monkeypatch.delenv("WEBHOOK_URL", raising=False)
    spec = importlib.util.spec_from_file_location("fastapi_example", EXAMPLES / "fastapi_app.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.app


async def eventually(check, timeout=10.0):
    deadline = asyncio.get_running_loop().time() + timeout
    while True:
        result = await check()
        if result or asyncio.get_running_loop().time() > deadline:
            return result
        await asyncio.sleep(0.1)


async def test_fastapi_app(fastapi_app):
    app = fastapi_app
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as client,
    ):
        body = {"item": "coffee", "quantity": 2}
        assert (await client.post("/orders", json=body)).status_code == 400

        key = {"Idempotency-Key": str(uuid.uuid4())}
        first = await client.post("/orders", json=body, headers=key)
        assert first.status_code == 201
        assert "Idempotent-Replayed" not in first.headers
        again = await client.post("/orders", json=body, headers=key)
        assert again.status_code == 201
        assert again.headers["Idempotent-Replayed"] == "true"
        assert again.content == first.content  # byte for byte

        other = await client.post("/orders", json={**body, "quantity": 3}, headers=key)
        assert other.status_code == 422

        order = first.json()
        fetched = await client.get(f"/orders/{order['id']}")
        assert fetched.json()["item"] == "coffee"
        assert (await client.get("/orders/999")).status_code == 404

        # one order, one message, delivered by the dispatcher running in the app
        async def delivered():
            with psycopg.connect(DSN) as conn:
                return conn.execute("SELECT array_agg(status) FROM pgbaton.outbox").fetchone()[
                    0
                ] == ["delivered"]

        assert await eventually(delivered)
        assert (await client.get("/ops/outbox")).json() == []

        # the scheduler ran both jobs on startup
        async def jobs_ran():
            report = (await client.get("/ops/jobs")).json()
            return report if all(j["last_status"] for j in report) else None

        report = {j["name"]: j for j in await eventually(jobs_ran)}
        assert report["cancel_stale_orders"]["last_status"] == "skipped"
        assert report["pgbaton_maintenance"]["last_status"] == "succeeded"
        assert all(j["problems"] == [] for j in report.values())

        assert (await client.post("/ops/jobs/cancel_stale_orders/run")).status_code == 202
        assert (await client.post("/ops/jobs/nope/run")).status_code == 404
