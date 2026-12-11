"""A FastAPI service using all three parts of pgbaton.

    pip install "pgbaton[binary]" fastapi uvicorn httpx
    export DATABASE_URL=postgresql://postgres:postgres@localhost/postgres
    uvicorn examples.fastapi_app:app

Then:

    curl -X POST localhost:8000/orders -H 'Idempotency-Key: abc' \
         -H 'Content-Type: application/json' -d '{"item": "coffee", "quantity": 2}'

Send it again with the same key: you get the same order back with
`Idempotent-Replayed: true`, and no second order or second "order.placed" message. With
WEBHOOK_URL set, each message is POSTed there. Otherwise it's logged.

The dispatcher and scheduler run inside the web process here for simplicity. In
production you might run them in a separate worker process instead.
"""

import asyncio
import logging
import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Annotated

import httpx
from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import JSONResponse
from psycopg import AsyncConnection
from psycopg_pool import AsyncConnectionPool
from pydantic import BaseModel, Field

import pgbaton
from pgbaton import Dispatcher, Message, PermanentFailure, Scheduler, every, jobs, outbox

DSN = os.environ.get("DATABASE_URL", "postgresql://postgres:postgres@localhost/postgres")
WEBHOOK_URL = os.environ.get("WEBHOOK_URL")

# Show the example's and pgbaton's info lines (message deliveries, job runs).
logging.basicConfig(level=logging.INFO, format="%(levelname)s:     %(name)s: %(message)s")
log = logging.getLogger("orders")
pool = AsyncConnectionPool(DSN, min_size=2, max_size=10, open=False)


# ---------------------------------------------------------------------------------------
# Outbox: deliver "order.placed" messages
# ---------------------------------------------------------------------------------------
dispatcher = Dispatcher(pool, timeout=10)


@dispatcher.handler()
async def deliver(message: Message) -> None:
    if WEBHOOK_URL is None:
        log.info("order event %s: %s %s", message.id, message.topic, message.payload)
        return
    async with httpx.AsyncClient() as client:
        response = await client.post(
            WEBHOOK_URL,
            json={"id": message.id, "type": message.topic, "data": message.payload},
            # Delivery is at least once: the receiver dedupes on this.
            headers={"Webhook-Id": str(message.id)},
            timeout=5,
        )
    if response.status_code == 410:
        raise PermanentFailure("the receiver is gone")
    response.raise_for_status()  # anything else that fails is retried later


# ---------------------------------------------------------------------------------------
# Jobs
# ---------------------------------------------------------------------------------------
scheduler = Scheduler(pool)


@scheduler.job(every(minutes=10))
async def cancel_stale_orders(conn: AsyncConnection) -> pgbaton.Outcome | dict:
    cur = await conn.execute(
        "UPDATE orders SET status = 'cancelled'"
        " WHERE status = 'placed' AND created_at < now() - interval '1 day'"
    )
    if cur.rowcount == 0:
        return pgbaton.Outcome.skipped("no stale orders")
    return {"cancelled": cur.rowcount}


scheduler.add("pgbaton_maintenance", jobs.maintenance(), every(hours=1))


# ---------------------------------------------------------------------------------------
# App
# ---------------------------------------------------------------------------------------
@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    await pool.open()
    async with pool.connection() as conn:
        await pgbaton.ainstall(conn)
        await conn.execute(
            """
            CREATE TABLE IF NOT EXISTS orders (
                id         serial      PRIMARY KEY,
                item       text        NOT NULL,
                quantity   integer     NOT NULL CHECK (quantity > 0),
                status     text        NOT NULL DEFAULT 'placed',
                created_at timestamptz NOT NULL DEFAULT now()
            )
            """
        )
    workers = [asyncio.create_task(dispatcher.run()), asyncio.create_task(scheduler.run())]
    try:
        yield
    finally:
        dispatcher.stop()
        scheduler.stop()
        await asyncio.gather(*workers)
        await pool.close()


app = FastAPI(title="Orders (pgbaton example)", lifespan=lifespan)


class OrderIn(BaseModel):
    item: str = Field(min_length=1, max_length=200)
    quantity: int = Field(gt=0)


@app.post("/orders", status_code=201)
async def place_order(
    body: OrderIn, idempotency_key: Annotated[str | None, Header()] = None
) -> JSONResponse:
    if not idempotency_key:
        raise HTTPException(400, "send an Idempotency-Key header (e.g. a UUID)")

    async def work(conn: AsyncConnection) -> dict:
        cur = await conn.execute(
            "INSERT INTO orders (item, quantity) VALUES (%s, %s)"
            " RETURNING id, item, quantity, status, created_at",
            (body.item, body.quantity),
        )
        row = await cur.fetchone()
        order = dict(zip(("id", "item", "quantity", "status", "created_at"), row, strict=True))
        # In the same transaction: the message commits if and only if the order does.
        await pgbaton.aemit(conn, "order.placed", order, key=str(order["id"]))
        return order

    try:
        async with pool.connection() as conn:
            order, replayed = await pgbaton.aidempotent(
                conn, idempotency_key, {"op": "place_order", **body.model_dump()}, work
            )
    except pgbaton.IdempotencyKeyReused as exc:
        raise HTTPException(422, "this Idempotency-Key was used for a different request") from exc
    return JSONResponse(
        order, status_code=201, headers={"Idempotent-Replayed": "true"} if replayed else {}
    )


@app.get("/orders/{order_id}")
async def get_order(order_id: int) -> dict:
    async with pool.connection() as conn:
        cur = await conn.execute(
            "SELECT id, item, quantity, status, created_at FROM orders WHERE id = %s",
            (order_id,),
        )
        row = await cur.fetchone()
    if row is None:
        raise HTTPException(404, "no such order")
    return dict(zip(("id", "item", "quantity", "status", "created_at"), row, strict=True))


# Operator endpoints. Put these behind your admin authentication in a real service.
@app.get("/ops/jobs")
async def job_health() -> list[dict]:
    async with pool.connection() as conn:
        report = await jobs.ahealth(conn)
    return [
        {
            "name": h.name,
            "schedule": h.schedule,
            "next_run_at": h.next_run_at,
            "running": h.running,
            "last_status": h.last_run.status if h.last_run else None,
            "last_success_at": h.last_success_at,
            "problems": h.problems,
        }
        for h in report
    ]


@app.post("/ops/jobs/{name}/run", status_code=202)
async def run_job_now(name: str) -> dict:
    async with pool.connection() as conn:
        if not await jobs.atrigger(conn, name):
            raise HTTPException(404, "no such job")
    return {"queued": name}


@app.get("/ops/outbox")
async def outbox_backlog() -> list[dict]:
    async with pool.connection() as conn:
        return await outbox.abacklog(conn)
