"""pgbaton in one file: an idempotent request that writes an outbox message, a dispatcher
that delivers it, and a scheduled job with a health report.

    export DATABASE_URL=postgresql://postgres:postgres@localhost/postgres
    python examples/quickstart.py

It creates a `pgbaton` schema and an `orders` table in that database, and finishes in a
few seconds.
"""

import asyncio
import os
import uuid

from psycopg import AsyncConnection
from psycopg_pool import AsyncConnectionPool

import pgbaton
from pgbaton import Dispatcher, Message, Scheduler, every, jobs

DSN = os.environ.get("DATABASE_URL", "postgresql://postgres:postgres@localhost/postgres")


async def place_order(conn: AsyncConnection, key: str, item: str) -> tuple[dict, bool]:
    """Insert an order and its "order.placed" message, once per idempotency key."""

    async def work(conn: AsyncConnection) -> dict:
        cur = await conn.execute(
            "INSERT INTO orders (item) VALUES (%s) RETURNING id, item", (item,)
        )
        order_id, item_name = await cur.fetchone()
        # Same transaction as the INSERT: the message exists if and only if the order does.
        await pgbaton.aemit(conn, "order.placed", {"order_id": order_id, "item": item_name})
        return {"order_id": order_id, "item": item_name}

    return await pgbaton.aidempotent(conn, key, {"op": "place_order", "item": item}, work)


async def main() -> None:
    async with AsyncConnectionPool(DSN, min_size=1, max_size=5) as pool:
        async with pool.connection() as conn:
            await pgbaton.ainstall(conn)
            await conn.execute(
                "CREATE TABLE IF NOT EXISTS orders (id serial PRIMARY KEY, item text NOT NULL)"
            )

        # 1. Idempotency: the same request twice does the work once.
        key = str(uuid.uuid4())
        async with pool.connection() as conn:
            first, replayed = await place_order(conn, key, "coffee")
            print(f"first request:  {first}  replayed={replayed}")
            again, replayed = await place_order(conn, key, "coffee")
            print(f"same key again: {again}  replayed={replayed}")

        # 2. Outbox: a dispatcher delivers the message the order wrote.
        dispatcher = Dispatcher(pool)

        @dispatcher.handler()
        async def deliver(message: Message) -> None:
            # Send it anywhere: an HTTP endpoint, Kafka, email. Raise to retry later.
            print(f"delivered message {message.id}: {message.topic} {message.payload}")

        while await dispatcher.dispatch_once():
            pass

        # 3. Jobs: a new job is due straight away, so one check runs it.
        scheduler = Scheduler(pool)

        @scheduler.job(every(hours=1))
        async def count_orders(conn: AsyncConnection) -> dict:
            cur = await conn.execute("SELECT count(*) FROM orders")
            return {"orders": (await cur.fetchone())[0]}

        await scheduler.register()
        for task in await scheduler.tick():
            run = await task
            print(f"job {run.job}: {run.status} {run.result}")

        async with pool.connection() as conn:
            for job in await jobs.ahealth(conn):
                print(
                    f"health {job.name}: next run {job.next_run_at:%H:%M}, problems={job.problems}"
                )

        # In a real worker you'd run both until shutdown instead:
        #     await asyncio.gather(dispatcher.run(), scheduler.run())


if __name__ == "__main__":
    asyncio.run(main())
