"""Compare how long events wait with polling and with push."""

import asyncio
import os
import random
import statistics
import time
from collections.abc import Awaitable, Callable, Coroutine
from typing import Any

import aio_pika
from aio_pika.abc import AbstractIncomingMessage, AbstractQueue

EVENTS = 200
POLL_INTERVAL = 1  # seconds

Handler = Callable[[AbstractIncomingMessage], Awaitable[None]]
Worker = Callable[[AbstractQueue, Handler], Coroutine[Any, Any, None]]


async def poll(queue: AbstractQueue, handler: Handler) -> None:
    """Ask for one event at a time, and sleep when there is none."""
    while True:
        message = await queue.get(fail=False)
        if message is None:
            await asyncio.sleep(POLL_INTERVAL)
        else:
            await handler(message)


async def push(queue: AbstractQueue, handler: Handler) -> None:
    """Let RabbitMQ send each event as soon as it arrives."""
    await queue.consume(handler)


async def measure(worker: Worker) -> list[float]:
    """Return how long each event waited, in milliseconds."""
    waits: list[float] = []

    async def record(message: AbstractIncomingMessage) -> None:
        waits.append((time.perf_counter() - float(message.body)) * 1000)
        await message.ack()

    connection = await aio_pika.connect(os.environ["RABBITMQ_URL"])
    async with connection:
        channel = await connection.channel()
        queue = await channel.declare_queue(exclusive=True)
        task = asyncio.create_task(worker(queue, record))
        for _ in range(EVENTS):
            await asyncio.sleep(random.uniform(0, 0.25))
            message = aio_pika.Message(str(time.perf_counter()).encode())
            await channel.default_exchange.publish(message, queue.name)
        while len(waits) < EVENTS:
            if task.done():
                task.result()  # raises if the worker failed
            await asyncio.sleep(0.1)
        task.cancel()
    return waits


async def main() -> None:
    """Measure both workers and print the results."""
    for name, worker in (("polling", poll), ("push", push)):
        cuts = statistics.quantiles(await measure(worker), n=100)
        p50, p95, p99 = cuts[49], cuts[94], cuts[98]
        print(f"{name}: p50 {p50:.1f} ms, p95 {p95:.1f} ms, p99 {p99:.1f} ms")


if __name__ == "__main__":
    asyncio.run(main())
