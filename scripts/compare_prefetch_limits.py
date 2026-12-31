"""Compare how fast one worker finishes 200 events with different prefetch limits."""

import asyncio
import os
import time

import aio_pika
from aio_pika.abc import AbstractIncomingMessage

EVENTS = 200
REPLY_TIME = 0.1  # seconds the pretend receiver takes


async def measure(prefetch: int) -> float:
    """Return how many seconds one worker needs to finish all the events."""
    done = 0
    finished = asyncio.Event()

    async def handle(message: AbstractIncomingMessage) -> None:
        nonlocal done
        await asyncio.sleep(REPLY_TIME)
        await message.ack()
        done += 1
        if done == EVENTS:
            finished.set()

    connection = await aio_pika.connect(os.environ["RABBITMQ_URL"])
    async with connection:
        channel = await connection.channel()
        await channel.set_qos(prefetch_count=prefetch)
        queue = await channel.declare_queue(exclusive=True)
        for _ in range(EVENTS):
            message = aio_pika.Message(b"{}")
            await channel.default_exchange.publish(message, queue.name)

        start = time.perf_counter()
        await queue.consume(handle)
        await finished.wait()
        return time.perf_counter() - start


async def main() -> None:
    """Measure each prefetch limit and print the results."""
    for prefetch in (1, 5, 20):
        seconds = await measure(prefetch)
        print(f"prefetch {prefetch}: {seconds:.1f} s, {EVENTS / seconds:.0f} events/s")


if __name__ == "__main__":
    asyncio.run(main())
