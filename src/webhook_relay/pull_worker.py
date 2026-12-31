"""A worker that keeps asking for events, for the demo to compare with worker.py."""

import asyncio
import os

import aio_pika
import httpx

from webhook_relay.worker import handle

PULL_QUEUE = "demo.pull"
POLL_INTERVAL = 1  # seconds


async def main() -> None:
    """Ask for one event at a time, and sleep for a second when there is none.

    Print a dot for each request that finds no event, so the demo can count them.

    Preconditions:
        - the queue exists
        - RABBITMQ_URL, RECEIVER_URL and WEBHOOK_SECRET are set in the
          environment
    """
    receiver_url = os.environ["RECEIVER_URL"]
    secret = os.environ["WEBHOOK_SECRET"]
    connection = await aio_pika.connect_robust(os.environ["RABBITMQ_URL"])
    async with connection, httpx.AsyncClient(timeout=10) as client:
        channel = await connection.channel()
        queue = await channel.get_queue(PULL_QUEUE)
        while True:
            message = await queue.get(fail=False)
            if message is None:
                print(".", end="", flush=True)
                await asyncio.sleep(POLL_INTERVAL)
            else:
                await handle(channel, client, receiver_url, secret, message)


if __name__ == "__main__":
    asyncio.run(main())
