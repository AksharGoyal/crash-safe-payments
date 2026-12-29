import asyncio
import os
import signal

import aio_pika
import httpx
from aio_pika.abc import AbstractIncomingMessage

from webhook_relay.broker import QUEUE_NAME

in_flight: set[asyncio.Task] = set()


async def deliver(event_id: str, body: bytes) -> bool:
    """Send one event to the receiver; return whether it was accepted."""
    async with httpx.AsyncClient(timeout=10) as client:
        try:
            response = await client.post(
                os.environ["RECEIVER_URL"],
                content=body,
                headers={"webhook-id": event_id, "content-type": "application/json"},
            )
            response.raise_for_status()
        except httpx.HTTPError as exc:
            print("failed", event_id, repr(exc))
            return False
        else:
            print("delivered", event_id, response.status_code)
            return True


async def handle(message: AbstractIncomingMessage) -> None:
    task = asyncio.current_task()
    in_flight.add(task)
    task.add_done_callback(in_flight.discard)
    if await deliver(message.message_id, message.body):
        await message.ack()
    else:
        await message.reject(requeue=False)


async def main() -> None:
    connection = await aio_pika.connect_robust(os.environ["RABBITMQ_URL"])
    async with connection:
        channel = await connection.channel()
        await channel.set_qos(prefetch_count=5)
        queue = await channel.declare_queue(QUEUE_NAME, durable=True)

        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, stop.set)

        tag = await queue.consume(handle)
        await stop.wait()
        print("stopping")
        await queue.cancel(tag)
        if in_flight:
            await asyncio.wait(in_flight, timeout=15)


if __name__ == "__main__":
    asyncio.run(main())
