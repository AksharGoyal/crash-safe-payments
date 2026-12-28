import asyncio
import os

import aio_pika
import httpx
from aio_pika.abc import AbstractIncomingMessage

from webhook_relay.broker import QUEUE_NAME


async def handle(message: AbstractIncomingMessage) -> None:
    async with httpx.AsyncClient(timeout=10) as client:
        try:
            response = await client.post(
                os.environ["RECEIVER_URL"],
                content=message.body,
                headers={"webhook-id": message.message_id, "content-type": "application/json"},
            )
            # the client block and the post, as now
            response.raise_for_status()
        except httpx.HTTPError as exc:
            print("failed", message.message_id, repr(exc))
            await message.reject(requeue=False)
        else:
            print("delivered", message.message_id, response.status_code)
            await message.ack()


async def main() -> None:
    connection = await aio_pika.connect_robust(os.environ["RABBITMQ_URL"])
    async with connection:
        channel = await connection.channel()
        await channel.set_qos(prefetch_count=5)
        queue = await channel.declare_queue(QUEUE_NAME, durable=True)
        await queue.consume(handle)
        await asyncio.Future()  # keep running until stopped


if __name__ == "__main__":
    asyncio.run(main())
