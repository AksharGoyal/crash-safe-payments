"""The worker: delivers events from the queue and retries the ones that fail."""

import asyncio
import logging
import os
import signal
import time
from functools import partial

import aio_pika
import httpx
from aio_pika.abc import AbstractChannel, AbstractIncomingMessage

from webhook_relay.broker import (
    DEAD_LETTER_QUEUE,
    declare_queues,
    retry_delay,
    wait_queue_name,
)
from webhook_relay.outcome import Outcome, classify
from webhook_relay.signing import sign

logger = logging.getLogger(__name__)
in_flight: set[asyncio.Task] = set()


async def deliver(
    client: httpx.AsyncClient, url: str, secret: str, event_id: str, body: bytes
) -> Outcome:
    """Return what to do with an event after trying to deliver it.

    A timeout or a failed connection means RETRY, since there is no reply.

    Preconditions:
        - client is open
        - url is a full HTTP address
    """
    timestamp = int(time.time())
    try:
        response = await client.post(
            url,
            content=body,
            headers={
                "content-type": "application/json",
                "webhook-id": event_id,
                "webhook-timestamp": str(timestamp),
                "webhook-signature": sign(secret, event_id, timestamp, body),
            },
        )
    except httpx.RequestError as exc:
        logger.warning("failed %s %r", event_id, exc)
        return Outcome.RETRY
    outcome = classify(response.status_code)
    if outcome is Outcome.DELIVERED:
        logger.info("delivered %s %s", event_id, response.status_code)
    else:
        logger.warning("refused %s %s", event_id, response.status_code)
    return outcome


async def move(
    channel: AbstractChannel,
    message: AbstractIncomingMessage,
    queue_name: str,
    attempt: int,
) -> None:
    """Put a copy of message in another queue, then ack the original.

    Preconditions:
        - message has not been acked or rejected yet
        - the queue exists
    """
    copy = aio_pika.Message(
        message.body,
        message_id=message.message_id,
        headers={"attempt": attempt},
        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
    )
    await channel.default_exchange.publish(copy, queue_name)
    await message.ack()


async def handle(
    channel: AbstractChannel,
    client: httpx.AsyncClient,
    url: str,
    secret: str,
    message: AbstractIncomingMessage,
) -> None:
    """Deliver one message, then ack it, schedule a retry or give up on it.

    A message with no ID is dropped without being sent.

    Preconditions:
        - message has not been acked or rejected yet
    """
    task = asyncio.current_task()
    assert task is not None
    in_flight.add(task)
    task.add_done_callback(in_flight.discard)
    if message.message_id is None:
        logger.warning("rejected: message has no ID")
        await message.reject(requeue=False)
        return
    attempt = message.headers.get("attempt", 1)
    assert isinstance(attempt, int)
    outcome = await deliver(client, url, secret, message.message_id, message.body)
    delay = retry_delay(attempt)
    if outcome is Outcome.DELIVERED:
        await message.ack()
    elif outcome is Outcome.RETRY and delay is not None:
        logger.info("retrying %s in %s s", message.message_id, delay)
        await move(channel, message, wait_queue_name(delay), attempt + 1)
    else:
        logger.error("gave up on %s after attempt %s", message.message_id, attempt)
        await move(channel, message, DEAD_LETTER_QUEUE, attempt)


async def main() -> None:
    """Deliver events from the queue until told to stop.

    On SIGTERM or Ctrl+C, take no new events and give the ones already
    started up to 15 seconds to finish.

    Preconditions:
        - RABBITMQ_URL, RECEIVER_URL and WEBHOOK_SECRET are set in the
          environment
    """
    receiver_url = os.environ["RECEIVER_URL"]
    secret = os.environ["WEBHOOK_SECRET"]
    connection = await aio_pika.connect_robust(os.environ["RABBITMQ_URL"])
    async with connection, httpx.AsyncClient(timeout=10) as client:
        channel = await connection.channel()
        await channel.set_qos(prefetch_count=int(os.environ.get("PREFETCH", "5")))
        queue = await declare_queues(channel)

        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, stop.set)

        tag = await queue.consume(
            partial(handle, channel, client, receiver_url, secret)
        )
        await stop.wait()
        logger.info("Stopping...")
        await queue.cancel(tag)
        if in_flight:
            await asyncio.wait(in_flight, timeout=15)


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    asyncio.run(main())
