"""The API: accepts events over HTTP and puts them on the queue."""

import asyncio
import os
import uuid
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from http import HTTPStatus
from typing import Any

import aio_pika
from aio_pika.exceptions import AMQPError, ChannelInvalidStateError
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from webhook_relay.broker import QUEUE_NAME, declare_queues

PUBLISH_TIMEOUT = 5  # seconds


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None]:
    """Keep one RabbitMQ channel open for as long as the API runs.

    Preconditions:
        - RABBITMQ_URL is set in the environment
    """
    connection = await aio_pika.connect_robust(os.environ["RABBITMQ_URL"])
    async with connection:
        channel = await connection.channel()
        await declare_queues(channel)
        app.state.channel = channel
        yield


class Event(BaseModel):
    type: str
    data: dict[str, Any]


app = FastAPI(lifespan=lifespan)


@app.post(
    "/events",
    status_code=HTTPStatus.ACCEPTED,
    responses={HTTPStatus.SERVICE_UNAVAILABLE: {}},
)
async def accept_event(event: Event) -> dict[str, uuid.UUID]:
    """Accept an event for delivery and return its ID.

    A 202 means the event is safely queued, not that it has been delivered.
    The receiver gets the same ID in the `webhook-id` header.

    A 503 means RabbitMQ didn't confirm the event in time. It may still have
    the event, so sending it again can deliver it twice, with different IDs.
    """
    event_id = uuid.uuid4()
    message = aio_pika.Message(
        body=event.model_dump_json().encode(),
        message_id=str(event_id),
        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
    )
    try:
        async with asyncio.timeout(PUBLISH_TIMEOUT):
            await app.state.channel.default_exchange.publish(
                message, routing_key=QUEUE_NAME
            )
    except (AMQPError, ChannelInvalidStateError, TimeoutError) as exc:
        raise HTTPException(
            status_code=HTTPStatus.SERVICE_UNAVAILABLE,
            detail="Could not accept the event right now. Please try again later.",
        ) from exc
    return {"id": event_id}
