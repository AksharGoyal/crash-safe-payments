import os
import uuid
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any

import aio_pika
from fastapi import FastAPI
from pydantic import BaseModel

QUEUE_NAME = "events"


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None]:
    connection = await aio_pika.connect_robust(os.environ["RABBITMQ_URL"])
    async with connection:
        channel = await connection.channel()
        await channel.declare_queue(QUEUE_NAME, durable=True)
        app.state.channel = channel
        yield


class Event(BaseModel):
    type: str
    data: dict[str, Any]


app = FastAPI(lifespan=lifespan)


@app.post("/events", status_code=202)
async def accept_event(event: Event) -> dict[str, uuid.UUID]:
    event_id = uuid.uuid4()
    message = aio_pika.Message(
        body=event.model_dump_json().encode(),
        message_id=event_id,
        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
    )
    await app.state.channel.default_exchange.publish(message, routing_key=QUEUE_NAME)
    return {"id": event_id}
