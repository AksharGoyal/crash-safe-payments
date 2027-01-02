import asyncio
from http import HTTPStatus
from unittest.mock import AsyncMock

import aio_pika
import pytest
from aio_pika.abc import AbstractIncomingMessage
from aio_pika.exceptions import AMQPError
from fastapi.testclient import TestClient

from webhook_relay import main
from webhook_relay.broker import QUEUE_NAME

EVENT = {"type": "payment.received", "data": {"customer": "Asha", "cents": 1000}}


@pytest.fixture
def channel(monkeypatch: pytest.MonkeyPatch) -> AsyncMock:
    """Give the API a fake RabbitMQ channel."""
    channel = AsyncMock()
    monkeypatch.setattr(main.app.state, "channel", channel, raising=False)
    return channel


def take_event(rabbitmq_url: str) -> AbstractIncomingMessage:
    """Take one event from the queue."""

    async def take() -> AbstractIncomingMessage:
        async with await aio_pika.connect(rabbitmq_url) as connection:
            queue = await (await connection.channel()).get_queue(QUEUE_NAME)
            return await queue.get(no_ack=True)

    return asyncio.run(take())


def test_accepted_event_is_on_the_queue(rabbitmq_url, monkeypatch):
    """The event is there when the reply arrives, and would survive a restart."""
    monkeypatch.setenv("RABBITMQ_URL", rabbitmq_url)
    with TestClient(main.app) as client:
        reply = client.post("/events", json=EVENT)

    message = take_event(rabbitmq_url)
    assert reply.status_code == HTTPStatus.ACCEPTED
    assert reply.json() == {"id": message.message_id}
    assert main.Event.model_validate_json(message.body).model_dump() == EVENT
    assert message.delivery_mode == aio_pika.DeliveryMode.PERSISTENT


def test_malformed_event_is_refused(channel):
    reply = TestClient(main.app).post("/events", json={"type": "payment.received"})

    assert reply.status_code == HTTPStatus.UNPROCESSABLE_CONTENT
    channel.default_exchange.publish.assert_not_awaited()


def test_event_is_refused_when_rabbitmq_fails(channel):
    channel.default_exchange.publish.side_effect = AMQPError

    reply = TestClient(main.app).post("/events", json=EVENT)

    assert reply.status_code == HTTPStatus.SERVICE_UNAVAILABLE


def test_event_is_refused_when_rabbitmq_never_answers(channel, monkeypatch):
    async def never_answer(*args, **kwargs):
        await asyncio.Event().wait()

    channel.default_exchange.publish.side_effect = never_answer
    monkeypatch.setattr(main, "PUBLISH_TIMEOUT", 0.1)

    reply = TestClient(main.app).post("/events", json=EVENT)

    assert reply.status_code == HTTPStatus.SERVICE_UNAVAILABLE
