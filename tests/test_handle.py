import asyncio
from unittest.mock import AsyncMock

import httpx
import pytest

from webhook_relay.worker import handle, move

SECRET = "whsec_" + "a" * 32


def handle_reply(status: int, headers: dict) -> tuple[AsyncMock, AsyncMock]:
    """Run handle() on a fake event; return the fake channel and message."""
    channel = AsyncMock()
    message = AsyncMock(message_id="evt-1", body=b"{}", headers=headers)

    async def run() -> None:
        transport = httpx.MockTransport(lambda request: httpx.Response(status))
        async with httpx.AsyncClient(transport=transport) as client:
            await handle(
                channel, client, "http://receiver.test/webhook", SECRET, message
            )

    asyncio.run(run())
    return channel, message


def test_first_failure_waits_10_seconds():
    channel, message = handle_reply(503, headers={})

    copy, queue_name = channel.default_exchange.publish.call_args.args
    assert queue_name == "events.wait.10s"
    assert copy.headers["attempt"] == 2
    message.ack.assert_awaited_once()


def test_refused_event_goes_to_dead_letter_queue():
    channel, message = handle_reply(422, headers={})

    _, queue_name = channel.default_exchange.publish.call_args.args
    assert queue_name == "events.dead"
    message.ack.assert_awaited_once()


def test_last_failure_goes_to_dead_letter_queue():
    channel, message = handle_reply(503, headers={"attempt": 4})

    _, queue_name = channel.default_exchange.publish.call_args.args
    assert queue_name == "events.dead"
    message.ack.assert_awaited_once()


def test_accepted_event_is_only_acked():
    channel, message = handle_reply(200, headers={})

    channel.default_exchange.publish.assert_not_awaited()
    message.ack.assert_awaited_once()


def test_event_is_not_acked_if_its_copy_was_not_queued():
    """Acking first would lose the event when publishing the copy fails."""
    channel, message = AsyncMock(), AsyncMock(message_id="evt-1", body=b"{}")
    channel.default_exchange.publish.side_effect = ConnectionError

    with pytest.raises(ConnectionError):
        asyncio.run(move(channel, message, "events.wait.10s", attempt=2))

    message.ack.assert_not_awaited()
