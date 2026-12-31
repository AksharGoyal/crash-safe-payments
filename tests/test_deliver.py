import asyncio
import time

import httpx

from webhook_relay.outcome import Outcome
from webhook_relay.signing import is_valid
from webhook_relay.worker import deliver

SECRET = "whsec_" + "a" * 32


def deliver_to(receiver) -> Outcome:
    """Run deliver() against a fake receiver."""

    async def run() -> Outcome:
        async with httpx.AsyncClient(transport=httpx.MockTransport(receiver)) as client:
            return await deliver(
                client, "http://receiver.test/webhook", SECRET, "evt-1", b"{}"
            )

    return asyncio.run(run())


def test_deliver_succeeds_when_receiver_accepts():
    def receiver(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200)

    assert deliver_to(receiver) is Outcome.DELIVERED


def test_deliver_gives_up_when_receiver_refuses():
    def receiver(request: httpx.Request) -> httpx.Response:
        return httpx.Response(422)

    assert deliver_to(receiver) is Outcome.GIVE_UP


def test_deliver_retries_when_receiver_is_unavailable():
    def receiver(request: httpx.Request) -> httpx.Response:
        return httpx.Response(503)

    assert deliver_to(receiver) is Outcome.RETRY


def test_deliver_retries_when_receiver_is_down():
    def receiver(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("receiver is down")

    assert deliver_to(receiver) is Outcome.RETRY


def test_deliver_sends_event_id_and_body():
    requests = []

    def receiver(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200)

    deliver_to(receiver)

    assert requests[0].headers["webhook-id"] == "evt-1"
    assert requests[0].content == b"{}"


def test_deliver_signs_the_event():
    requests = []

    def receiver(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200)

    deliver_to(receiver)

    headers = requests[0].headers
    timestamp = int(headers["webhook-timestamp"])
    signature = headers["webhook-signature"]
    assert is_valid(
        SECRET,
        headers["webhook-id"],
        timestamp,
        requests[0].content,
        signature,
        now=time.time(),
    )
