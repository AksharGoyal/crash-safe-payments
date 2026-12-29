import asyncio

import httpx

from webhook_relay.worker import deliver


def deliver_to(receiver) -> bool:
    """Run deliver() against a fake receiver."""

    async def run() -> bool:
        async with httpx.AsyncClient(transport=httpx.MockTransport(receiver)) as client:
            return await deliver(client, "http://receiver.test/webhook", "evt-1", b"{}")

    return asyncio.run(run())


def test_deliver_returns_true_when_receiver_accepts():
    def receiver(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200)

    assert deliver_to(receiver) is True


def test_deliver_returns_false_when_receiver_refuses():
    def receiver(request: httpx.Request) -> httpx.Response:
        return httpx.Response(422)

    assert deliver_to(receiver) is False


def test_deliver_returns_false_when_receiver_is_down():
    def receiver(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("receiver is down")

    assert deliver_to(receiver) is False


def test_deliver_sends_event_id_and_body():
    requests = []

    def receiver(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200)

    deliver_to(receiver)

    assert requests[0].headers["webhook-id"] == "evt-1"
    assert requests[0].content == b"{}"
