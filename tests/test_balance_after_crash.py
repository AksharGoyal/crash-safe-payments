import asyncio
import threading
import time

import httpx
import pytest
import uvicorn

from webhook_relay.receiver import app

PAYMENT = b'{"type": "payment.received", "data": {"customer": "Asha", "cents": 100}}'


@pytest.fixture
def receiver_url(received, tmp_path, monkeypatch):
    """Run the payments receiver, replying 0.1 seconds after each save."""
    monkeypatch.setenv("LEDGER_PATH", str(tmp_path / "ledger.db"))
    monkeypatch.setenv("WEBHOOK_SECRET", "whsec_" + "a" * 32)

    async def slow_app(scope, receive, send):
        async def reply_late(message):
            event_id = dict(scope.get("headers", [])).get(b"webhook-id")
            if message["type"] == "http.response.start" and event_id:
                received.put(event_id.decode())
                await asyncio.sleep(0.1)
            await send(message)

        await app(scope, receive, reply_late)

    server = uvicorn.Server(uvicorn.Config(slow_app, port=0, log_level="warning"))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    while not server.started:
        time.sleep(0.01)
    port = server.servers[0].sockets[0].getsockname()[1]
    yield f"http://127.0.0.1:{port}/webhook"
    server.should_exit = True
    thread.join()


def test_balance_is_exact_after_a_crash(publish, start_worker, received, receiver_url):
    """200 payments of $1 make $200, even if a worker is killed partway."""
    sent = [f"evt-{n}" for n in range(200)]
    for event_id in sent:
        publish(event_id, PAYMENT)

    worker = start_worker()
    arrived = [received.get(timeout=10) for _ in range(100)]
    worker.kill()
    worker.wait()

    worker = start_worker()
    while set(arrived) != set(sent):
        arrived.append(received.get(timeout=10))
    worker.terminate()
    worker.wait()

    assert len(arrived) > len(sent)
    reply = httpx.get(receiver_url.replace("webhook", "balances/Asha"))
    assert reply.json() == {"cents": 20_000}
