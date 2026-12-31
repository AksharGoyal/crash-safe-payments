import threading
import time

import httpx
import pytest
import uvicorn

from webhook_relay import demo


@pytest.fixture
def client(rabbitmq_url, monkeypatch):
    """Run the demo app, allowing 200 payments a day, and return a client for it."""
    monkeypatch.setenv("RABBITMQ_URL", rabbitmq_url)
    monkeypatch.setenv("LEDGER_PATH", ":memory:")
    monkeypatch.setenv("WEBHOOK_SECRET", "whsec_" + "a" * 32)
    monkeypatch.setattr(demo, "PAYMENTS_PER_DAY", 200)

    server = uvicorn.Server(uvicorn.Config(demo.app, port=0, log_level="warning"))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    while not server.started:
        assert thread.is_alive(), "The demo app did not start."
        time.sleep(0.01)
    port = server.servers[0].sockets[0].getsockname()[1]
    with httpx.Client(base_url=f"http://127.0.0.1:{port}", timeout=10) as client:
        yield client
    server.should_exit = True
    thread.join()


def wait_until_saved(client: httpx.Client, cents: int) -> None:
    deadline = time.monotonic() + 45
    while client.get("/status").json()["cents"] < cents:
        assert time.monotonic() < deadline, "The payments took too long."
        time.sleep(0.1)


def test_run_with_a_crash(client):
    """A crash causes repeats but no wrong balance, and both limits hold."""
    assert client.post("/runs?prefetch=21").status_code == 422
    assert client.post("/runs?count=1001").status_code == 422
    assert client.post("/runs?prefetch=20").status_code == 202
    assert client.post("/runs").status_code == 409

    wait_until_saved(client, 5_000)
    assert client.post("/crash").json() == {"exit_code": -9}
    wait_until_saved(client, 20_000)

    status = client.get("/status").json()
    assert status["cents"] == 20_000
    assert status["waiting"] == 0
    assert 0 < status["repeats"] <= 20

    assert client.post("/runs").status_code == 429
    assert client.get("/status").json()["waiting"] == 0


def test_run_with_the_ledger_offline(client):
    """Refused payments are retried, and a broken one doesn't stop the rest."""
    assert client.post("/offline").status_code == 409
    assert client.post("/runs?prefetch=10&broken=true").status_code == 202
    wait_until_saved(client, 5_000)
    assert client.post("/offline").status_code == 200
    assert client.post("/offline").status_code == 409
    time.sleep(1)
    status = client.get("/status").json()
    assert status["retrying"] > 0
    assert not status["ledger_online"]

    wait_until_saved(client, 20_000)
    status = client.get("/status").json()
    assert status["cents"] == 20_000
    assert status["retrying"] == 0
    assert status["failed"] == 1


def test_pull_makes_payments_wait_longer_than_push(client):
    """Pulling once a second is slower than push, and often finds nothing."""
    results = []
    for pull in ("true", "false"):
        assert client.post(f"/comparisons?pull={pull}").status_code == 202
        assert client.post("/comparisons").status_code == 409
        wait_until_saved(client, 4_000 * (len(results) + 1))
        results.append(client.get("/status").json())
    pulled, pushed = results
    assert pulled["empty_asks"] > 0
    assert pushed["empty_asks"] == 0
    assert pushed["typical_wait_ms"] < 100 < pulled["typical_wait_ms"]
    assert pushed["cents"] == 8_000
    assert pushed["repeats"] == 0


def test_unsigned_request_is_not_counted(client):
    """A request without a valid signature doesn't show up as a repeat."""
    headers = {"webhook-id": "a", "webhook-timestamp": "1", "webhook-signature": "v1,x"}
    reply = client.post("/webhook", headers=headers, content=b"{}")
    assert reply.status_code == 401
    assert client.get("/status").json()["repeats"] == 0


def test_only_the_portfolio_can_read_replies(client):
    """Browsers let the portfolio page read a reply, but no other site."""
    allowed = "access-control-allow-origin"
    reply = client.get("/status", headers={"origin": demo.WEB_ORIGIN})
    assert reply.headers[allowed] == demo.WEB_ORIGIN
    reply = client.get("/status", headers={"origin": "https://example.com"})
    assert allowed not in reply.headers
