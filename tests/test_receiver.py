import time
from collections.abc import Iterator
from http import HTTPStatus
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from webhook_relay.receiver import app
from webhook_relay.signing import sign

SECRET = "whsec_" + "a" * 32
PAYMENT = b'{"type": "payment.received", "data": {"customer": "Asha", "cents": 1000}}'


@pytest.fixture
def client(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[TestClient]:
    """Run the receiver with an empty ledger."""
    monkeypatch.setenv("LEDGER_PATH", str(tmp_path / "ledger.db"))
    monkeypatch.setenv("WEBHOOK_SECRET", SECRET)
    with TestClient(app) as client:
        yield client


def signed_headers(body: bytes) -> dict[str, str]:
    """Return the headers the worker would send with this body."""
    timestamp = int(time.time())
    return {
        "content-type": "application/json",
        "webhook-id": "evt-1",
        "webhook-timestamp": str(timestamp),
        "webhook-signature": sign(SECRET, "evt-1", timestamp, body),
    }


def test_repeated_payment_counts_once(client: TestClient) -> None:
    first = client.post("/webhook", content=PAYMENT, headers=signed_headers(PAYMENT))
    second = client.post("/webhook", content=PAYMENT, headers=signed_headers(PAYMENT))

    assert first.json() == {"status": "saved"}
    assert second.status_code == 200
    assert second.json() == {"status": "repeat"}
    assert client.get("/balances/Asha").json() == {"cents": 1000}


def test_changed_payment_is_refused(client: TestClient) -> None:
    changed = PAYMENT.replace(b"1000", b"9000")

    response = client.post("/webhook", content=changed, headers=signed_headers(PAYMENT))

    assert response.status_code == HTTPStatus.UNAUTHORIZED
    assert client.get("/balances/Asha").json() == {"cents": 0}


@pytest.mark.parametrize("cents", ["0", "true", '"1000"', "1000.0", "1" + "0" * 20])
def test_wrong_amount_is_refused(client: TestClient, cents: str) -> None:
    """A 422 tells the worker to give up, since the amount will never be right."""
    body = PAYMENT.replace(b"1000", cents.encode())

    response = client.post("/webhook", content=body, headers=signed_headers(body))

    assert response.status_code == HTTPStatus.UNPROCESSABLE_CONTENT
    assert client.get("/balances/Asha").json() == {"cents": 0}
