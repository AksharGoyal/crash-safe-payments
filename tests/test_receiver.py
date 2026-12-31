from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from webhook_relay.receiver import app


def test_repeated_payment_counts_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("LEDGER_PATH", str(tmp_path / "ledger.db"))
    event = {"type": "payment.received", "data": {"customer": "Asha", "cents": 1000}}

    with TestClient(app) as client:
        first = client.post("/webhook", json=event, headers={"webhook-id": "evt-1"})
        second = client.post("/webhook", json=event, headers={"webhook-id": "evt-1"})
        result = client.get("/balances/Asha")

    assert first.json() == {"status": "saved"}
    assert second.status_code == 200
    assert second.json() == {"status": "repeat"}
    assert result.json() == {"cents": 1000}
