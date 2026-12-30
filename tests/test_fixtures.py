"""Check the shared fixtures one at a time, so a broken one is easy to find."""

import httpx


def test_publish(publish):
    publish("evt-1")


def test_received(received):
    received.put("evt-1")
    assert received.get(timeout=1) == "evt-1"


def test_receiver(receiver_url, received):
    httpx.post(receiver_url, headers={"webhook-id": "evt-1"})
    assert received.get(timeout=1) == "evt-1"
