import httpx


def test_event_survives_worker_crash(publish, start_worker, received):
    publish("evt-1")

    worker = start_worker()
    assert received.get(timeout=10) == "evt-1"  # the first delivery has started
    worker.kill()  # SIGKILL, not SIGTERM
    worker.wait()

    worker = start_worker()  # what did you do next by hand?
    assert received.get(timeout=1) == "evt-1"  # what proves the event survived?


def test_publish(publish):
    publish("evt-1")


def test_received(received):
    received.put("evt-1")
    assert received.get(timeout=1) == "evt-1"


def test_receiver(receiver_url, received):
    httpx.post(receiver_url, headers={"webhook-id": "evt-1"})
    assert received.get(timeout=1) == "evt-1"
