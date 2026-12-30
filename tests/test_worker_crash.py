def test_event_survives_worker_crash(publish, start_worker, received):
    """An event is delivered again if its worker is killed mid-delivery."""
    publish("evt-1")

    worker = start_worker()
    assert received.get(timeout=10) == "evt-1"  # the first delivery has started
    worker.kill()  # SIGKILL, not SIGTERM
    worker.wait()

    start_worker()
    assert received.get(timeout=10) == "evt-1"
