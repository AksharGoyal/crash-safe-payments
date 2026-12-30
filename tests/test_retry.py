def test_event_is_retried_after_503(publish, start_worker, received, replies):
    """A refused event comes back from the wait queue and is sent again."""
    replies.put(503)
    publish("evt-1")
    start_worker()

    assert received.get(timeout=10) == "evt-1"
    assert received.get(timeout=20) == "evt-1"
