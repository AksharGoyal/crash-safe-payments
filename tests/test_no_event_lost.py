import pytest


@pytest.fixture
def reply_time():
    return 0.05


def test_no_event_is_lost_in_a_crash(publish, start_worker, received):
    """Every event arrives when a worker is killed, and at most 5 arrive twice."""
    sent = [f"evt-{n}" for n in range(200)]
    for event_id in sent:
        publish(event_id)

    worker = start_worker()
    arrived = [received.get(timeout=10) for _ in range(100)]
    worker.kill()
    worker.wait()

    start_worker()
    while set(arrived) != set(sent):
        arrived.append(received.get(timeout=10))

    assert len(arrived) - len(sent) <= 5
