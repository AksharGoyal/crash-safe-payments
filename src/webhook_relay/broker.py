"""The RabbitMQ queues, and how long to wait before each retry."""

from aio_pika.abc import AbstractChannel, AbstractQueue

QUEUE_NAME = "events"
DEAD_LETTER_QUEUE = "events.dead"
RETRY_DELAYS = (10, 60, 300)  # seconds


def retry_delay(attempt: int) -> int | None:
    """Return the seconds to wait after a failed attempt, or None to stop.

    Preconditions:
        - attempt >= 1

    >>> retry_delay(1)
    10
    >>> retry_delay(3)
    300
    >>> retry_delay(4) is None
    True
    """
    if attempt > len(RETRY_DELAYS):
        return None
    return RETRY_DELAYS[attempt - 1]


def wait_queue_name(delay: int) -> str:
    """Return the name of the queue that holds events for delay seconds.

    >>> wait_queue_name(10)
    'events.wait.10s'
    """
    return f"{QUEUE_NAME}.wait.{delay}s"


async def declare_queues(channel: AbstractChannel) -> AbstractQueue:
    """Create the main, wait and dead-letter queues, and return the main one."""
    for delay in RETRY_DELAYS:
        await channel.declare_queue(
            wait_queue_name(delay),
            durable=True,
            arguments={
                "x-message-ttl": delay * 1000,
                "x-dead-letter-exchange": "",
                "x-dead-letter-routing-key": QUEUE_NAME,
            },
        )
    await channel.declare_queue(DEAD_LETTER_QUEUE, durable=True)
    return await channel.declare_queue(QUEUE_NAME, durable=True)
