"""The possible results of a delivery, and how to tell them apart."""

from enum import Enum, auto


class Outcome(Enum):
    """What to do with an event after trying to deliver it."""

    DELIVERED = auto()
    RETRY = auto()
    GIVE_UP = auto()


def classify(status: int) -> Outcome:
    """Return what to do with an event, given the receiver's status code.

    >>> classify(200).name
    'DELIVERED'
    >>> classify(503).name
    'RETRY'
    >>> classify(422).name
    'GIVE_UP'
    """
    if 200 <= status < 300:
        return Outcome.DELIVERED
    if status in (408, 429) or (500 <= status < 600):
        return Outcome.RETRY
    return Outcome.GIVE_UP
