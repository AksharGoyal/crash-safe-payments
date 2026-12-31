"""Signatures that prove an event came from this service."""

import base64
import hashlib
import hmac

MAX_AGE = 300  # seconds, in either direction because clocks can differ


def sign(secret: str, event_id: str, timestamp: int, body: bytes) -> str:
    """Return the signature for an event, in the Standard Webhooks format.

    Preconditions:
        - secret is "whsec_" followed by base64 text

    >>> secret = "whsec_" + base64.b64encode(b"secret-for-tests").decode()
    >>> sign(secret, "evt-1", 1700000000, b"{}")
    'v1,DUJ+lfrwhDjW1FQEERAaNzdC12MAveM1ckjtjlVFZtI='
    """
    key = base64.b64decode(secret.removeprefix("whsec_"))
    content = f"{event_id}.{timestamp}.".encode() + body
    digest = hmac.new(key, content, hashlib.sha256).digest()
    return "v1," + base64.b64encode(digest).decode()


def is_valid(
    secret: str,
    event_id: str,
    timestamp: int,
    body: bytes,
    signature: str,
    now: float,
) -> bool:
    """Return True if and only if the signature is right and recent.

    Preconditions:
        - secret is "whsec_" followed by base64 text

    >>> secret = "whsec_" + base64.b64encode(b"secret-for-tests").decode()
    >>> signature = sign(secret, "evt-1", 1700000000, b"{}")
    >>> is_valid(secret, "evt-1", 1700000000, b"{}", signature, now=1700000010)
    True
    >>> is_valid(secret, "evt-1", 1700000000, b"changed", signature, now=1700000010)
    False
    >>> is_valid(secret, "evt-1", 1700000000, b"{}", signature, now=1700009999)
    False
    >>> is_valid(secret, "evt-1", 1700009999, b"{}", signature, now=1700009999)
    False
    """
    if abs(now - timestamp) > MAX_AGE:
        return False
    expected = sign(secret, event_id, timestamp, body)
    return hmac.compare_digest(expected.encode(), signature.encode())
