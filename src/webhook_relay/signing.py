"""Signatures that prove an event came from this service."""

import base64
import hashlib
import hmac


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
