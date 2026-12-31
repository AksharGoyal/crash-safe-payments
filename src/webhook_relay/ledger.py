"""The ledger: records payments and works out balances."""

import sqlite3


def open_ledger(path: str) -> sqlite3.Connection:
    """Open the ledger file, creating it if needed.

    Use ":memory:" for a temporary ledger, such as in a test.
    """
    db = sqlite3.connect(path)
    db.execute("""
        CREATE TABLE IF NOT EXISTS payments (
            event_id TEXT PRIMARY KEY,
            customer TEXT NOT NULL,
            cents INTEGER NOT NULL CHECK (cents > 0)
        ) STRICT
    """)
    return db


def record_payment(
    db: sqlite3.Connection, event_id: str, customer: str, cents: int
) -> bool:
    """Return True if and only if the payment is new, and save it if so.

    Preconditions:
        - cents > 0

    >>> db = open_ledger(":memory:")
    >>> record_payment(db, "evt-1", "Asha", 1000)
    True
    >>> record_payment(db, "evt-1", "Asha", 1000)
    False
    >>> record_payment(db, "evt-2", "Ben", 500)
    True
    """
    with db:
        result = db.execute(
            "INSERT INTO payments VALUES (?, ?, ?) ON CONFLICT (event_id) DO NOTHING",
            (event_id, customer, cents),
        )
    return result.rowcount > 0


def balance(db: sqlite3.Connection, customer: str) -> int:
    """Return the customer's balance in cents.

    >>> db = open_ledger(":memory:")
    >>> balance(db, "Asha")
    0
    >>> _ = record_payment(db, "evt-1", "Asha", 1000)
    >>> _ = record_payment(db, "evt-2", "Asha", 250)
    >>> _ = record_payment(db, "evt-3", "Ben", 500)
    >>> balance(db, "Asha")
    1250
    """
    row = db.execute(
        "SELECT COALESCE(SUM(cents), 0) FROM payments WHERE customer = ?", (customer,)
    ).fetchone()
    return row[0]
