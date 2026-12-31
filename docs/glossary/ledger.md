# Ledger

The receiving side: it saves payments and works out balances. This part is still being built.

- **Ledger** — a list of payments that is only ever added to. A customer's balance is worked out from it.

- **Idempotent receiver** — one that can get the same event twice with the same result as getting it once. The worker can deliver twice after a crash, so the ledger has to be idempotent.
  **Read more:** [Stripe: Webhooks](https://docs.stripe.com/webhooks)

- **Event ID as primary key** — the database refuses a second row with the same primary key. That makes counting a payment twice impossible, even if two copies arrive at the same moment.

- **`ON CONFLICT DO NOTHING`** — if the event ID is already saved, skip the insert instead of raising an error.
  **Read more:** [SQLite: UPSERT](https://sqlite.org/lang_upsert.html)

- **`rowcount`** — how many rows a statement changed. After the insert, `1` means a new payment and `0` means a repeat.
  **Read more:** [Python: Cursor.rowcount](https://docs.python.org/3/library/sqlite3.html#sqlite3.Cursor.rowcount)

- **Whole cents** — money is saved as an integer, so $10.50 is `1050`. Floats can't hold most decimal amounts exactly.
  **Read more:** [Python: Floating-point arithmetic](https://docs.python.org/3/tutorial/floatingpoint.html)

- **`STRICT`** — makes SQLite refuse a value of the wrong type. Without it, the text `"cents"` could be saved as an amount.
  **Seen in:** the `payments` table in `ledger.py`.
  **Read more:** [SQLite: STRICT tables](https://sqlite.org/stricttables.html)

- **`:memory:`** — a special name that tells SQLite to keep the database in memory instead of a file. Each call to `open_ledger(":memory:")` gives a new, empty ledger, so tests don't affect each other.
  **Seen in:** the doctests in `ledger.py`.
  **Read more:** [SQLite: In-memory databases](https://sqlite.org/inmemorydb.html)

- **Connection (`db`)** — the open link to the ledger. `record_payment` and `balance` are given it, so they work the same with a file or with memory.

- **`COALESCE`** — returns the first value that isn't empty. The sum of no payments is empty (`NULL`), so `COALESCE(SUM(cents), 0)` turns it into 0.
  **Read more:** [SQLite: coalesce](https://sqlite.org/lang_corefunc.html#coalesce)

- **Check-then-save race** — two copies of an event both check "is it saved?", both see "no", and both save. Letting the database refuse the second copy leaves no gap between the check and the save.

- **Replying 200 to a repeat** — the payment is already saved, so the receiver says "fine". An error such as 500 would make the worker retry an event that needs nothing more, and finally move it to `events.dead`.
  **Seen in:** `receive` in `receiver.py`.

- **`Literal`** — a type that allows only the listed values. The receiver accepts only `payment.received`, so an event of another type, such as a refund, can't be added to a balance by mistake.
  **Seen in:** `PaymentEvent` in `receiver.py`.
  **Read more:** [Python: Literal](https://docs.python.org/3/library/typing.html#typing.Literal)
