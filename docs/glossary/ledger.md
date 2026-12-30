# Ledger

The receiving side: it saves payments and works out balances. This part is still being built.

- **Ledger** — a list of payments that is only ever added to. A customer's balance is worked out from it.

- **Idempotent receiver** — one that can get the same event twice with the same result as getting it once. The worker can deliver twice after a crash, so the ledger has to be idempotent.

- **Event ID as primary key** — the database refuses a second row with the same primary key. That makes counting a payment twice impossible, even if two copies arrive at the same moment.

- **`ON CONFLICT DO NOTHING`** — if the event ID is already saved, skip the insert instead of raising an error.

- **`rowcount`** — how many rows a statement changed. After the insert, `1` means a new payment and `0` means a repeat.

- **Whole cents** — money is saved as an integer, so $10.50 is `1050`. Floats can't hold most decimal amounts exactly.

- **`STRICT`** — makes SQLite refuse a value of the wrong type. Without it, the text `"cents"` could be saved as an amount.
  **Seen in:** the `payments` table in `ledger.py`.
