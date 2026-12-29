# Reliable delivery

What can go wrong on the way to the receiver, and what the service promises.

## Failures

- **Transient vs permanent failure** — a transient failure may pass if you try later: a timeout, or a `503`. A permanent one fails the same way every time: a `422` because the body is malformed. Only the first kind is worth retrying. The two can look alike from outside, so even those retries need a limit.
  **Seen in:** `except httpx.HTTPError` in `worker.py`, which currently treats both the same.

- **Timeout** — the longest you are willing to wait. Without one, a receiver that never replies would hold a prefetch place forever. In httpx, the limit applies to each stage separately (connecting, sending, each wait for data), so a whole call can take longer than the number suggests.
  **Seen in:** `httpx.AsyncClient(timeout=10)`.

- **Reject vs nack** — both tell the broker "I couldn't process this". `reject` covers one message; `nack` can cover many at once. For a single message they do the same thing.
  **Seen in:** `message.reject(requeue=False)`.

- **Requeue and the hot loop** — `requeue=True` puts a failed message straight back in the queue. If it keeps failing, it comes back immediately, again and again, as fast as the worker can run: a *hot loop*. `requeue=False` drops it instead. The proper fix is to retry after a delay, a limited number of times.
  **Seen in:** `requeue=False` in `worker.py`. Until retries exist, a failed event is dropped.

## Duplicates

- **At-most-once vs at-least-once** — ack before the work, and a crash loses the message (*at most once*). Ack after the work, and a crash means it is sent again (*at least once*). This service chooses at-least-once across worker crashes, because a repeat can be detected and a lost event can't.
  **Seen in:** the order of the `POST` and `message.ack()` in `worker.py`.

- **Why duplicates are unavoidable** — the receiver can accept an event just before the worker dies. The work is done, but nobody told the broker, so the event is sent again. A sender that disconnects doesn't undo what the receiver already did.
  **Seen in:** stopping a worker mid-delivery without graceful shutdown: the receiver prints the same ID twice.

- **Event ID** — a unique ID given to an event once, when it is accepted. It names the *event*, not the attempt, so every resend carries the same one and the receiver can say "I already have this".
  **Seen in:** `uuid.uuid4()` in `main.py`; the `webhook-id` header in `worker.py`.

- **Message with no ID** — RabbitMQ doesn't require an ID, so a message published by hand may lack one. Inventing one would give each attempt a different ID and hide duplicates, and requeueing wouldn't add one, so the worker rejects it.
  **Seen in:** the first check in `handle`.

- **Idempotent receiver** — one where getting the same event twice has the same effect as getting it once, usually because it remembers the IDs it has processed. Like pressing a lift button twice: one lift comes.
  **Seen in:** what a real receiver should do with `webhook-id`. `scripts/receiver.py` only prints it.

- **Redelivered flag** — set by the broker on a message it has handed out before. A hint that the work may already be done, not proof.
  **Seen in:** the "Redelivered" field under "Get messages" on the queue's page.
