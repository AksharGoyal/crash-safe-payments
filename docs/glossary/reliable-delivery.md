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
  **Seen in:** `receiver.py`, which uses `webhook-id` to skip a payment it has already saved. See [Ledger](ledger.md).

- **Redelivered flag** — set by the broker on a message it has handed out before. A hint that the work may already be done, not proof.
  **Seen in:** the "Redelivered" field under "Get messages" on the queue's page.

- **Uncaught error in a handler** — if `handle` raises, the event is neither acked nor rejected. It keeps its prefetch place until the worker restarts, and five of them stop the worker taking anything new.

## Retries

- **Which failures to retry** — retry when a later attempt could succeed: no connection, a timeout, `408`, `429` or any `5xx`. Give up on other replies, such as `422`, because the same request will be refused again.

- **Backoff and jitter** — wait longer after each failure (backoff), and add a little randomness so that events which failed together don't all retry together (jitter). The service has backoff only: RabbitMQ expires messages from the front of a queue, which cancels out most random waits, and prefetch already limits a worker to 5 requests at a time.
  **Read more:** [AWS: Timeouts, retries and backoff with jitter](https://aws.amazon.com/builders-library/timeouts-retries-and-backoff-with-jitter/)

- **Thundering herd** — a crowd of retries hitting a receiver just as it recovers, which can knock it over again. Backoff and jitter prevent it.

- **Wait queue** — a queue nobody reads, used as a timer. A failed event sits there until it expires, and RabbitMQ moves it back to the main queue. Sleeping in the worker instead would hold one of its 5 places and block new events.

- **Queue arguments** — extra settings given when a queue is created: `x-message-ttl` is how long a message may stay, in milliseconds, and the two `x-dead-letter-...` settings say where it goes next. They can't be changed on an existing queue; declaring it again with different values fails with `PRECONDITION_FAILED`.
  **Seen in:** `declare_queues`, and `rabbitmqctl list_queues name arguments`.

- **Dashboard feature labels** — short tags beside each queue: `D` durable, `TTL` messages expire, `DLX` and `DLK` where expired or rejected messages are sent, `Args` has extra settings. `DLX` marks a queue that sends messages away, so the wait queues have it and `events.dead` doesn't.
  **Seen in:** the "Features" column under "Queues and Streams".

- **One wait queue per delay** — RabbitMQ expires messages only from the front of a queue, so a 10-second wait could get stuck behind a 5-minute one.
  **Read more:** [RabbitMQ: Time-to-live and expiration](https://www.rabbitmq.com/docs/ttl)

- **Dead-lettering** — RabbitMQ moving a message to another queue when it expires or is rejected. Despite the name, it isn't only for failures: the wait queues use it to send events back for another try.
  **Seen in:** the `x-dead-letter-...` settings in `declare_queues`.
  **Read more:** [RabbitMQ: Dead letter exchanges](https://www.rabbitmq.com/docs/dlx)

- **Attempt count** — how many times an event has been tried, carried in a message header. The worker can't remember it, because it may restart or a different worker may handle the next try.

- **Publish, then ack** — to move an event to another queue, publish the copy first and ack the original after. A crash in between leaves two copies, which the receiver can spot by ID. The other order could lose the event.

- **Who does what in a retry** — the *worker* decides to retry, publishes the copy and acks the original. *RabbitMQ* only holds the copy and moves it back when it expires. The *worker* also decides when to give up.

- **Dead-letter queue** — where an event goes when retrying won't help, such as after a `422` or the last attempt. A person can inspect it there and send it again.

- **Most repeats after a crash** — the prefetch limit. RabbitMQ sends back only the events the worker hadn't acked, and it never holds more than that limit. With a prefetch of 5, one crash repeats at most 5 events.

- **Deliveries vs payments saved** — deliveries count every request that arrives, repeats included; payments saved counts each payment once. After a crash the first number is higher, and the difference is the repeats. To know how much work is left, count what was saved: sent minus deliveries would reach zero too early.
  **Seen in:** `show_status` in `demo.py`.

- **`503` vs `422` from a receiver** — `503` means "I can't take this right now", so the worker tries again later. `422` means "this will never be valid", so trying again is pointless, and the event goes to `events.dead` straight away.
  **Seen in:** the demo's offline button (`503`) and its broken payment (`422`).

- **Poison message** — a message that fails every time. If it were put back on the queue, it would come round forever and could hold up the others. Setting it aside in a dead-letter queue lets the rest carry on.
  **Seen in:** `broken=true` on `POST /runs` in `demo.py`.
  **Read more:** [RabbitMQ: Dead letter exchanges](https://www.rabbitmq.com/docs/dlx)
