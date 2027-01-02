# Message queues

How an event waits in RabbitMQ and reaches the worker.

## The basics

- **Webhook** — an HTTP request one system sends to another to say "this happened", such as "order 42 was paid". The receiver doesn't have to keep asking.
  **Seen in:** the `POST` in `src/webhook_relay/worker.py`; `src/webhook_relay/receiver.py` is the other side.

- **Relay** — something that passes on what it is given. This service takes an event from one system and hands it to another, which is where the package name `webhook_relay` comes from.

- **Message broker** — a program that holds messages between the part that creates them and the part that processes them, like a post office. The API can answer at once even when the receiver is slow or the worker is stopped. RabbitMQ is the broker here.
  **Seen in:** the `rabbitmq` service in `compose.yml`.
  **Read more:** [RabbitMQ: The AMQP model explained](https://www.rabbitmq.com/tutorials/amqp-concepts)

- **Producer and consumer** — the producer puts messages in the queue; the consumer takes them out. They are separate processes, so either can stop without the other.
  **Seen in:** `main.py` (producer) and `worker.py` (consumer).

- **Connection vs channel** — a connection is the network link to the broker, and is slow to open. A channel is a lightweight lane inside it where the work happens. Open one connection, keep it, and use channels on top.
  **Seen in:** `connect_robust(...)` followed by `connection.channel()` in both processes.
  **Read more:** [RabbitMQ: Channels](https://www.rabbitmq.com/docs/channels)

- **Default exchange and routing key** — in RabbitMQ you publish to an *exchange*, which decides which queue gets the message. The default exchange sends it to the queue whose name equals the routing key.
  **Seen in:** `default_exchange.publish(message, routing_key=QUEUE_NAME)` in `main.py`.

## Taking messages

- **Polling vs push** — with polling, the consumer keeps asking "anything for me?" and usually sleeps between questions, so messages wait during the sleep. With push, the broker sends each message as soon as the consumer has room.
  **Seen in:** `queue.consume(handle)` in `worker.py`, which is push.

- **Acknowledgement (ack)** — the consumer telling the broker "done, you can delete this". Send it **after** the work. An ack sent first would lose the message if the worker crashed before delivering it.
  **Seen in:** `message.ack()`, after the receiver's reply has been checked.
  **Read more:** [RabbitMQ: Acknowledgements and confirms](https://www.rabbitmq.com/docs/confirms)

- **Ready vs Unacked** — a *Ready* message is waiting in the queue. An *Unacked* one has been handed to a consumer that hasn't finished with it. If that consumer disconnects, its Unacked messages go back to Ready.
  **Seen in:** the queue's page at `http://localhost:15672`.

- **Prefetch** — the most unacked messages one consumer may hold. It works as a sliding window: each ack frees a place, and the next message arrives. Too low leaves the worker waiting; too high lets one worker hoard messages others could take.
  **Seen in:** `set_qos(prefetch_count=5)`. With 7 events sent at once, 5 are delivered together and 2 wait in Ready.
  **Read more:** [RabbitMQ: Consumer prefetch](https://www.rabbitmq.com/docs/consumer-prefetch)

## Surviving a broker restart

- **Publisher confirm** — the broker's reply to the producer: "I have it". An ack covers broker to consumer; a confirm covers producer to broker. The API waits for it before answering `202`, so it never claims an event it doesn't have.
  **Seen in:** `await ...publish(...)` in `main.py`; confirms are on by default in aio-pika.

- **Durable queue vs persistent message** — two separate settings, and you need both. A *durable* queue still exists after the broker restarts. A *persistent* message is written to disk, so it is still in the queue.
  **Seen in:** `durable=True` in both processes; `DeliveryMode.PERSISTENT` in `main.py`.

- **Automatic reconnect** — a robust connection keeps trying to come back after the broker disappears. It covers a connection that was lost, not the first one: if RabbitMQ is down when a process starts, that process stops with an error.
  **Seen in:** `aio_pika.connect_robust`.

- **p50, p95 and p99** — put all the waits in order: half are shorter than p50 (the median), 95% are shorter than p95, and 99% are shorter than p99. An average hides the slow ones; p95 and p99 show them.
  **Seen in:** the output of `scripts/compare_polling_and_push.py`.

- **Polling interval** — how long a polling worker sleeps when it finds nothing. An event that arrives during the sleep waits for the rest of it, which is half the interval on average, so a longer interval means later events, and a shorter one means more empty requests.
  **Seen in:** `POLL_INTERVAL` in `scripts/compare_polling_and_push.py`.

- **`queue.get(fail=False)`** — asks RabbitMQ for one message now. With `fail=False` an empty queue gives `None`; by default it raises `QueueEmpty`. `help(Queue.get)` lists the other settings.
  **Seen in:** `poll` in `scripts/compare_polling_and_push.py`.

- **Empty poll** — a request that finds no event. Polling every 10 ms was nearly as fast as push in a local test, but about 10 of every 11 requests came back empty.
  **Seen in:** `poll` in `scripts/compare_polling_and_push.py`, with `POLL_INTERVAL` lowered to `0.01`.

- **Latency vs throughput** — latency is how long one event waits; throughput is how many events are finished per second. Push improves latency. A higher prefetch improves throughput, because more events are in progress at once.

- **Exclusive queue** — a queue only the connection that created it can use. RabbitMQ deletes it, with any messages left in it, when that connection closes. Good for tests, wrong for real events.
  **Seen in:** `declare_queue(exclusive=True)` in the `scripts/compare_...` files.
  **Read more:** [RabbitMQ: Queues](https://www.rabbitmq.com/docs/queues)

- **Purging a queue** — deleting every message that is waiting in it. The demo does this when it starts, because its ledger is empty again but RabbitMQ still has payments from before. A real service should never do this: those messages are work that still has to be done.
  **Seen in:** `clear_queues` in `demo.py`.
  **Read more:** [RabbitMQ: Queues](https://www.rabbitmq.com/docs/queues)

- **Queue length limit** — the most messages a queue may hold (`x-max-length`). By default RabbitMQ makes room by dropping the oldest message. With `x-overflow` set to `reject-publish`, it refuses the new one instead, and aio-pika raises `DeliveryError`.
  **Seen in:** the `demo.payments` queue in `demo.py`.
  **Read more:** [RabbitMQ: Queue length limit](https://www.rabbitmq.com/docs/maxlength)

- **A queue as a daily limit** — each demo run puts one message in a queue that holds 50, and each message expires after a day. When the queue is full, no more runs are allowed. RabbitMQ keeps the count, so restarting the app doesn't reset it.
  **Seen in:** `use_daily_run` in `demo.py`.
  **Read more:** [RabbitMQ: Time-to-live and expiration](https://www.rabbitmq.com/docs/ttl)

- **Polling in the demo page** — the page asks `/status` every half second, but only during a run. Polling is fine here: few people watch at once, a run lasts seconds, and half a second of delay doesn't matter. Between RabbitMQ and the worker we use push, because there the delay and the wasted requests would add up.
  **Seen in:** `followRun` in the portfolio's `js/crash-safe-payments.js`.

- **The prefetch trade-off, measured** — a higher limit is faster, but a crash repeats more. With 200 payments and a ledger that took 0.2 seconds each, a limit of 2 needed 24 seconds and repeated 2 payments; a limit of 20 needed 5 seconds and repeated 20. Both times include a crash and a 2-second restart, and the balance was exact in both. The demo stops at 20 so that a run lasts long enough to crash; RabbitMQ itself allows much more.
  **Seen in:** trying different limits with the demo app.

- **More workers vs a higher prefetch limit** — both let more events be delivered at once, so both are faster. The difference shows in a crash: with one worker, everything stops until it restarts. With two, the other carries on, and also delivers what the crashed one was holding.
  **Read more:** [RabbitMQ: Work queues](https://www.rabbitmq.com/tutorials/tutorial-two-python)

- **When polling and push look the same** — while many events are waiting, a polling worker never finds an empty queue, so it never sleeps. The difference shows when events trickle in: then polling sleeps between them, and each new event waits for the next question. A fair comparison needs a trickle, not a burst.
  **Seen in:** the random gaps between events in `scripts/compare_polling_and_push.py`.

- **`x-max-length-bytes`** — a limit on the total size of the messages in a queue, instead of how many there are. The demo adds one message per run, with one byte for each payment, so a limit of 10,000 bytes means 10,000 payments a day.
  **Seen in:** `demo.payments` in `demo.py`.
  **Read more:** [RabbitMQ: Queue length limit](https://www.rabbitmq.com/docs/maxlength)

- **Consumer count** — how many consumers RabbitMQ is sending a queue's messages to. The demo waits until it is at least 1 before a comparison starts, so that the worker's start-up time isn't counted as waiting. A polling worker never shows up here, because it only asks.
  **Seen in:** `workers_are_ready` in `demo.py`.

- **One queue per worker in a comparison** — two workers on the same queue share its messages, so the faster one would take most of them and there would be nothing to compare. The demo gives each worker its own queue and puts a payment on both at the same moment.
  **Seen in:** `QUEUE_NAME` and `PULL_QUEUE` in `trickle`, in `demo.py`.

- **Two copies of an app on one RabbitMQ** — a queue doesn't know which copy a message is meant for, so any worker listening to it can take the message. While the demo moved to a new address, the old copy's worker took all 100 payments the new copy had sent, and saved them in its own ledger. Only one copy should run at a time, or each needs its own queues.
  **Seen in:** `QUEUE_NAME`, which every copy of the demo shares.
  **Read more:** [RabbitMQ: Virtual hosts](https://www.rabbitmq.com/docs/vhosts)

- **Queues behind the demo page** — "waiting" counts the payments not saved yet, wherever they are. "Waiting to retry" are usually in `events.wait.10s`, "failed" are in `events.dead`, and the pull side has `demo.pull`. `demo.payments` only counts the day's payments: one message for each run, with one byte for each payment.
