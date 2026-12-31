# Stopping safely

What happens to the events a worker is holding when it is told to stop.

- **Signal** — a short message the operating system sends to a process. Most can be handled by the program; `SIGKILL` can't.
  **Read more:** [Python: signal](https://docs.python.org/3/library/signal.html)

  | Signal | Sent by | Can the program react? |
  |---|---|---|
  | `SIGINT` | Ctrl+C | yes |
  | `SIGTERM` | `docker stop`, most hosting platforms | yes |
  | `SIGKILL` | `kill -9`, or a platform that has waited too long | no |

  **Seen in:** `loop.add_signal_handler(sig, stop.set)` in `worker.py`.

- **Graceful shutdown** — finishing the work you hold before exiting, instead of dropping it. Every new release restarts the workers, so without it each release could cause duplicates. The order matters: stop taking new messages, finish the ones you hold, then close the connection.
  **Seen in:** the end of `main()` in `worker.py`.

- **In-flight work** — work that has started but not finished. You can only wait for it if you keep track of it.
  **Seen in:** the `in_flight` set in `worker.py`. Each delivery adds itself, and is removed when it ends.

- **Cancelling a consumer** — telling the broker "send me nothing new". Messages already held stay yours to finish and ack. Do it before waiting, or each ack would bring in another message and the worker might never be done.
  **Seen in:** `queue.cancel(tag)`, where `tag` is the name `consume` gave this consumer.

- **Close the connection last** — acks travel over the connection. If it closed first, a delivery could succeed but its ack would fail, and the event would be sent again.
  **Seen in:** the wait sits inside `async with connection`.

- **Shutdown deadline** — the longest the worker waits for held deliveries. Each limit should be longer than the one before it: HTTP timeout, then shutdown deadline, then the time the platform waits before killing the process. Here the first two are 10 s and 15 s. Docker waits only 10 s by default, so that would need raising for a worker in a container.
  **Seen in:** `asyncio.wait(in_flight, timeout=15)`. A delivery still running after that goes back to the queue: possibly a duplicate, not a lost event.

- **Graceful shutdown vs graceful degradation** — *shutdown* is about leaving cleanly. *Degradation* is about staying up with reduced service when something else is broken.
  **Seen in:** the worker finishing its deliveries (shutdown); the API answering `503` while RabbitMQ is down (degradation).

- **Slow receiver** — a receiver that waits 5 seconds before replying. It gives you time to stop the worker while it is still holding events.
  **Seen in:** `scripts/slow_receiver.py`, used in the README's graceful shutdown steps.
