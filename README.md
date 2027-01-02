# Crash-safe payments

[![Checks](https://github.com/AksharGoyal/crash-safe-payments/actions/workflows/checks.yml/badge.svg?branch=main)](https://github.com/AksharGoyal/crash-safe-payments/actions/workflows/checks.yml)
[![Live demo](https://img.shields.io/badge/demo-live-0f766e)](https://akshargoyal.github.io/projects/crash-safe-payments/)
[![Python version](https://img.shields.io/python/required-version-toml?tomlFilePath=https%3A%2F%2Fraw.githubusercontent.com%2FAksharGoyal%2Fcrash-safe-payments%2Fmain%2Fpyproject.toml)](pyproject.toml)

A webhook delivery service and a payments ledger that stays exact when a worker crashes. The service accepts events over HTTP and delivers them to another system's URL, using RabbitMQ to hold them in between. The ledger is one system it delivers to. It is a learning project that grows one feature at a time, covering message queues, reliable delivery and failure handling.

[Try the live demo](https://akshargoyal.github.io/projects/crash-safe-payments/): send made-up payments, crash the worker, and see that the balance is still exact. You can also watch polling and push side by side.

## How it works

```mermaid
flowchart LR
    client[Client] -->|POST /events| api[API]
    api -->|publish, wait for confirm| queue[(RabbitMQ)]
    queue -->|push, up to 5 at once| worker[Worker]
    worker -->|POST with webhook-id| receiver[Receiver]
    receiver -->|save, skip repeats| ledger[(Ledger)]
```

1. The API gives the event an ID, publishes it to a durable queue, and answers `202` once RabbitMQ confirms it has the event.
2. RabbitMQ pushes events to the worker, which holds at most 5 unfinished ones at a time.
3. The worker signs each event and sends it to the receiver. On a `2xx` reply it tells RabbitMQ the event is done.

The receiver included here records payments. It saves each one in a SQLite file, with the event ID as the primary key, so an event that arrives twice is counted once. An amount has to be a whole number of cents, from 1 to 100,000,000 ($1 million).

The API and the worker are separate processes, so events are still accepted while the worker is stopped.

## What it promises

- **Accepted events survive a worker crash.** If a worker stops before finishing an event, RabbitMQ hands the event to the next worker.
- **Temporary failures are retried.** If the receiver can't be reached, times out, or replies `408`, `429` or `5xx`, the event is tried again after 10 seconds, 1 minute and 5 minutes. RabbitMQ holds it in between, so other events aren't blocked.
- **Failed events are kept.** After the last try, or straight away for any other reply such as `422`, the event moves to the `events.dead` queue.
- **The same event can arrive more than once**, always with the same `webhook-id` header. Receivers should use that ID to skip repeats, as the payments receiver does.
- **Events are signed.** Each request carries a signature in the [Standard Webhooks](https://www.standardwebhooks.com/) format. The payments receiver refuses a request if the signature is wrong or more than 5 minutes old.
- **A normal stop finishes held deliveries.** On `SIGTERM` or Ctrl+C, the worker takes no new events and waits up to 15 seconds for the ones it holds. Any still unfinished go back to the queue.

### Known limits

- Events in `events.dead` have to be inspected and sent again by hand, using the RabbitMQ dashboard.
- Retry waits are fixed, so events that failed together are also retried together.
- Messages put on the queue without an ID are rejected, because receivers couldn't spot repeats. The API always sets one.
- All events go to one receiver, set in the configuration.
- The API has no authentication, so it is only meant to run locally. Anyone who can reach it can send an event, and the worker will sign it.
- A `503` from the API can come after RabbitMQ has taken the event. Sending it again then delivers it twice, with two different IDs, so the receiver can't spot the repeat.
- Automated tests cover the API, delivery, retries and a worker crash, not a normal shutdown.

## Quickstart

Requires [uv](https://docs.astral.sh/uv/), Python 3.13 or newer, and Docker. The worker needs macOS or Linux.

Create your settings file, then fill it in (see [Settings](#settings)):

```bash
cp .env.example .env
```

Start RabbitMQ:

```bash
docker compose up -d --wait
```

Then start each of these in its own terminal. The first is the payments receiver:

```bash
uv run --env-file .env fastapi dev src/webhook_relay/receiver.py --port 9000
```

```bash
uv run --env-file .env fastapi dev src/webhook_relay/main.py
```

```bash
uv run --env-file .env python -m webhook_relay.worker
```

Send an event:

```bash
curl -X POST http://127.0.0.1:8000/events \
  -H "content-type: application/json" \
  -d '{"type": "payment.received", "data": {"customer": "Asha", "cents": 1000}}'
```

```json
{"id": "372478e9-7b96-4c3f-8b76-7215c4aaf361"}
```

Your ID will differ. Then ask the receiver for the balance, in cents:

```bash
curl http://127.0.0.1:9000/balances/Asha
```

```json
{"cents": 1000}
```

To watch the queue, open `http://localhost:15672` and sign in with your RabbitMQ username and password.

## API

`POST /events` takes a JSON object with a `type` (text) and `data` (an object). Interactive docs are at `http://127.0.0.1:8000/docs`.

| Status | Meaning |
|---|---|
| `202` | RabbitMQ has the event. The reply holds its `id`. |
| `422` | The event is malformed, such as a missing `data`. |
| `503` | RabbitMQ can't take the event right now, or didn't confirm it within 5 seconds. Try again later. |

## Settings

| Name | What it is |
|---|---|
| `RABBITMQ_USER`, `RABBITMQ_PASS` | The login RabbitMQ creates on its first start |
| `RABBITMQ_URL` | `amqp://USER:PASS@localhost:5672/`, with the same login |
| `RECEIVER_URL` | Where events are delivered, such as `http://localhost:9000/webhook` |
| `WEBHOOK_SECRET` | `whsec_` followed by random base64 text, used to sign events. The worker and the receiver need the same one, and won't start without it |
| `PREFETCH` | Optional. How many unfinished events the worker may hold at once, 5 by default |
| `LEDGER_PATH` | Optional. The file the receiver saves payments in, `ledger.db` by default |

To make a random secret:

```bash
uv run python -c "import base64, secrets; print('whsec_' + base64.b64encode(secrets.token_bytes(24)).decode())"
```

RabbitMQ creates the login only when its volume is empty. To change it later, recreate the volume with `docker compose down -v`, which also deletes any waiting events.

## Try a crash

`demo.py` sends made-up payments of $1 and kills the worker while it is delivering them. It contains the receiver and starts the worker itself, so stop any other worker first.

It empties every queue when it starts, `events.dead` included, so don't point it at a RabbitMQ that holds events you need.

```bash
LEDGER_PATH=:memory: uv run --env-file .env fastapi dev src/webhook_relay/demo.py
```

In a second terminal, send the payments and crash the worker about two seconds later:

```bash
curl -X POST http://127.0.0.1:8000/runs && sleep 2 && curl -X POST http://127.0.0.1:8000/crash
```

About 20 seconds later, look at the result:

```bash
curl http://127.0.0.1:8000/status
```

`repeats` counts the payments that were delivered twice, and `cents` is still exactly `20000`.

To try another prefetch limit, from 1 to 20, send the payments to `"http://127.0.0.1:8000/runs?prefetch=20"`. A higher limit finishes sooner, but a crash repeats more payments.

Three more things to try:

- Adding `count=1000` to the `/runs` address sends that many payments, from 50 to 1,000. The default is 200.
- `POST /offline` during a run makes the ledger reply `503` for 5 seconds, once per run. The worker tries each refused payment again 10 seconds later.
- Adding `broken=true` to the `/runs` address includes a payment the ledger can't accept. It goes to `events.dead`, and the others carry on.

Only one run can go at a time (`409` otherwise). A run that hasn't finished after 5 minutes counts as stuck, and the next one replaces it. Also, 10,000 payments are allowed in 24 hours (`429` after that). RabbitMQ keeps the daily count, in a queue called `demo.payments`, so restarting the app doesn't reset it.

## Try a graceful shutdown

The payments receiver replies too quickly to see this. Stop it, and start one that takes 5 seconds to reply:

```bash
uv run fastapi dev scripts/slow_receiver.py --port 9000
```

Send several events at once, then press Ctrl+C in the worker's terminal before the first `delivered` line:

```bash
for i in {1..7}; do curl -s -X POST http://127.0.0.1:8000/events -H "content-type: application/json" -d "{\"type\": \"order.paid\", \"data\": {\"order\": $i}}"; echo; done
```

The worker logs `Stopping...`, finishes the 5 events it holds, and exits. The other 2 wait in the queue until a worker starts again, and no event arrives twice.

## Why push instead of polling

A polling worker asks for an event, and sleeps for a second when there is none. This worker uses push: RabbitMQ sends each event as soon as it arrives. `scripts/compare_polling_and_push.py` sends 200 events at random moments and measures how long each waits before a worker gets it:

| Worker | p50 | p95 | p99 |
| --- | --- | --- | --- |
| Polling every second | 539 ms | 976 ms | 1046 ms |
| Push | 3 ms | 8 ms | 14 ms |

These are from one run on one computer, with RabbitMQ on the same machine. With 200 events, p99 depends on the slowest two or three, so it changes between runs. To measure it yourself, start RabbitMQ and run the script with the same `uv run` options as the worker in the [Quickstart](#quickstart).

The demo app can show the difference too. This sends 200 payments to each kind of worker, at the same random moments over 30 seconds:

```bash
curl -X POST "http://127.0.0.1:8000/comparisons?count=200"
```

After about 35 seconds, `/status` shows how long the payments waited under `pull` and `push`, and how often the polling worker asked and got nothing. In a run of 1,000 payments each on one computer, a payment typically waited 499 ms with polling and 3 ms with push.

The polling worker has its own queue, `demo.pull`, so the two never compete for a payment. `count` can be 50 to 1,000, and both halves count towards the daily limit.

## What the prefetch limit does

The prefetch limit is how many unfinished events a worker may hold at once. `scripts/compare_prefetch_limits.py` times one worker on 200 events, with a 100 ms pause standing in for the receiver's reply:

| Prefetch | Time | Events per second |
| --- | --- | --- |
| 1 | 21.1 s | 9 |
| 5 | 4.3 s | 47 |
| 20 | 1.1 s | 185 |

The worker uses 5 unless `PREFETCH` says otherwise. A higher limit is faster only while the receiver can handle that many requests at once, and it means more events are sent again if a worker crashes. These numbers are also from one run on one computer.

## Tests

```bash
uv run pytest
```

Docker must be running. The slower tests each start their own temporary RabbitMQ. One kills a worker partway through 200 events, then checks that every event still arrives and that at most 5, the prefetch limit, arrive twice. Another does the same with 200 payments of $1 and the real payments receiver: some payments arrive twice, and the balance is still exactly $200. The demo app has its own tests, for a crash, an offline ledger, a broken payment, polling against push, both limits, and who may read its replies.

To run only the fast tests, which need no Docker:

```bash
uv run pytest src tests/test_deliver.py tests/test_handle.py tests/test_receiver.py
```

## Contributing

Turn on the checks that run before each commit (Ruff and ty):

```bash
uv run pre-commit install
```

To run them on every file:

```bash
uv run pre-commit run --all-files
```

GitHub Actions runs the same checks, plus all the tests, on every pull request.

Every public function needs a docstring: what it does, then any preconditions. Add `>>>` examples only where they can run as doctests. Type hints already give the signature, so don't repeat it.

## Glossary

New to any of the terms above? See [docs/glossary](docs/glossary/README.md).

## License

See [LICENSE](LICENSE).
