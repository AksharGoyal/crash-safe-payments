# API and async Python

How the API answers, and how one process handles several things at once.

## Status codes

- **`202 Accepted`** — "I have your request and will work on it later". `200` would suggest the event was already delivered.
  **Seen in:** `status_code=202` on `POST /events`.

- **`422` vs `503`** — `422` means the request itself is wrong, so sending it again won't help. `503` means the service can't take it right now, so trying later may work.
  **Seen in:** an event without `data` gets `422`; any event while RabbitMQ is down gets `503`.

- **Exception chaining (`raise ... from exc`)** — keeps the original error attached to the new one, so the caller sees a simple message and the original cause isn't lost.
  **Seen in:** `raise HTTPException(...) from exc` in `main.py`.

- **`else` vs `finally` in a `try`** — `else` runs only if nothing was raised. `finally` runs every time, error or not, so it is for clean-up. A `return` inside `finally` would replace the real answer, so never put one there.
  **Seen in:** the `else` in `deliver` in `worker.py`, which reports success.

- **Single responsibility** — each function has one job, so one kind of change touches one place. `deliver` only talks to the receiver; `handle` only decides what to tell RabbitMQ.
  **Seen in:** `deliver` and `handle` in `worker.py`.

- **Dependency injection** — giving a function what it needs instead of letting it create its own. `deliver` receives its HTTP client, so all deliveries can share one, and a test can pass in a fake.
  **Seen in:** the `client` and `url` parameters of `deliver` in `worker.py`.

- **Docstring** — the text at the top of a function that says what it is for. Type hints already show what goes in and out, so it covers what they can't, such as when a message is rejected.
  **Seen in:** `handle` in `worker.py`. FastAPI also shows the one on `accept_event` on the `/docs` page.

- **Precondition** — something that must already be true when a function is called. The caller is responsible for it; the function doesn't check.
  **Seen in:** the `Preconditions:` list in the docstring of `deliver`.

- **Enum members count as true** — every `Outcome` is true in an `if`, even `GIVE_UP`. So `if await deliver(...)` would ack every event. Compare with the exact choice instead: `outcome is Outcome.DELIVERED`.

- **Always-true condition** — `status in (408, 429) or 503` is true for every status, because Python reads `503` as a condition of its own, and any number except `0` counts as true. Each side of `or` needs its own full comparison.
  **Seen in:** an early version of `classify`, caught by its `422` doctest and by Ruff's `SIM222` rule.

- **Enum** — a fixed set of named choices. It suits an answer with more than two possibilities, where `True` or `False` isn't enough and a misspelled string would go unnoticed.
  **Seen in:** `Outcome` in `outcome.py`: delivered, retry or give up.

- **Guard clause** — a check at the top of a function that deals with bad input and returns early, so the rest can assume good input.
  **Seen in:** `if message.message_id is None:` at the top of `handle`.

- **Type narrowing** — a type checker follows your `if`s. A value typed `str | None` counts as `str` once the `None` case has returned.
  **Seen in:** `message.message_id` in `handle`, after the check for a missing ID.

- **Logging vs `print`** — a log line carries a time and a level, so you can see when something happened and filter by how serious it is. `print` gives only text.
  **Seen in:** `logger` in `worker.py`, set up by `logging.basicConfig` when the worker starts.

- **Log level** — how serious a line is. `INFO` is normal activity, `WARNING` is a problem the program handled, `ERROR` means something was lost or broken and a person should look.
  **Seen in:** `logger.warning("rejected: message has no ID")` in `handle`.

- **`functools.partial`** — makes a new function with some arguments already filled in. RabbitMQ calls the handler with only a message, so the channel, client, URL and secret are filled in ahead of time. The order must match the function's parameters.
  **Seen in:** `partial(handle, ...)` in `main` in `worker.py`.
  **Read more:** [Python: functools.partial](https://docs.python.org/3/library/functools.html#functools.partial)

- **Fail at startup** — read required settings before doing any work, so a missing one stops the program at once with a clear error, not hours later when the first event arrives.
  **Seen in:** `os.environ["RECEIVER_URL"]` on the first line of `main` in `worker.py`.

## The app's lifetime

- **Lifespan** — a function FastAPI runs around the whole life of the app: what comes before `yield` runs at startup, what comes after runs at shutdown. It suits things that are slow to open and shared by every request.
  **Seen in:** `lifespan` in `main.py`, which opens the RabbitMQ connection.

- **`app.state`** — a place to keep objects that every request needs, instead of a global variable.
  **Seen in:** `app.state.channel`, set at startup and used by `accept_event`.

- **Async context manager (`async with`)** — opens something and guarantees it is closed when the block ends, even after an error. Code that needs the connection must stay inside the block.
  **Seen in:** `async with connection:` in both processes.

- **Whoever opens it closes it** — a shared object should be opened and closed in one place. If a function that only borrows it also closes it, everyone else is left with a closed one.
  **Seen in:** the HTTP client, opened and closed by `main` and only used by `deliver`.

- **ASGI and Uvicorn** — ASGI is the agreed way for a Python web server to talk to a web app. Uvicorn is the server; FastAPI is the app. That is why an unhandled error in the app shows up in the log as "Exception in ASGI application".
  **Seen in:** the output of `fastapi dev`, which runs Uvicorn.

## Doing several things at once

- **Event loop** — runs many jobs in one thread by switching whenever a job is waiting, like a waiter serving other tables while the kitchen cooks. It suits deliveries, which are mostly waiting for a reply.
  **Seen in:** `asyncio.run(main())` in `worker.py`.

- **Task** — a job the event loop runs alongside others. Each message gets its own, so 5 deliveries that take 5 seconds each finish in about 5 seconds, not 25.
  **Seen in:** `asyncio.current_task()` at the start of `handle`.

- **`nonlocal`** — lets an inner function change a variable that belongs to the function around it. Without it, `done += 1` would try to create a new variable and fail.
  **Seen in:** the counter in `scripts/compare_prefetch_limits.py`.

- **`asyncio.Event`** — a flag that starts off. Code can wait for it, and something else switches it on.
  **Seen in:** `stop = asyncio.Event()` in `worker.py`, switched on by a signal.

- **Passing a function vs calling it** — `stop.set` hands over the function so it can be called later. `stop.set()` calls it now.
  **Seen in:** `add_signal_handler(sig, stop.set)` and `add_done_callback(in_flight.discard)`.

- **`discard` vs `remove`** — both take an item out of a set. `remove` raises an error if it isn't there; `discard` doesn't mind.
  **Seen in:** `in_flight.discard` in `worker.py`.

- **Module docstring** — a string at the top of a file that says what the file is for. Most useful on scripts, which people open without knowing the project.
  **Seen in:** the first line of `scripts/compare_polling_and_push.py`.

- **`responses=` on a route** — tells FastAPI which other replies to list in the interactive docs. It doesn't change what the code returns. `{503: {}}` is enough: FastAPI fills in the standard name, "Service Unavailable".
  **Seen in:** the `503` on `POST /events` in `main.py`.
  **Read more:** [FastAPI: Additional responses](https://fastapi.tiangolo.com/advanced/additional-responses/)

- **Mounting an app** — putting one FastAPI app inside another, so one program serves both. The demo mounts the payments receiver, so they share one address. FastAPI runs only the outer app's `lifespan`, so the demo starts the receiver's itself.
  **Seen in:** `app.mount("/", receiver.app)` in `demo.py`.
  **Read more:** [FastAPI: Sub applications](https://fastapi.tiangolo.com/advanced/sub-applications/)

- **`asyncio.gather`** — runs many async calls at the same time and waits for them all. Publishing 200 payments together is much faster than waiting for RabbitMQ's reply to each one.
  **Seen in:** `send_payments` in `demo.py`.
  **Read more:** [Python: asyncio.gather](https://docs.python.org/3/library/asyncio-task.html#asyncio.gather)

- **Why the receiver's address ends in `/webhook`** — it is where another system reports that something happened. `POST /payments` would suggest that calling it makes a payment, but the payment has already happened, and this only tells the receiver about it.
  **Seen in:** `receiver.py`, and Stripe's own examples.
  **Read more:** [Stripe: Webhooks](https://docs.stripe.com/webhooks)

- **Three ports, three programs** — a port is like a flat number in a building. RabbitMQ takes messages on `5672`, its dashboard is on `15672`, and the FastAPI app is on `8000`. An HTTP request sent to `5672` reaches RabbitMQ, which doesn't understand it, so the delivery fails.
  **Seen in:** `compose.yml`, and `RECEIVER_URL` in `demo.py`.

- **Why the worker starts with the first run** — the worker has to be told which port the app is on. `lifespan` runs before the app takes requests and isn't told the port, but every request carries it, so the first `POST /runs` can pass it on.
  **Seen in:** `request.scope["server"][1]` in `demo.py`.

- **Middleware** — code that runs around every request, like a receptionist everyone passes on the way in and out. `call_next(request)` lets the request through and gives back the reply. The demo uses it to count deliveries and to hold each reply for up to 0.4 seconds, so that people can follow.
  **Seen in:** `handle_delivery` in `demo.py`.
  **Read more:** [FastAPI: Middleware](https://fastapi.tiangolo.com/tutorial/middleware/)

- **`poll()`, `kill()` and `wait()` on a process** — `poll()` only asks "has it stopped?" and answers straight away: `None` means it is still running, and a number is its exit code (`-9` after `kill()`). `kill()` stops it, and `wait()` stands still until it has stopped. Calling `wait()` on a process nobody stopped waits forever, and in an async app that freezes every request.
  **Seen in:** `crash_worker` in `demo.py`.
  **Read more:** [Python: Popen objects](https://docs.python.org/3/library/subprocess.html#popen-objects)

- **`request.scope`** — a dictionary of raw facts about a request, which the web server passes to FastAPI. `scope["server"]` is a pair, such as `("127.0.0.1", 8000)`, so `scope["server"][1]` is the port. You rarely need it; it is something to look up, not to remember.
  **Seen in:** `send_payments` and `crash_worker` in `demo.py`.
  **Read more:** [ASGI: HTTP connection scope](https://asgi.readthedocs.io/en/latest/specs/www.html)

- **`409` vs `429` vs `503`** — three ways to say "not now". `409`: the request clashes with what is going on, such as a run that hasn't finished. `429`: too many requests have been made, so wait. `503`: the service itself has a problem, or is overloaded.
  **Seen in:** `409` from `/runs` and `/crash` in `demo.py`; `503` from `POST /events` while RabbitMQ is down.
  **Read more:** [MDN: 409](https://developer.mozilla.org/en-US/docs/Web/HTTP/Reference/Status/409), [MDN: 429](https://developer.mozilla.org/en-US/docs/Web/HTTP/Reference/Status/429)

- **Claim before you `await`** — in an async app, other requests can run at every `await`. If a function checks something, awaits, and only then records it, a second request can pass the same check in between. Recording it before the first `await` closes that gap within one process. If a later step then fails, undo the claim, or the app will wait forever for work that never started.
  **Seen in:** `send_payments` in `demo.py` adds to `sent` before publishing.

- **`Annotated[int, Query(ge=1, le=20)]`** — a whole number taken from the address, as in `/runs?prefetch=10`, with rules attached. `ge` means "greater than or equal" and `le` "less than or equal". FastAPI checks them before the function runs, and replies `422` if they are broken.
  **Seen in:** the prefetch limit on `POST /runs` in `demo.py`.
  **Read more:** [FastAPI: Query parameters and validations](https://fastapi.tiangolo.com/tutorial/query-params-str-validations/)

- **`asyncio.create_task`** — starts a coroutine in the background, so the endpoint can reply at once. The demo uses it to send payments over 30 seconds while the page is already asking for the status.
  **Seen in:** `compare` in `demo.py`.
  **Read more:** [Python docs: Creating tasks](https://docs.python.org/3/library/asyncio-task.html#creating-tasks)

- **`asyncio.timeout`** — stops the code inside it, with a `TimeoutError`, if it takes too long. Without one, a worker that never starts would keep the demo busy forever.
  **Seen in:** `trickle` in `demo.py`.

- **A `503` after a time limit** — means "I don't know", not "it failed". RabbitMQ may have taken the event just before the API stopped waiting. Trying again is still right, but it can send the event twice. The API makes a new ID each time, so the receiver can't spot this repeat.
  **Seen in:** `PUBLISH_TIMEOUT` in `main.py`.
  **Read more:** [Stripe: Idempotent requests](https://docs.stripe.com/api/idempotent_requests), where the sender picks the ID
- **Strict mode** — Pydantic normally converts values that look close enough: `true` becomes 1, and `"1000"` becomes 1000. With `strict=True` it refuses them, which is safer for money.
  **Seen in:** `cents` in `receiver.py`.
  **Read more:** [Pydantic: Strict mode](https://docs.pydantic.dev/latest/concepts/strict_mode/)
- **Time limit on a lock** — a run blocks other runs until it finishes. If it can never finish, it would block them forever, so after a while the next run may take over. The limit has to be longer than the slowest normal run.
  **Seen in:** `RUN_LIMIT` in `demo.py`.
