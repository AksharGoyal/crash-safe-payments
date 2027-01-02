# Testing

How this project checks its own code.

- **Test** — a function that sets up a situation, runs the code and checks the result. pytest runs every function whose name starts with `test_`.
  **Seen in:** `tests/test_deliver.py`.

- **`assert`** — "this must be true". If it isn't, the test fails and pytest shows the values it compared.
  **Seen in:** `assert deliver_to(receiver) is False`.

- **HTTP transport** — the part of an HTTP client that sends the request and brings back the response. The rest of the client only builds the request.
  **Seen in:** `httpx.AsyncClient(transport=...)` in the tests.

- **Mock transport** — a transport with no networking. It hands the request to a function you write and returns that function's reply, so a test can choose any answer, such as a 422.
  **Seen in:** `httpx.MockTransport(receiver)`.
  **Read more:** [HTTPX: Transports](https://www.python-httpx.org/advanced/transports/)

- **`.test` addresses** — names reserved for testing that never belong to a real site.
  **Seen in:** `http://receiver.test/webhook`.

- **Checking that a test can fail** — break the code on purpose and run the test. If it still passes, it isn't checking what you think.
  **Seen in:** removing `response.raise_for_status()` from `deliver` makes the 422 test fail.

- **Fixture** — a function that prepares something a test needs. The test asks for it by using its name as a parameter. With `yield`, whatever comes after runs as clean-up once the test ends.
  **Seen in:** `tests/conftest.py`, whose fixtures every test in the folder can use.
  **Read more:** [pytest: How to use fixtures](https://docs.pytest.org/en/stable/how-to/fixtures.html)

- **Testcontainers** — a library that starts a Docker container for a test and removes it afterwards, so the test gets a clean, real RabbitMQ and never touches yours.
  **Seen in:** the `rabbitmq_url` fixture.

- **Crash test** — kill a program at the worst moment on purpose and check that nothing is lost.
  **Seen in:** `tests/test_worker_crash.py`.

- **Flaky test** — one that passes or fails without the code changing, often because it assumes something finishes quickly. Wait for the event itself, with a generous limit.
  **Seen in:** `received.get(timeout=10)`, which returns as soon as the event arrives.

- **Subprocess** — another program started from your code. The crash test runs the worker this way, so it can kill the worker without stopping itself.
  **Seen in:** the `start_worker` fixture.

- **Background thread** — runs a function while the rest of the program carries on. The pretend receiver needs one because `serve_forever()` never returns until it is told to stop.
  **Seen in:** the `receiver_url` fixture.

- **Continuous integration (CI)** — a service that runs every check on a clean machine for each pull request. Local hooks can be skipped or never installed; CI can't be forgotten.
  **Seen in:** `.github/workflows/checks.yml`, run by GitHub Actions.

- **`uv sync --locked`** — installs exactly the versions in `uv.lock`, and fails if that file is out of date instead of quietly changing it.
  **Seen in:** the install step in `checks.yml`.

- **Two tests with one name** — Python keeps only the last function with a given name, so the earlier test never runs and nothing fails. Ruff reports it as `F811`.
  **Seen in:** two copies of `test_deliver_returns_false_when_receiver_is_down` in an early version of `tests/test_deliver.py`.

- **Scripted replies** — a list of answers the fake receiver works through, so a test can say "refuse the first time, accept the second".
  **Seen in:** the `replies` fixture and `replies.put(503)` in `tests/test_retry.py`.

- **`AsyncMock`** — a stand-in object from Python's standard library. Anything called on it does nothing except record the call, and can be awaited. It lets a test ask "which queue was this sent to?" without running RabbitMQ.
  **Seen in:** `tests/test_handle.py`, with a fake channel and a fake message.
  **Read more:** [Python: AsyncMock](https://docs.python.org/3/library/unittest.mock.html#unittest.mock.AsyncMock)

- **Choosing the fake reply** — `handle_reply(503, ...)` passes `503` into `MockTransport`, which answers every request with it. No receiver is running and nothing goes over the network.
  **Seen in:** `lambda request: httpx.Response(status)` in `tests/test_handle.py`.

- **`call_args` is `None`** — a mock that was never called has no call to look at, so `publish.call_args.args` fails with `'NoneType' object has no attribute 'args'`. To check that nothing was sent, use `publish.assert_not_awaited()`.
  **Seen in:** `test_accepted_event_is_only_acked`.

- **`assert_awaited_once()`** — a check built into `AsyncMock`. It passes if the fake method was awaited exactly once, and fails the test if it was never awaited or awaited twice.
  **Seen in:** `message.ack.assert_awaited_once()`: the original event was acked once.

- **Overriding a fixture** — a test file can define a fixture with the same name as one in `conftest.py`, and tests in that file use theirs instead. It changes one setting without copying the rest.
  **Seen in:** a shorter `reply_time` for the 200-event crash test.

- **"fixture ... not found"** — pytest only treats a function as a fixture if `@pytest.fixture` is directly above it. Without that line, every test that needs it stops with this error.
  **Seen in:** `receiver_url` losing its decorator while `conftest.py` was being edited.

- **A passing test that proves too little** — the first `record_payment` test used only one event, so it still passed when every payment was saved under the same wrong ID. Testing a second, different event caught it.

- **Deprecation warning** — a library saying "this still works, but will be removed later". It isn't a failure. The file path in the warning shows whose code has to change.
  **Seen in:** the end of a full test run. Those come from testcontainers, the library that starts RabbitMQ for the tests.
  **Read more:** [pytest: Capturing warnings](https://docs.pytest.org/en/stable/how-to/capture-warnings.html)

- **Testing a refusal** — checking that something wrong is refused, not only that something right works. Check the result as well as the reply: a refused payment must also leave the balance unchanged.
  **Seen in:** `test_changed_payment_is_refused` in `test_receiver.py`.

- **Proving the test reached the hard case** — a crash test is only useful if the crash caused a repeat. So it also checks that more than 200 requests arrived. Without that, it could pass on a run where nothing went wrong.
  **Seen in:** `assert len(arrived) > len(sent)` in `test_balance_after_crash.py`.

- **Stop politely before reading the result** — the second worker is stopped with `terminate()`, so it finishes the payments it holds. Reading the balance earlier could miss a repeat that is still on its way.
  **Seen in:** the end of `test_balance_after_crash.py`.

- **RabbitMQ in CI** — GitHub's Linux machines come with Docker, so the tests start their own temporary RabbitMQ there, just as they do on a laptop. The workflow needs no RabbitMQ setup, and the tests use made-up passwords and secrets.
  **Seen in:** the `rabbitmq_url` fixture in `conftest.py`, and `uv run pytest` in `checks.yml`.

- **Testing the order of two steps** — checking that both steps happened doesn't show which came first. Make the first one fail, then check that the second never ran.
  **Seen in:** `test_event_is_not_acked_if_its_copy_was_not_queued`.
- **`parametrize`** — runs one test several times with different inputs, and reports each as its own test.
  **Seen in:** `test_wrong_amount_is_refused`.
  **Read more:** [pytest: Parametrizing tests](https://docs.pytest.org/en/stable/how-to/parametrize.html)
