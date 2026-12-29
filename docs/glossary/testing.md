# Testing

How this project checks its own code without a real receiver.

- **Test** — a function that sets up a situation, runs the code and checks the result. pytest runs every function whose name starts with `test_`.
  **Seen in:** `tests/test_deliver.py`.

- **`assert`** — "this must be true". If it isn't, the test fails and pytest shows the values it compared.
  **Seen in:** `assert deliver_to(receiver) is False`.

- **HTTP transport** — the part of an HTTP client that sends the request and brings back the response. The rest of the client only builds the request.
  **Seen in:** `httpx.AsyncClient(transport=...)` in the tests.

- **Mock transport** — a transport with no networking. It hands the request to a function you write and returns that function's reply, so a test can choose any answer, such as a 422.
  **Seen in:** `httpx.MockTransport(receiver)`.

- **`.test` addresses** — names reserved for testing that never belong to a real site.
  **Seen in:** `http://receiver.test/webhook`.

- **Checking that a test can fail** — break the code on purpose and run the test. If it still passes, it isn't checking what you think.
  **Seen in:** removing `response.raise_for_status()` from `deliver` makes the 422 test fail.
