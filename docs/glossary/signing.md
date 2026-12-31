# Signing

How the receiver can tell that an event really came from this service.

- **Webhook signature** — a short code sent with each event. Only someone who knows the secret can make the right one, so a made-up payment is refused.

- **Shared secret** — a random value that only the worker and the receiver know. It is never sent with the event.

- **HMAC** — a way to mix a secret key with a message to get a short code. The same key and message always give the same code. Change either, and the code is completely different.
  **Read more:** [Python: hmac](https://docs.python.org/3/library/hmac.html)

- **SHA-256** — the hash function used inside the HMAC. A hash turns data of any size into a fixed-size value that can't be turned back.
  **Read more:** [Python: hashlib](https://docs.python.org/3/library/hashlib.html)

- **Base64** — a way to write any bytes as plain letters, digits and a few symbols, so they can go in a header. It isn't encryption: anyone can decode it.
  **Read more:** [MDN: Base64](https://developer.mozilla.org/en-US/docs/Glossary/Base64)

- **What gets signed** — the event ID, the time and the body, joined with dots. Changing any of them, such as the amount, makes the signature wrong.

- **Standard Webhooks** — a public specification for webhook headers and signatures. Following it means receivers can use existing libraries to check our events.
  **Read more:** [Standard Webhooks specification](https://github.com/standard-webhooks/standard-webhooks/blob/main/spec/standard-webhooks.md)

- **Replay attack** — copying a real, signed request and sending it again. The signature is still right, so the receiver also checks the time and refuses anything more than 5 minutes old. Changing the time doesn't help, because the time is part of what was signed.
  **Seen in:** `is_valid` in `signing.py`, and its last two examples.
  **Read more:** [Standard Webhooks specification](https://github.com/standard-webhooks/standard-webhooks/blob/main/spec/standard-webhooks.md)

- **`compare_digest`** — compares two values without giving away how much of a wrong guess was right. A plain `==` can stop at the first difference, and that tiny time gap could help someone guess the signature.
  **Seen in:** the last line of `is_valid`.
  **Read more:** [Python: hmac.compare_digest](https://docs.python.org/3/library/hmac.html#hmac.compare_digest)

- **New signature for each try** — the receiver refuses a time more than 5 minutes old, so a saved signature would be too old by a later retry. The worker makes a new time and signature for each try, and only the event ID stays the same.
  **Seen in:** the top of `deliver` in `worker.py`.

- **401 for a bad signature** — "I can't tell who you are". The worker doesn't retry it, because sending the same thing again won't help, so the event goes straight to `events.dead`. If the worker and receiver have different secrets, every event ends up there.
  **Seen in:** `check_signature` in `receiver.py`.
  **Read more:** [MDN: 401 Unauthorized](https://developer.mozilla.org/en-US/docs/Web/HTTP/Reference/Status/401)

- **`Depends`** — tells FastAPI to run another function before the route. If that function raises an error, the route never runs.
  **Seen in:** `Depends(check_signature)` in `receiver.py`.
  **Read more:** [FastAPI: Dependencies in route decorators](https://fastapi.tiangolo.com/tutorial/dependencies/dependencies-in-path-operation-decorators/)

- **How a signature is checked** — the receiver never unlocks or decodes the signature it was sent. It makes its own from the secret and the body that arrived, then compares the two. A changed body gives a different signature, so they don't match.
  **Seen in:** the last two lines of `is_valid` in `signing.py`.
