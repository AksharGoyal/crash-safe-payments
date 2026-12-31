# Signing

How the receiver can tell that an event really came from this service. This part is still being built.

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
