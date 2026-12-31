# Glossary

Plain-language explanations of the terms used in this project. No prior knowledge assumed. Each entry says what the thing is, why you would care, and **Seen in:** where to find it in this repo. Some also have a **Read more:** link to a good source.

## Topics

Read in this order if you are new; each page builds on the ones before it.

- [Message queues](message-queues.md) — how an event waits in RabbitMQ and reaches the worker: queues, push delivery, acks and prefetch.
- [Reliable delivery](reliable-delivery.md) — what can go wrong and what the service promises: failures, duplicates and event IDs.
- [Ledger](ledger.md) — how the receiver saves payments and counts each one only once.
- [Signing](signing.md) — how the receiver knows that an event really came from this service.
- [Stopping safely](shutdown.md) — signals, graceful shutdown and deadlines.
- [API and async Python](api-and-async.md) — status codes, startup and shutdown of the app, tasks and the event loop.
- [Testing](testing.md) — tests, assertions and pretend receivers.
- [Local setup](local-setup.md) — Docker Compose, ports, volumes and environment variables.
