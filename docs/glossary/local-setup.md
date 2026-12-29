# Local setup

Running RabbitMQ and the service on your own machine.

## Docker Compose

- **Pinned image tag** — `rabbitmq:4.4.2-management-alpine` names one exact version, so everyone runs the same broker. A looser tag such as `4-management-alpine` moves to newer versions over time. `management` adds the web page; `alpine` is a small Linux base.
  **Seen in:** `image:` in `compose.yml`.

- **Named volume** — storage Docker keeps outside the container. Queues and messages survive `docker compose down`; `docker compose down -v` deletes them.
  **Seen in:** `rabbitmq-data:/var/lib/rabbitmq` in `compose.yml`.

- **First-start settings** — RabbitMQ creates its user only when its data folder is empty. Changing the username or password later has no effect on an existing volume.
  **Seen in:** `RABBITMQ_DEFAULT_USER` and `RABBITMQ_DEFAULT_PASS` in `compose.yml`.

- **Fixed hostname** — RabbitMQ stores its data under a name based on the machine's hostname. A container gets a random one unless you set it, so a new container could ignore the old data.
  **Seen in:** `hostname: rabbitmq` in `compose.yml`.

- **Health check** — a command Docker runs repeatedly to learn whether a service is *ready*, not just started. `docker compose up --wait` returns only once it passes.
  **Seen in:** `rabbitmq-diagnostics -q ping` in `compose.yml`.

## Ports and addresses

- **Port mapping** — `127.0.0.1:5672:5672` connects a port on your machine to one in the container. The `127.0.0.1` part means only your own machine can reach it; without it, others on the network might.
  **Seen in:** `ports:` in `compose.yml`. 5672 is for messages, 15672 for the management page.

- **`localhost` vs service name** — `localhost` always means "this machine", and each container counts as its own machine. A program on your laptop uses `localhost`; one inside Compose would use the service name, `rabbitmq`.
  **Seen in:** `RABBITMQ_URL`, which uses `localhost` because the API and worker run outside Docker.

## Settings

- **Environment variables and `.env`** — settings kept outside the code, so passwords stay out of git. `.env` holds your own values and is ignored by git; `.env.example` is the committed template.
  **Seen in:** `uv run --env-file .env ...`.

- **The shell wins over `.env`** — a variable already exported in your terminal beats the one in the file. If a changed value seems to be ignored, run `unset NAME` and try again.
  **Seen in:** an old exported `RABBITMQ_URL` causing `ACCESS_REFUSED` after the login was changed.
