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
  **Read more:** [The Twelve-Factor App: Config](https://12factor.net/config)

- **The shell wins over `.env`** — a variable already exported in your terminal beats the one in the file. If a changed value seems to be ignored, run `unset NAME` and try again.
  **Seen in:** an old exported `RABBITMQ_URL` causing `ACCESS_REFUSED` after the login was changed.

- **Pre-commit hook** — a script Git runs before each commit. If a check fails, the commit is stopped. It lives in the `.git` folder, which isn't shared, so everyone turns it on once with `pre-commit install`.
  **Seen in:** `.pre-commit-config.yaml`, which lists the checks.

- **`pass_filenames`** — whether pre-commit gives a check only the changed files. Ruff can work that way. ty can't, because a change in one file can cause an error in another.
  **Seen in:** `pass_filenames: false` on the `ty` hook.

- **`docker compose exec`** — runs a command inside a container that is already running. The first word after it is the service name from `compose.yml`; the rest is the command.
  **Seen in:** `docker compose exec rabbitmq rabbitmqctl list_queues name messages`.

- **`rabbitmqctl`** — RabbitMQ's own command-line tool, included in the container. `rabbitmqctl help` lists what it can do. Take care with `purge_queue`, which deletes every message in a queue.
  **Seen in:** checking the queues and their settings without opening the dashboard.

- **Restart after a code change** — a running Python program keeps the code it started with. `fastapi dev` restarts itself when a file changes, but the worker doesn't, so stop it with Ctrl+C and start it again.

- **`\;` after pasting a command** — some zsh setups add a backslash before special characters when you paste a web address. `;` normally ends a command, but `\;` is plain text, so the address becomes `/runs;` and everything after it is passed to the same `curl`. Putting a space after the address, as in `/runs && sleep 2`, avoids it.
  **Seen in:** the "Try a crash" commands in the README.

- **RabbitMQ vs LavinMQ** — two different brokers that both speak AMQP, so the same client code can connect to either. They don't support exactly the same features, so test against the one you'll run. CloudAMQP hosts both: its free Little Lemur plan is RabbitMQ, and its free Loyal Lemming plan is LavinMQ.
  **Seen in:** choosing a plan for the hosted demo.
  **Read more:** [CloudAMQP: Plans](https://www.cloudamqp.com/plans.html)

- **Secrets on a host** — the deploy tool doesn't upload the local settings file, so the host gets its settings separately. Typing a secret into a hidden prompt, or piping it from the program that made it, keeps it out of the terminal's history. A setting has to exist before the first deploy if the app needs it to start.
  **Seen in:** `fastapi cloud env set --secret`.
  **Read more:** [FastAPI: Deploy to FastAPI Cloud](https://fastapi.tiangolo.com/deployment/fastapicloud/)

- **Flags on the deploy commands** — `--name` sets the app's name. `--link` saves the app's ID in this folder, so later commands know which app you mean. `--secret` hides a setting's value after it is saved. `--no-redeploy` saves a setting without deploying again. `--value-stdin` takes the value from the command before the `|`.
  **Seen in:** `fastapi cloud apps create` and `fastapi cloud env set`.

- **Replicas** — copies of your app that the host runs at the same time, adding more when it gets busy. Each copy has its own memory. The demo keeps its ledger in memory and starts its own worker, so it must run as a single copy, or two people could see different balances.
  **Seen in:** the maximum of 1 replica set for the hosted demo.
  **Read more:** [FastAPI Cloud: Autoscaling](https://fastapicloud.com/docs/advanced-features/autoscaling)

- **Pager** — a program, usually `less`, that shows long output one screen at a time. `(END)` means you are at the end. Press `q` to leave. `gh` can open one even when there is nothing to show; adding `| cat` to a command avoids it.
  **Seen in:** the `gh api` commands that turn on Dependabot alerts.
