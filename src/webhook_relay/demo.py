"""The demo: send payments, crash the worker, and watch the balance."""

import asyncio
import os
import random
import statistics
import subprocess
import sys
import tempfile
import time
import uuid
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from http import HTTPStatus
from typing import Annotated

import aio_pika
from aio_pika.abc import AbstractChannel
from aio_pika.exceptions import DeliveryError
from fastapi import FastAPI, HTTPException, Query, Request, Response
from fastapi.middleware.cors import CORSMiddleware

from webhook_relay import receiver
from webhook_relay.broker import (
    DEAD_LETTER_QUEUE,
    QUEUE_NAME,
    RETRY_DELAYS,
    declare_queues,
    wait_queue_name,
)
from webhook_relay.ledger import balance

PAYMENT = b'{"type": "payment.received", "data": {"customer": "Asha", "cents": 100}}'
BROKEN_PAYMENT = b'{"type": "payment.received", "data": {"cents": "a lot"}}'
OFFLINE_SECONDS = 5  # less than the first retry wait, so one retry is enough

WEB_ORIGIN = "https://akshargoyal.github.io"

COMPARED_PAYMENTS = 40

DAILY_QUEUE = "demo.payments"  # holds one byte for each payment sent today
PAYMENTS_PER_DAY = 10_000
ONE_DAY = 24 * 60 * 60 * 1000  # RabbitMQ counts in milliseconds


def start_worker(port: int, prefetch: int, pull: bool) -> subprocess.Popen:
    """Start the real worker, or the one that pulls, as a separate program.

    The real worker holds at most prefetch payments at a time.

    Preconditions:
        - this app is listening on port
        - RABBITMQ_URL and WEBHOOK_SECRET are set in the environment
    """
    env = os.environ | {
        "RECEIVER_URL": f"http://127.0.0.1:{port}/webhook",
        "PREFETCH": str(prefetch),
    }
    module = "webhook_relay.pull_worker" if pull else "webhook_relay.worker"
    return subprocess.Popen(
        [sys.executable, "-m", module], env=env, stdout=app.state.empty_asks
    )


async def clear_queues(channel: AbstractChannel) -> None:
    """Remove payments left over from before the app restarted, failed ones too."""
    wait_queues = [wait_queue_name(delay) for delay in RETRY_DELAYS]
    for name in [QUEUE_NAME, *wait_queues, DEAD_LETTER_QUEUE]:
        queue = await channel.get_queue(name)
        await queue.purge()


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None]:
    """Keep RabbitMQ and the ledger open, and stop the worker at the end.

    Preconditions:
        - RABBITMQ_URL and WEBHOOK_SECRET are set in the environment
    """
    app.state.worker = None
    app.state.prefetch = 5
    app.state.sent = 0
    app.state.received = 0
    app.state.count = 0  # payments in this run
    app.state.arriving = 0  # payments of this run that aren't on the queue yet
    app.state.comparing = False
    app.state.pull = False
    app.state.trickle = None
    app.state.published = {}  # when each payment went on the queue
    app.state.waits = []  # how long each payment waited, in seconds
    app.state.replies = {}  # the last reply to each payment of this run
    app.state.offline_until = 0
    connection = await aio_pika.connect_robust(os.environ["RABBITMQ_URL"])
    async with connection, receiver.lifespan(receiver.app):
        with tempfile.TemporaryFile("ab") as app.state.empty_asks:
            app.state.channel = await connection.channel()
            await declare_queues(app.state.channel)
            await clear_queues(app.state.channel)
            await app.state.channel.declare_queue(
                DAILY_QUEUE,
                durable=True,
                arguments={
                    "x-max-length-bytes": PAYMENTS_PER_DAY,
                    "x-overflow": "reject-publish",
                    "x-message-ttl": ONE_DAY,
                },
            )
            yield
            if app.state.trickle is not None:
                app.state.trickle.cancel()
            if app.state.worker is not None:
                app.state.worker.kill()
                app.state.worker.wait()


app = FastAPI(lifespan=lifespan)
app.add_middleware(
    CORSMiddleware, allow_origins=[WEB_ORIGIN], allow_methods=["GET", "POST"]
)


@app.middleware("http")
async def handle_delivery(
    request: Request, call_next: Callable[[Request], Awaitable[Response]]
) -> Response:
    """Refuse deliveries while the ledger is offline, and note every reply.

    The short wait slows each delivery down so that people can follow. Requests
    that aren't deliveries of this run's payments are left alone.
    """
    event_id = request.headers.get("webhook-id")
    if request.url.path != "/webhook" or event_id not in app.state.replies:
        return await call_next(request)
    if event_id in app.state.published:  # its first delivery
        app.state.waits.append(time.monotonic() - app.state.published.pop(event_id))
    if time.monotonic() < app.state.offline_until:
        response = Response(status_code=HTTPStatus.SERVICE_UNAVAILABLE)
    else:
        response = await call_next(request)
    if response.status_code == HTTPStatus.OK:
        app.state.received += 1
    if app.state.replies[event_id] != HTTPStatus.OK:  # a saved payment stays saved
        app.state.replies[event_id] = response.status_code
    await asyncio.sleep(0.2)
    return response


async def publish_payment(body: bytes) -> None:
    """Put one payment on the queue, and remember its ID."""
    event_id = str(uuid.uuid4())
    app.state.replies[event_id] = None
    app.state.published[event_id] = time.monotonic()
    message = aio_pika.Message(
        body, message_id=event_id, delivery_mode=aio_pika.DeliveryMode.PERSISTENT
    )
    await app.state.channel.default_exchange.publish(message, routing_key=QUEUE_NAME)


def count_saved() -> int:
    """Return how many payments are in the ledger."""
    return balance(receiver.app.state.db, "Asha") // 100


async def use_daily_payments(count: int) -> None:
    """Take count of today's payments, or refuse if too few are left."""
    message = aio_pika.Message(
        b"." * count, delivery_mode=aio_pika.DeliveryMode.PERSISTENT
    )
    try:
        await app.state.channel.default_exchange.publish(
            message, routing_key=DAILY_QUEUE
        )
    except DeliveryError as exc:
        raise HTTPException(
            HTTPStatus.TOO_MANY_REQUESTS, "No payments left today. Try again tomorrow."
        ) from exc


async def start_run(port: int, count: int, prefetch: int, pull: bool = False) -> None:
    """Check both limits, then start a new worker for a run of count payments."""
    if app.state.sent > count_saved():
        raise HTTPException(HTTPStatus.CONFLICT, "A run is still going.")
    app.state.sent += count
    try:
        await use_daily_payments(count)
    except Exception:
        app.state.sent -= count
        raise
    if app.state.worker is not None:
        app.state.worker.kill()
        app.state.worker.wait()
    app.state.count = count
    app.state.prefetch = prefetch
    app.state.pull = pull
    app.state.replies = {}
    app.state.published = {}
    app.state.waits = []
    app.state.offline_until = 0
    app.state.empty_asks.truncate(0)
    app.state.worker = start_worker(port, prefetch, pull)


@app.post("/runs", status_code=HTTPStatus.ACCEPTED)
async def send_payments(
    request: Request,
    count: Annotated[int, Query(ge=50, le=1000)] = 200,
    prefetch: Annotated[int, Query(ge=1, le=20)] = 5,
    broken: bool = False,
) -> dict[str, int]:
    """Put count payments of $1 on the queue, and start a worker with this limit.

    If broken is true, add a payment that the ledger can't accept.
    """
    await start_run(request.scope["server"][1], count, prefetch)
    app.state.comparing = False
    bodies = [PAYMENT] * count
    if broken:
        bodies.insert(count // 4, BROKEN_PAYMENT)
    await asyncio.gather(*(publish_payment(body) for body in bodies))
    return {"sent": app.state.sent}


@app.post("/comparisons", status_code=HTTPStatus.ACCEPTED)
async def compare(request: Request, pull: bool = False) -> dict[str, int]:
    """Send 40 payments one by one, to a worker that pulls or one that is pushed to."""
    prefetch = 1 if pull else 5
    await start_run(request.scope["server"][1], COMPARED_PAYMENTS, prefetch, pull)
    app.state.comparing = True
    app.state.arriving = COMPARED_PAYMENTS
    app.state.trickle = asyncio.create_task(trickle())
    return {"sent": app.state.sent}


async def trickle() -> None:
    """Publish this run's payments with random pauses, once the worker is ready."""
    gaps = random.Random(40)  # the same pauses every time, for a fair comparison
    try:
        async with asyncio.timeout(30):
            while not await worker_is_ready():
                await asyncio.sleep(0.1)
        while app.state.arriving:
            await asyncio.sleep(gaps.uniform(0, 1))
            await publish_payment(PAYMENT)
            app.state.arriving -= 1
    finally:  # if publishing fails, don't wait for payments that will never come
        app.state.sent -= app.state.arriving
        app.state.arriving = 0


async def worker_is_ready() -> bool:
    """Return whether the worker has started to take payments."""
    if app.state.pull:
        return count_empty_asks() > 0
    queue = await app.state.channel.get_queue(QUEUE_NAME)
    result = await queue.declare()  # asks RabbitMQ again for the current numbers
    return bool(result.consumer_count)


def count_empty_asks() -> int:
    """Return how often the pulling worker found no payment: one dot for each."""
    return os.fstat(app.state.empty_asks.fileno()).st_size


@app.post("/crash")
async def crash_worker(request: Request) -> dict[str, int]:
    """Kill the worker, wait two seconds, and start another one."""
    worker = app.state.worker
    if worker is None or worker.poll() is not None:
        raise HTTPException(HTTPStatus.CONFLICT, "No worker is running.")
    worker.kill()
    exit_code = worker.wait()
    await asyncio.sleep(2)
    if app.state.worker is worker:  # a new run may have started one already
        port = request.scope["server"][1]
        app.state.worker = start_worker(port, app.state.prefetch, app.state.pull)
    return {"exit_code": exit_code}


@app.post("/offline")
async def take_ledger_offline() -> dict[str, int]:
    """Make the ledger refuse deliveries for a few seconds, once per run."""
    if app.state.sent <= count_saved():
        raise HTTPException(HTTPStatus.CONFLICT, "No run is going.")
    if app.state.offline_until:
        raise HTTPException(HTTPStatus.CONFLICT, "Already used in this run.")
    app.state.offline_until = time.monotonic() + OFFLINE_SECONDS
    return {"seconds": OFFLINE_SECONDS}


@app.get("/status")
async def show_status() -> dict[str, int | bool]:
    """Return the numbers the page shows."""
    cents = balance(receiver.app.state.db, "Asha")
    saved = count_saved()
    worker = app.state.worker
    replies = list(app.state.replies.values())
    waits = app.state.waits or [0]
    return {
        "sent": app.state.sent,
        "count": app.state.count,
        "arriving": app.state.arriving,
        "waiting": max(0, app.state.sent - saved),
        "retrying": replies.count(HTTPStatus.SERVICE_UNAVAILABLE),
        "failed": replies.count(HTTPStatus.UNPROCESSABLE_CONTENT),
        "repeats": max(0, app.state.received - saved),
        "cents": cents,
        "prefetch": app.state.prefetch,
        "comparing": app.state.comparing,
        "pull": app.state.pull,
        "empty_asks": count_empty_asks(),
        "typical_wait_ms": round(statistics.median(waits) * 1000),
        "longest_wait_ms": round(max(waits) * 1000),
        "ledger_online": time.monotonic() >= app.state.offline_until,
        "worker_running": worker is not None and worker.poll() is None,
    }


app.mount("/", receiver.app)
