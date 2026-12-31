"""The demo: send payments, crash the worker, and watch the balance."""

import asyncio
import os
import subprocess
import sys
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
    QUEUE_NAME,
    RETRY_DELAYS,
    declare_queues,
    wait_queue_name,
)
from webhook_relay.ledger import balance

PAYMENT = b'{"type": "payment.received", "data": {"customer": "Asha", "cents": 100}}'

WEB_ORIGIN = "https://akshargoyal.github.io"

RUNS_QUEUE = "demo.runs"
RUNS_PER_DAY = 50
ONE_DAY = 24 * 60 * 60 * 1000  # RabbitMQ counts in milliseconds


def start_worker(port: int, prefetch: int) -> subprocess.Popen:
    """Start the real worker, holding at most prefetch payments at a time.

    Preconditions:
        - this app is listening on port
        - RABBITMQ_URL and WEBHOOK_SECRET are set in the environment
    """
    env = os.environ | {
        "RECEIVER_URL": f"http://127.0.0.1:{port}/webhook",
        "PREFETCH": str(prefetch),
    }
    return subprocess.Popen([sys.executable, "-m", "webhook_relay.worker"], env=env)


async def clear_queues(channel: AbstractChannel) -> None:
    """Remove payments left over from before the app restarted."""
    wait_queues = [wait_queue_name(delay) for delay in RETRY_DELAYS]
    for name in [QUEUE_NAME, *wait_queues]:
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
    connection = await aio_pika.connect_robust(os.environ["RABBITMQ_URL"])
    async with connection, receiver.lifespan(receiver.app):
        app.state.channel = await connection.channel()
        await declare_queues(app.state.channel)
        await clear_queues(app.state.channel)
        await app.state.channel.declare_queue(
            RUNS_QUEUE,
            durable=True,
            arguments={
                "x-max-length": RUNS_PER_DAY,
                "x-overflow": "reject-publish",
                "x-message-ttl": ONE_DAY,
            },
        )
        yield
        if app.state.worker is not None:
            app.state.worker.kill()
            app.state.worker.wait()


app = FastAPI(lifespan=lifespan)
app.add_middleware(
    CORSMiddleware, allow_origins=[WEB_ORIGIN], allow_methods=["GET", "POST"]
)


@app.middleware("http")
async def reply_late(
    request: Request, call_next: Callable[[Request], Awaitable[Response]]
) -> Response:
    """Count accepted deliveries, and slow them down so that people can follow."""
    response = await call_next(request)
    accepted = response.status_code == HTTPStatus.OK
    if request.url.path == "/webhook" and accepted:
        app.state.received += 1
        await asyncio.sleep(0.2)
    return response


async def publish_payment() -> None:
    """Put one payment of $1 on the queue."""
    message = aio_pika.Message(
        PAYMENT,
        message_id=str(uuid.uuid4()),
        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
    )
    await app.state.channel.default_exchange.publish(message, routing_key=QUEUE_NAME)


def count_saved() -> int:
    """Return how many payments are in the ledger."""
    return balance(receiver.app.state.db, "Asha") // 100


async def use_daily_run() -> None:
    """Take one of today's runs, or refuse if none are left."""
    message = aio_pika.Message(b"run", delivery_mode=aio_pika.DeliveryMode.PERSISTENT)
    try:
        await app.state.channel.default_exchange.publish(
            message, routing_key=RUNS_QUEUE
        )
    except DeliveryError as exc:
        raise HTTPException(
            HTTPStatus.TOO_MANY_REQUESTS, "No runs left today. Try again tomorrow."
        ) from exc


@app.post("/runs", status_code=HTTPStatus.ACCEPTED)
async def send_payments(
    request: Request, prefetch: Annotated[int, Query(ge=1, le=20)] = 5
) -> dict[str, int]:
    """Put 200 payments of $1 on the queue, and start a worker with this limit."""
    if app.state.sent > count_saved():
        raise HTTPException(HTTPStatus.CONFLICT, "A run is still going.")
    app.state.sent += 200
    try:
        await use_daily_run()
    except Exception:
        app.state.sent -= 200
        raise
    if app.state.worker is not None:
        app.state.worker.kill()
        app.state.worker.wait()
    app.state.prefetch = prefetch
    app.state.worker = start_worker(request.scope["server"][1], prefetch)
    await asyncio.gather(*(publish_payment() for _ in range(200)))
    return {"sent": app.state.sent}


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
        app.state.worker = start_worker(port, app.state.prefetch)
    return {"exit_code": exit_code}


@app.get("/status")
async def show_status() -> dict[str, int | bool]:
    """Return the numbers the page shows."""
    cents = balance(receiver.app.state.db, "Asha")
    saved = count_saved()
    worker = app.state.worker
    return {
        "sent": app.state.sent,
        "waiting": max(0, app.state.sent - saved),
        "repeats": max(0, app.state.received - saved),
        "cents": cents,
        "prefetch": app.state.prefetch,
        "worker_running": worker is not None and worker.poll() is None,
    }


app.mount("/", receiver.app)
