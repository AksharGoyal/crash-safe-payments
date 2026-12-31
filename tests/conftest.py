import asyncio
import os
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from queue import Queue

import aio_pika
import pytest
from testcontainers.community.rabbitmq import RabbitMqContainer

from webhook_relay.broker import QUEUE_NAME


@pytest.fixture
def rabbitmq_url():
    """Start a temporary RabbitMQ, separate from the one in compose.yml."""
    with RabbitMqContainer("rabbitmq:4.4.2-management-alpine") as broker:
        host = broker.get_container_host_ip()
        port = broker.get_exposed_port(5672)
        yield f"amqp://guest:guest@{host}:{port}/"


@pytest.fixture
def publish(rabbitmq_url):
    """Return a function that puts one event on the queue."""

    async def send(event_id: str, body: bytes) -> None:
        async with await aio_pika.connect(rabbitmq_url) as connection:
            channel = await connection.channel()
            await channel.declare_queue(QUEUE_NAME, durable=True)
            message = aio_pika.Message(body, message_id=event_id)
            await channel.default_exchange.publish(message, QUEUE_NAME)

    return lambda event_id, body=b"{}": asyncio.run(send(event_id, body))


@pytest.fixture
def reply_time():
    """Seconds the receiver takes to reply. A test file can override it."""
    return 2


@pytest.fixture
def received():
    """IDs of the events the receiver got, in order."""
    return Queue()


@pytest.fixture
def replies():
    """Status codes for the receiver to send, in order; 200 when empty."""
    return Queue()


@pytest.fixture
def receiver_url(received, replies, reply_time):
    """Start a receiver that takes reply_time seconds to reply."""

    class Receiver(BaseHTTPRequestHandler):
        def do_POST(self):
            received.put(self.headers["webhook-id"])
            time.sleep(reply_time)
            self.send_response(200 if replies.empty() else replies.get())
            self.end_headers()

    server = ThreadingHTTPServer(("127.0.0.1", 0), Receiver)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}/webhook"
    server.shutdown()
    server.server_close()


@pytest.fixture
def start_worker(rabbitmq_url, receiver_url):
    """Return a function that starts a worker; stop them all afterwards."""
    env = os.environ | {
        "RABBITMQ_URL": rabbitmq_url,
        "RECEIVER_URL": receiver_url,
        "WEBHOOK_SECRET": "whsec_" + "a" * 32,
    }
    workers = []

    def start() -> subprocess.Popen:
        command = [sys.executable, "-m", "webhook_relay.worker"]
        worker = subprocess.Popen(command, env=env)
        workers.append(worker)
        return worker

    yield start
    for worker in workers:
        worker.kill()
        worker.wait()
