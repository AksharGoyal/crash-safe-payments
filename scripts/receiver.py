"""A stand-in receiver for trying the service locally."""

import asyncio
from typing import Annotated, Any

from fastapi import FastAPI, Header

app = FastAPI()


@app.post("/webhook")
async def receive(
    event: dict[str, Any], webhook_id: Annotated[str, Header()]
) -> dict[str, str]:
    """Stand in for a real receiver: print the event, then reply after 5 seconds.

    The delay leaves time to stop the worker in the middle of a delivery.
    """
    print(webhook_id, event)
    await asyncio.sleep(5)
    return {"status": "received"}
