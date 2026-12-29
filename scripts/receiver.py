from typing import Annotated, Any

from fastapi import FastAPI, Header
import asyncio

app = FastAPI()


@app.post("/webhook")
async def receive(event: dict[str, Any], webhook_id: Annotated[str, Header()]) -> dict[str, str]:
    print(webhook_id, event)
    await asyncio.sleep(5)
    return {"status": "received"}