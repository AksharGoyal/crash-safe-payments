"""The receiver: a web app that saves each payment in the ledger."""

import os
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Annotated, Literal

from fastapi import FastAPI, Header
from pydantic import BaseModel, Field

from webhook_relay.ledger import balance, open_ledger, record_payment


class Payment(BaseModel):
    customer: str
    cents: int = Field(gt=0)


class PaymentEvent(BaseModel):
    type: Literal["payment.received"]
    data: Payment


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None]:
    """Keep the ledger open for as long as the receiver runs."""
    app.state.db = open_ledger(os.environ.get("LEDGER_PATH", "ledger.db"))
    yield
    app.state.db.close()


app = FastAPI(lifespan=lifespan)


@app.post("/webhook")
async def receive(
    event: PaymentEvent, webhook_id: Annotated[str, Header()]
) -> dict[str, str]:
    """Save the payment, or skip it if this event was already saved."""
    is_new = record_payment(
        app.state.db, webhook_id, event.data.customer, event.data.cents
    )
    return {"status": "saved" if is_new else "repeat"}


@app.get("/balances/{customer}")
async def show_balance(customer: str) -> dict[str, int]:
    """Return the customer's balance in cents."""
    return {"cents": balance(app.state.db, customer)}
