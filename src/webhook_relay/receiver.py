"""The receiver: a web app that saves each payment in the ledger."""

import os
import time
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from http import HTTPStatus
from typing import Annotated, Literal

from fastapi import Depends, FastAPI, Header, HTTPException, Request
from pydantic import BaseModel, Field

from webhook_relay.ledger import balance, open_ledger, record_payment
from webhook_relay.signing import is_valid

MAX_CENTS = 100_000_000  # $1 million


class Payment(BaseModel):
    customer: str
    # strict refuses true, "1000" and 1000.0 instead of converting them
    cents: int = Field(gt=0, le=MAX_CENTS, strict=True)


class PaymentEvent(BaseModel):
    type: Literal["payment.received"]
    data: Payment


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None]:
    """Keep the ledger open for as long as the receiver runs.

    Preconditions:
        - WEBHOOK_SECRET is set in the environment
    """
    app.state.secret = os.environ["WEBHOOK_SECRET"]
    app.state.db = open_ledger(os.environ.get("LEDGER_PATH", "ledger.db"))
    yield
    app.state.db.close()


app = FastAPI(lifespan=lifespan)


async def check_signature(
    request: Request,
    webhook_id: Annotated[str, Header()],
    webhook_timestamp: Annotated[int, Header()],
    webhook_signature: Annotated[str, Header()],
) -> None:
    """Refuse a request with a wrong or old signature."""
    body = await request.body()
    if not is_valid(
        app.state.secret,
        webhook_id,
        webhook_timestamp,
        body,
        webhook_signature,
        now=time.time(),
    ):
        raise HTTPException(
            status_code=HTTPStatus.UNAUTHORIZED, detail="Wrong or old signature."
        )


@app.post(
    "/webhook",
    dependencies=[Depends(check_signature)],
    responses={HTTPStatus.UNAUTHORIZED: {}},
)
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
