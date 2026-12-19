"""REST API for crdb-ledger. Run from the repo root with uvicorn."""
import logging
from typing import Annotated
from uuid import UUID

import psycopg
from fastapi import FastAPI, Header, HTTPException, Response
from fastapi.responses import JSONResponse

from db import retryable
from repo import (AccountNotFound, CurrencyMismatch, IdempotencyConflict,
                  InsufficientFunds, transfer)

from . import store
from .models import (AccountIn, AccountOut, TransferDetail, TransferIn,
                     TransferOut)

logger = logging.getLogger("crdb.api")
app = FastAPI(title="crdb-ledger API")


def _json(status: int, detail: str, headers: dict | None = None) -> JSONResponse:
    return JSONResponse(status_code=status, content={"detail": detail}, headers=headers)


# Map transaction/repository errors to HTTP responses in one place.
@app.exception_handler(AccountNotFound)
async def _account_not_found(request, exc):
    return _json(404, str(exc))


@app.exception_handler(InsufficientFunds)
async def _insufficient_funds(request, exc):
    return _json(409, str(exc))


@app.exception_handler(IdempotencyConflict)
async def _idempotency_conflict(request, exc):
    return _json(409, str(exc))


@app.exception_handler(CurrencyMismatch)
async def _currency_mismatch(request, exc):
    return _json(422, str(exc))


async def _db_error(request, exc):
    # run_tx has already used all its retries by the time we get here.
    if retryable(exc):  # serialization failure or connection problem
        return _json(
            503,
            "Database temporarily unavailable. Retry with the same Idempotency-Key.",
            headers={"Retry-After": "1"},
        )
    logger.exception("non-retryable database error")
    return _json(500, "Internal database error")


app.add_exception_handler(psycopg.Error, _db_error)
app.add_exception_handler(OSError, _db_error)


@app.get("/health")
def health():
    store.ping()  # fails with 503 via _db_error if the DB is unreachable
    return {"status": "ok"}


@app.post("/accounts", response_model=AccountOut, status_code=201)
def create_account(body: AccountIn):
    return store.create_account(body.account_name, body.currency_code,
                                body.opening_balance_minor)


@app.get("/accounts/{account_id}", response_model=AccountOut)
def get_account(account_id: UUID):
    account = store.get_account(account_id)
    if account is None:
        raise HTTPException(404, "Account not found")
    return account


@app.post("/transfers", response_model=TransferOut, status_code=201)
def create_transfer(
    body: TransferIn,
    response: Response,
    idempotency_key: Annotated[str, Header(min_length=1, max_length=128)],
):
    try:
        result = transfer(store.connect, body.from_account, body.to_account,
                          body.amount_minor, idempotency_key)
    except ValueError as exc:  # e.g. a blank/whitespace-only key
        raise HTTPException(422, str(exc))
    if result.replayed:
        response.status_code = 200  # already applied; nothing moved this time
    logger.info(
        "transfer completed idempotency_key=%s transfer_id=%s replayed=%s",
        idempotency_key, result.transfer_id, result.replayed,
    )
    return TransferOut(transfer_id=result.transfer_id, replayed=result.replayed)


@app.get("/transfers/{transfer_id}", response_model=TransferDetail)
def get_transfer(transfer_id: UUID):
    found = store.get_transfer(transfer_id)
    if found is None:
        raise HTTPException(404, "Transfer not found")
    return found
