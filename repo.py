"""Atomic, idempotent account transfers on CockroachDB."""
from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any, Callable
from uuid import UUID

import psycopg

from db import RetryPolicy, run_tx

MAX_INT8 = 2**63 - 1
logger = logging.getLogger("crdb.transfer")


class TransferError(Exception):
    pass


class AccountNotFound(TransferError):
    pass


class InsufficientFunds(TransferError):
    pass


class CurrencyMismatch(TransferError):
    pass


class IdempotencyConflict(TransferError):
    pass


@dataclass(frozen=True)
class TransferResult:
    transfer_id: UUID
    replayed: bool


def validate_request(from_account_id, to_account_id, amount_minor, idempotency_key):
    try:
        source = UUID(str(from_account_id))
        destination = UUID(str(to_account_id))
    except (ValueError, TypeError, AttributeError) as exc:
        raise ValueError("account IDs must be valid UUIDs") from exc

    if source == destination:
        raise ValueError("sender and recipient must differ")
    if type(amount_minor) is not int or not 1 <= amount_minor <= MAX_INT8:
        raise ValueError("amount_minor must be a positive 64-bit integer")
    if (not isinstance(idempotency_key, str)
            or not 1 <= len(idempotency_key) <= 128
            or not idempotency_key.strip()):
        raise ValueError("idempotency_key must be non-blank and at most 128 characters")
    return source, destination


def _replay(row, source, destination, amount):
    if row is None:
        return None
    transfer_id, old_source, old_destination, old_amount = row
    if (old_source, old_destination, old_amount) != (source, destination, amount):
        raise IdempotencyConflict("idempotency key was already used for a different transfer")
    return TransferResult(transfer_id, True)


def _transfer_tx(conn: Any, source: UUID, destination: UUID, amount: int,
                 key: str) -> TransferResult:
    existing = conn.execute(
        """SELECT id, from_account_id, to_account_id, amount_minor
           FROM transfers WHERE idempotency_key = %s""",
        (key,),
    ).fetchone()
    replay = _replay(existing, source, destination, amount)
    if replay:
        return replay

    rows = conn.execute(
        "SELECT id, currency_code FROM accounts WHERE id IN (%s, %s)",
        (source, destination),
    ).fetchall()
    currencies = {row[0]: row[1] for row in rows}
    if source not in currencies or destination not in currencies:
        raise AccountNotFound("sender or recipient account does not exist")
    currency = currencies[source]
    if currencies[destination] != currency:
        raise CurrencyMismatch("sender and recipient currencies must match")

    inserted = conn.execute(
        """INSERT INTO transfers
               (idempotency_key, from_account_id, to_account_id, currency_code, amount_minor)
           VALUES (%s, %s, %s, %s, %s)
           ON CONFLICT (idempotency_key) DO NOTHING
           RETURNING id""",
        (key, source, destination, currency, amount),
    ).fetchone()
    if inserted is None:
        existing = conn.execute(
            """SELECT id, from_account_id, to_account_id, amount_minor
               FROM transfers WHERE idempotency_key = %s""",
            (key,),
        ).fetchone()
        replay = _replay(existing, source, destination, amount)
        if replay is None:
            # Another transaction with the same key committed after our
            # snapshot started, so we can't see its row yet. Force a retry
            # with a newer snapshot.
            raise psycopg.errors.SerializationFailure(
                "idempotency row not visible after unique-key conflict; retrying"
            )
        return replay

    debit = conn.execute(
        """UPDATE accounts
           SET balance_minor = balance_minor - %s, updated_at = now()
           WHERE id = %s AND currency_code = %s AND balance_minor >= %s
           RETURNING id""",
        (amount, source, currency, amount),
    ).fetchone()
    if debit is None:
        raise InsufficientFunds("sender has insufficient funds")

    credit = conn.execute(
        """UPDATE accounts
           SET balance_minor = balance_minor + %s, updated_at = now()
           WHERE id = %s AND currency_code = %s
           RETURNING id""",
        (amount, destination, currency),
    ).fetchone()
    if credit is None:
        raise AccountNotFound("recipient account no longer exists")

    return TransferResult(inserted[0], False)


def transfer(connection_factory: Callable[[], Any], from_account_id, to_account_id,
             amount_minor: int, idempotency_key: str, *,
             retry_policy: RetryPolicy | None = None,
             on_retry: Callable[[int, str | None, float], None] | None = None) -> TransferResult:
    """Run an idempotent transfer using a fresh connection per attempt."""
    source, destination = validate_request(
        from_account_id, to_account_id, amount_minor, idempotency_key
    )
    logger.info(
        "transfer requested request_id=%s from=%s to=%s amount_minor=%d",
        idempotency_key, source, destination, amount_minor,
    )
    result = run_tx(
        connection_factory,
        lambda conn: _transfer_tx(conn, source, destination, amount_minor,
                                  idempotency_key),
        policy=retry_policy,
        on_retry=on_retry,
    )
    logger.info(
        "transfer complete request_id=%s transfer_id=%s replayed=%s",
        idempotency_key, result.transfer_id, result.replayed,
    )
    return result
