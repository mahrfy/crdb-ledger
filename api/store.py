"""Account and transfer queries used by the API.

Transfers themselves are performed by repo.transfer(); this module only
reads/creates rows. The column lists match the `ledger` schema.
"""
import os

import psycopg

from db import RetryPolicy, run_tx

# Connect through HAProxy on :26257 so a stopped node doesn't break the API.
DATABASE_URL = os.getenv(
    "DATABASE_URL", "postgresql://root@localhost:26257/ledger?sslmode=disable"
)


def connect():
    """Open a fresh autocommit connection (required by run_tx/transfer)."""
    return psycopg.connect(DATABASE_URL, autocommit=True, connect_timeout=5)


def ping() -> None:
    run_tx(connect, lambda conn: conn.execute("SELECT 1").fetchone(),
           policy=RetryPolicy(max_attempts=2))


def create_account(account_name: str, currency_code: str,
                   opening_balance_minor: int) -> dict:
    def tx(conn):
        return conn.execute(
            """INSERT INTO accounts (account_name, currency_code, balance_minor)
               VALUES (%s, %s, %s)
               RETURNING id, account_name, currency_code, balance_minor, created_at""",
            (account_name, currency_code, opening_balance_minor),
        ).fetchone()

    return _account(run_tx(connect, tx))


def get_account(account_id) -> dict | None:
    def tx(conn):
        return conn.execute(
            """SELECT id, account_name, currency_code, balance_minor, created_at
               FROM accounts WHERE id = %s""",
            (account_id,),
        ).fetchone()

    row = run_tx(connect, tx)
    return _account(row) if row else None


def get_transfer(transfer_id) -> dict | None:
    def tx(conn):
        return conn.execute(
            """SELECT id, idempotency_key, from_account_id, to_account_id,
                      amount_minor, currency_code, created_at
               FROM transfers WHERE id = %s""",
            (transfer_id,),
        ).fetchone()

    row = run_tx(connect, tx)
    if row is None:
        return None
    keys = ("id", "idempotency_key", "from_account", "to_account",
            "amount_minor", "currency_code", "created_at")
    return dict(zip(keys, row))


def _account(row) -> dict:
    keys = ("id", "account_name", "currency_code", "balance_minor", "created_at")
    return dict(zip(keys, row))
