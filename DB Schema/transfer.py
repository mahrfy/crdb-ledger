#!/usr/bin/env python3
"""CLI for performing an idempotent account transfer."""
from __future__ import annotations

import argparse
import logging
import os
import sys
from pathlib import Path
from uuid import UUID

import psycopg

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from db import RetryPolicy, connection_factory, run_tx
from repo import (AccountNotFound, CurrencyMismatch, IdempotencyConflict,
                  InsufficientFunds, TransferError, TransferResult,
                  _transfer_tx, transfer, validate_request)

DEFAULT_DATABASE_URL = "postgresql://root@localhost:26257/ledger?sslmode=disable"


def perform_transfer(connection, from_account_id, to_account_id, amount_minor,
                     idempotency_key, *, max_attempts=10, on_retry=None):
    """Adapter for callers that already hold a connection.

    Kept for the old CLI/tests. It cannot recover a dead connection, so new
    code should use repo.transfer(connection_factory, ...).
    """
    source, destination = validate_request(
        from_account_id, to_account_id, amount_minor, idempotency_key
    )

    # The caller owns this connection; don't close it here. Serialization
    # retries can reuse it, but a broken connection can't be recovered.
    class _Borrowed:
        autocommit = connection.autocommit

        def transaction(self):
            return connection.transaction()

        def execute(self, *args, **kwargs):
            return connection.execute(*args, **kwargs)

        def close(self):
            pass

    borrowed = _Borrowed()

    def factory():
        return borrowed

    return run_tx(
        factory,
        lambda conn: _transfer_tx(conn, source, destination, amount_minor,
                                  idempotency_key),
        policy=RetryPolicy(max_attempts=max_attempts),
        on_retry=on_retry,
        retry_connection_errors=False,
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("from_account_id", type=UUID)
    parser.add_argument("to_account_id", type=UUID)
    parser.add_argument("amount_minor", type=int)
    parser.add_argument("idempotency_key")
    parser.add_argument("--max-attempts", type=int, default=10)
    args = parser.parse_args()

    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    database_url = os.environ.get("DATABASE_URL", DEFAULT_DATABASE_URL)
    retries = []
    try:
        result = transfer(
            connection_factory(database_url),
            args.from_account_id,
            args.to_account_id,
            args.amount_minor,
            args.idempotency_key,
            retry_policy=RetryPolicy(max_attempts=args.max_attempts),
            on_retry=lambda attempt, state, delay: retries.append(
                (attempt, state, delay)
            ),
        )
    except TransferError as error:
        print(f"transfer rejected: {error}", file=sys.stderr)
        return 2
    except ValueError as error:
        print(f"invalid request: {error}", file=sys.stderr)
        return 2
    except psycopg.Error as error:
        print(f"database error (SQLSTATE {error.sqlstate}): {error}", file=sys.stderr)
        return 1

    print(f"{result.transfer_id} "
          f"(replayed={str(result.replayed).lower()}, retries={len(retries)})")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
