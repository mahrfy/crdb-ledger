"""CockroachDB integration tests for atomic and concurrent transfers."""

from __future__ import annotations

import os
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from threading import Barrier
from pathlib import Path
import sys
from uuid import UUID, uuid4
from unittest.mock import patch

import psycopg

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
sys.path.insert(0, str(Path(__file__).resolve().parent))

from transfer import (
    IdempotencyConflict,
    InsufficientFunds,
    perform_transfer,
)
from repo import transfer as repo_transfer

DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgresql://root@localhost:26257/ledger?sslmode=disable"
)


class _FakeResult:
    def __init__(self, rows: list[tuple] | None = None):
        self.rows = rows or []

    def fetchone(self) -> tuple | None:
        return self.rows[0] if self.rows else None

    def fetchall(self) -> list[tuple]:
        return self.rows


class _RetryOnceConnection:
    autocommit = True

    def __init__(self, source_id: UUID, destination_id: UUID):
        self.source_id = source_id
        self.destination_id = destination_id
        self.attempt = 0

    @contextmanager
    def transaction(self):
        self.attempt += 1
        yield

    def execute(self, query: str, params: tuple = ()) -> _FakeResult:
        if query.startswith("SET TRANSACTION"):
            if self.attempt == 1:
                raise psycopg.errors.SerializationFailure("retry transaction")
            return _FakeResult()
        if "FROM transfers" in query:
            return _FakeResult()
        if "FROM accounts" in query:
            return _FakeResult(
                [(self.source_id, "USD"), (self.destination_id, "USD")]
            )
        if "INSERT INTO transfers" in query:
            return _FakeResult([(uuid4(),)])
        if "UPDATE accounts" in query:
            account_id = params[1] if "balance_minor -" in query else params[1]
            return _FakeResult([(account_id,)])
        raise AssertionError(f"unexpected query: {query}")


class TransferIntegrationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.prefix = f"test-{uuid4().hex}"
        self.source_id = uuid4()
        self.destination_id = uuid4()
        with psycopg.connect(DATABASE_URL, autocommit=True) as connection:
            connection.execute(
                """
                INSERT INTO accounts (id, account_name, currency_code, balance_minor)
                VALUES (%s, %s, 'USD', %s), (%s, %s, 'USD', 0)
                """,
                (
                    self.source_id,
                    f"{self.prefix}-source",
                    1000,
                    self.destination_id,
                    f"{self.prefix}-destination",
                ),
            )

    def tearDown(self) -> None:
        with psycopg.connect(DATABASE_URL, autocommit=True) as connection:
            connection.execute(
                "DELETE FROM transfers WHERE idempotency_key LIKE %s",
                (f"{self.prefix}-%",),
            )
            connection.execute(
                "DELETE FROM accounts WHERE id IN (%s, %s)",
                (self.source_id, self.destination_id),
            )

    def test_transfer_is_atomic_balanced_and_idempotent(self) -> None:
        key = f"{self.prefix}-once"
        with psycopg.connect(DATABASE_URL, autocommit=True) as connection:
            first = perform_transfer(
                connection, self.source_id, self.destination_id, 300, key
            )
            replay = perform_transfer(
                connection, self.source_id, self.destination_id, 300, key
            )
            with self.assertRaises(IdempotencyConflict):
                perform_transfer(
                    connection, self.source_id, self.destination_id, 301, key
                )
            self.assertFalse(first.replayed)
            self.assertTrue(replay.replayed)
            self.assertEqual(first.transfer_id, replay.transfer_id)
            balances = connection.execute(
                "SELECT id, balance_minor FROM accounts WHERE id IN (%s, %s)",
                (self.source_id, self.destination_id),
            ).fetchall()
            self.assertEqual(
                {account_id: balance for account_id, balance in balances},
                {self.source_id: 700, self.destination_id: 300},
            )
            entries = connection.execute(
                """
                SELECT side, account_id, amount_minor
                FROM ledger_entries
                WHERE transfer_id = %s
                ORDER BY side
                """,
                (first.transfer_id,),
            ).fetchall()
            self.assertEqual(
                entries,
                [
                    ("credit", self.destination_id, 300),
                    ("debit", self.source_id, 300),
                ],
            )

    def test_insufficient_funds_rolls_back_transfer(self) -> None:
        with psycopg.connect(DATABASE_URL, autocommit=True) as connection:
            with self.assertRaises(InsufficientFunds):
                perform_transfer(
                    connection,
                    self.source_id,
                    self.destination_id,
                    1001,
                    f"{self.prefix}-too-large",
                )
            transfer_count = connection.execute(
                "SELECT count(*) FROM transfers WHERE idempotency_key = %s",
                (f"{self.prefix}-too-large",),
            ).fetchone()[0]
            self.assertEqual(transfer_count, 0)
            source_balance = connection.execute(
                "SELECT balance_minor FROM accounts WHERE id = %s",
                (self.source_id,),
            ).fetchone()[0]
            self.assertEqual(source_balance, 1000)

    def test_credit_failure_rolls_back_prior_debit_and_transfer(self) -> None:
        with psycopg.connect(DATABASE_URL, autocommit=True) as connection:
            connection.execute(
                "UPDATE accounts SET balance_minor = %s WHERE id = %s",
                (2**63 - 1, self.destination_id),
            )
            with self.assertRaises(psycopg.errors.NumericValueOutOfRange):
                perform_transfer(
                    connection,
                    self.source_id,
                    self.destination_id,
                    1,
                    f"{self.prefix}-overflow",
                )
            balances = connection.execute(
                "SELECT id, balance_minor FROM accounts WHERE id IN (%s, %s)",
                (self.source_id, self.destination_id),
            ).fetchall()
            self.assertEqual(
                {account_id: balance for account_id, balance in balances},
                {self.source_id: 1000, self.destination_id: 2**63 - 1},
            )
            transfer_count = connection.execute(
                "SELECT count(*) FROM transfers WHERE idempotency_key = %s",
                (f"{self.prefix}-overflow",),
            ).fetchone()[0]
            self.assertEqual(transfer_count, 0)

    def test_serialization_failure_retries_the_whole_transaction(self) -> None:
        connection = _RetryOnceConnection(self.source_id, self.destination_id)
        with patch("db.time.sleep") as sleep:
            result = perform_transfer(
                connection,
                self.source_id,
                self.destination_id,
                100,
                f"{self.prefix}-retry",
            )
        self.assertFalse(result.replayed)
        self.assertEqual(connection.attempt, 2)
        sleep.assert_called_once()

    def test_repo_transfer_with_factory_is_idempotent(self) -> None:
        factory = lambda: psycopg.connect(  # noqa: E731
            DATABASE_URL, autocommit=True, connect_timeout=5
        )
        key = f"{self.prefix}-repo-factory"
        first = repo_transfer(
            factory, self.source_id, self.destination_id, 200, key
        )
        replay = repo_transfer(
            factory, self.source_id, self.destination_id, 200, key
        )
        self.assertFalse(first.replayed)
        self.assertTrue(replay.replayed)
        self.assertEqual(first.transfer_id, replay.transfer_id)
        with psycopg.connect(DATABASE_URL, autocommit=True) as connection:
            balances = connection.execute(
                "SELECT id, balance_minor FROM accounts WHERE id IN (%s, %s)",
                (self.source_id, self.destination_id),
            ).fetchall()
            self.assertEqual(
                {account_id: balance for account_id, balance in balances},
                {self.source_id: 800, self.destination_id: 200},
            )

    def test_simultaneous_debits_cannot_overspend(self) -> None:
        requests = 20
        barrier = Barrier(requests)

        def send(index: int) -> UUID | None:
            with psycopg.connect(DATABASE_URL, autocommit=True) as connection:
                barrier.wait(timeout=20)
                try:
                    result = perform_transfer(
                        connection,
                        self.source_id,
                        self.destination_id,
                        100,
                        f"{self.prefix}-{index}",
                    )
                    return result.transfer_id
                except InsufficientFunds:
                    return None

        with ThreadPoolExecutor(max_workers=requests) as pool:
            results = list(pool.map(send, range(requests)))

        successful = sum(result is not None for result in results)
        rejected = sum(result is None for result in results)
        self.assertEqual(successful, 10)
        self.assertEqual(rejected, 10)

        with psycopg.connect(DATABASE_URL, autocommit=True) as connection:
            balances = connection.execute(
                "SELECT id, balance_minor FROM accounts WHERE id IN (%s, %s)",
                (self.source_id, self.destination_id),
            ).fetchall()
            self.assertEqual(
                {account_id: balance for account_id, balance in balances},
                {self.source_id: 0, self.destination_id: 1000},
            )
            transfer_count = connection.execute(
                "SELECT count(*) FROM transfers WHERE idempotency_key LIKE %s",
                (f"{self.prefix}-%",),
            ).fetchone()[0]
            entry_count = connection.execute(
                """
                SELECT count(*) FROM ledger_entries
                WHERE transfer_id IN (
                    SELECT id FROM transfers WHERE idempotency_key LIKE %s
                )
                """,
                (f"{self.prefix}-%",),
            ).fetchone()[0]
            self.assertEqual(transfer_count, successful)
            self.assertEqual(entry_count, successful * 2)

    def test_concurrent_replays_with_one_key_apply_once(self) -> None:
        requests = 8
        barrier = Barrier(requests)
        key = f"{self.prefix}-shared"

        def send(_: int) -> UUID:
            with psycopg.connect(DATABASE_URL, autocommit=True) as connection:
                barrier.wait(timeout=20)
                return perform_transfer(
                    connection, self.source_id, self.destination_id, 100, key
                ).transfer_id

        with ThreadPoolExecutor(max_workers=requests) as pool:
            transfer_ids = list(pool.map(send, range(requests)))

        self.assertEqual(len(set(transfer_ids)), 1)
        with psycopg.connect(DATABASE_URL, autocommit=True) as connection:
            balances = connection.execute(
                "SELECT id, balance_minor FROM accounts WHERE id IN (%s, %s)",
                (self.source_id, self.destination_id),
            ).fetchall()
            self.assertEqual(
                {account_id: balance for account_id, balance in balances},
                {self.source_id: 900, self.destination_id: 100},
            )
            entry_count = connection.execute(
                """
                SELECT count(*) FROM ledger_entries
                WHERE transfer_id = %s
                """,
                (transfer_ids[0],),
            ).fetchone()[0]
            self.assertEqual(entry_count, 2)


if __name__ == "__main__":
    unittest.main()
