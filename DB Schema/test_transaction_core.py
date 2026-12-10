"""Fast unit tests for transaction retry policy; no CockroachDB required."""
from __future__ import annotations
import unittest
from contextlib import contextmanager
from pathlib import Path
import sys
from unittest.mock import patch
import psycopg
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from db import RetryPolicy, backoff, run_tx

class FakeConnection:
    autocommit = True
    def __init__(self, fail_first=False, failure=None):
        self.fail_first = fail_first
        self.failure = failure or psycopg.errors.SerializationFailure("retry me")
        self.closed = False
        self.calls = 0
    @contextmanager
    def transaction(self):
        yield
    def execute(self, query, params=()):
        if query.startswith("SET TRANSACTION"):
            self.calls += 1
            if self.fail_first and self.calls == 1:
                raise self.failure
        return self
    def fetchone(self): return ("ok",)
    def close(self): self.closed = True

class TransactionCoreUnitTests(unittest.TestCase):
    def test_serialization_failure_reopens_and_reexecutes_whole_closure(self):
        made = []
        def factory():
            conn = FakeConnection(fail_first=(len(made) == 0))
            made.append(conn)
            return conn
        calls = []
        with patch("db.time.sleep"):
            result = run_tx(factory, lambda conn: calls.append(conn) or "committed",
                            policy=RetryPolicy(max_attempts=3, base_delay=0, max_delay=0))
        self.assertEqual(result, "committed")
        self.assertEqual(len(made), 2)
        self.assertEqual(len(calls), 1)  # failed before closure ran
        self.assertTrue(made[0].closed)
        self.assertTrue(made[1].closed)

    def test_ambiguous_commit_state_is_retried_with_a_fresh_connection(self):
        made = []
        def factory():
            conn = FakeConnection(fail_first=(not made))
            if not made:
                # SQLSTATE 40003: the commit may or may not have reached the database.
                conn.execute = lambda query, params=(): (_ for _ in ()).throw(
                    psycopg.errors.StatementCompletionUnknown("commit outcome unknown")
                )
            made.append(conn)
            return conn
        with patch("db.time.sleep"):
            result = run_tx(factory, lambda conn: "committed",
                            policy=RetryPolicy(max_attempts=3, base_delay=0, max_delay=0))
        self.assertEqual(result, "committed")
        self.assertEqual(len(made), 2)
        self.assertTrue(made[0].closed)
        self.assertTrue(made[1].closed)

    def test_connection_failure_uses_a_new_connection_factory_attempt(self):
        made = []
        def factory():
            if not made:
                made.append("failed-connect")
                raise psycopg.OperationalError("node unavailable")
            conn = FakeConnection()
            made.append(conn)
            return conn
        with patch("db.time.sleep"):
            result = run_tx(factory, lambda conn: "reconnected",
                            policy=RetryPolicy(max_attempts=3, base_delay=0, max_delay=0))
        self.assertEqual(result, "reconnected")
        self.assertEqual(len(made), 2)

    def test_serialization_conflict_inside_body_reexecutes_the_entire_closure(self):
        made = []
        def factory():
            conn = FakeConnection(); made.append(conn); return conn
        body_attempts = []
        def body(_conn):
            body_attempts.append(len(body_attempts) + 1)
            if len(body_attempts) == 1:
                raise psycopg.errors.SerializationFailure("forced body conflict")
            return "done"
        with patch("db.time.sleep"):
            result = run_tx(factory, body,
                            policy=RetryPolicy(max_attempts=3, base_delay=0, max_delay=0))
        self.assertEqual(result, "done")
        self.assertEqual(len(body_attempts), 2)
        self.assertEqual(len(made), 2)
        self.assertTrue(all(conn.closed for conn in made))

    def test_retry_callback_receives_attempt_state_and_delay(self):
        made = []
        def factory():
            conn = FakeConnection(fail_first=(not made))
            made.append(conn)
            return conn
        retries = []
        with patch("db.time.sleep"):
            run_tx(factory, lambda conn: 42,
                   policy=RetryPolicy(max_attempts=2, base_delay=0, max_delay=0),
                   on_retry=lambda *args: retries.append(args))
        self.assertEqual(len(retries), 1)
        self.assertEqual(retries[0][0], 1)
        self.assertEqual(retries[0][1], "40001")

    def test_backoff_is_capped_and_nonnegative(self):
        policy = RetryPolicy(max_attempts=10, base_delay=0.1, max_delay=0.25)
        with patch("db.random.uniform", side_effect=lambda low, high: high):
            self.assertAlmostEqual(backoff(1, policy), 0.1)
            self.assertAlmostEqual(backoff(8, policy), 0.25)

    def test_non_retryable_database_error_is_not_retried(self):
        made = []
        def factory():
            conn = FakeConnection(); made.append(conn); return conn
        def fail(_conn):
            raise psycopg.errors.UniqueViolation("not transient")
        with self.assertRaises(psycopg.errors.UniqueViolation):
            run_tx(factory, fail, policy=RetryPolicy(max_attempts=5))
        self.assertEqual(len(made), 1)
        self.assertTrue(made[0].closed)

if __name__ == "__main__": unittest.main()
