"""Transaction helper for CockroachDB with bounded retries."""
from __future__ import annotations

import logging
import random
import time
from dataclasses import dataclass
from typing import Any, Callable, TypeVar

import psycopg

T = TypeVar("T")
log = logging.getLogger("crdb.transaction")

# SQLSTATEs that mean the connection or session is gone. Class 08 is
# connection exception; 57P0x are the operator-intervention shutdown codes.
CONNECTION_SQLSTATES = frozenset({
    "08000", "08001", "08003", "08004", "08006", "08007",
    "57P01", "57P02", "57P03",
})


@dataclass(frozen=True)
class RetryPolicy:
    max_attempts: int = 10  # first try included
    base_delay: float = 0.025
    max_delay: float = 2.0

    def __post_init__(self):
        if self.max_attempts < 1 or self.base_delay < 0 or self.max_delay < self.base_delay:
            raise ValueError("invalid retry policy")


def sqlstate(error: BaseException) -> str | None:
    return getattr(error, "sqlstate", None) or getattr(error, "pgcode", None)


def connection_factory(dsn: str) -> Callable[[], Any]:
    """Return a factory that opens a new autocommit connection each call."""
    def factory() -> Any:
        return psycopg.connect(dsn, autocommit=True, connect_timeout=5)

    return factory


def retryable(error: BaseException) -> bool:
    state = sqlstate(error)
    if state in {"40001", "40003"} or state in CONNECTION_SQLSTATES:
        return True
    return isinstance(error, (psycopg.OperationalError, OSError)) and state is None


def backoff(attempt: int, policy: RetryPolicy) -> float:
    """Capped exponential delay with full jitter."""
    ceiling = min(policy.max_delay, policy.base_delay * (2 ** (attempt - 1)))
    return random.uniform(0.0, ceiling) if ceiling else 0.0


def run_tx(connection_factory: Callable[[], Any], fn: Callable[[Any], T], *,
           policy: RetryPolicy | None = None,
           on_retry: Callable[[int, str | None, float], None] | None = None,
           retry_connection_errors: bool = True) -> T:
    """Run fn in SERIALIZABLE and retry the whole function on 40001/40003.

    Each attempt gets a fresh connection. fn can run more than once, so it
    should only contain database work. When a lost connection leaves the
    COMMIT outcome unknown, the idempotency key makes replaying it safe.
    """
    policy = policy or RetryPolicy()
    for attempt in range(1, policy.max_attempts + 1):
        conn = None
        try:
            conn = connection_factory()
            if not conn.autocommit:
                raise ValueError("connection_factory must return autocommit=True connections")
            with conn.transaction():
                conn.execute("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE")
                result = fn(conn)
            log.debug("transaction committed attempt=%d", attempt)
            return result
        except (psycopg.Error, OSError) as exc:
            state = sqlstate(exc)
            is_serialization = state == "40001"
            should_retry = is_serialization or (
                retry_connection_errors and retryable(exc)
            )
            if not should_retry or attempt == policy.max_attempts:
                log.exception("transaction failed attempt=%d/%d sqlstate=%s",
                              attempt, policy.max_attempts, state)
                raise
            delay = backoff(attempt, policy)
            log.warning("transaction retry attempt=%d/%d sqlstate=%s delay=%.3fs",
                        attempt, policy.max_attempts, state, delay)
            if on_retry:
                try:
                    on_retry(attempt, state, delay)
                except Exception:
                    log.exception("retry callback raised; continuing with retry")
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    log.debug("error closing discarded connection", exc_info=True)
                conn = None
            time.sleep(delay)
        finally:
            if conn is not None:
                try:
                    conn.close()
                except Exception:
                    log.debug("error closing connection", exc_info=True)
    raise RuntimeError("unreachable transaction retry state")
