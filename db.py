"""CockroachDB transaction runner with bounded retries and jitter."""
from __future__ import annotations
import logging
import random
import time
from dataclasses import dataclass
from typing import Any, Callable, TypeVar
import psycopg

T = TypeVar("T")
log = logging.getLogger("crdb.transaction")
CONNECTION_SQLSTATES = frozenset({"08000", "08001", "08003", "08004", "08006", "08007", "57P01", "57P02", "57P03"})

@dataclass(frozen=True)
class RetryPolicy:
    # max_attempts includes the first execution.
    max_attempts: int = 10
    base_delay: float = 0.025
    max_delay: float = 2.0
    def __post_init__(self):
        if self.max_attempts < 1 or self.base_delay < 0 or self.max_delay < self.base_delay:
            raise ValueError("invalid retry policy")

def sqlstate(error: BaseException) -> str | None:
    return getattr(error, "sqlstate", None) or getattr(error, "pgcode", None)

def connection_factory(dsn: str) -> Callable[[], Any]:
    """Build a factory opening a fresh autocommit connection per attempt."""
    def factory() -> Any:
        return psycopg.connect(dsn, autocommit=True, connect_timeout=5)

    return factory


def retryable(error: BaseException) -> bool:
    state = sqlstate(error)
    return state in {"40001", "40003"} or state in CONNECTION_SQLSTATES or (
        isinstance(error, (psycopg.OperationalError, OSError)) and state is None
    )

def backoff(attempt: int, policy: RetryPolicy) -> float:
    """Exponential ceiling + full jitter, capped at max_delay."""
    ceiling = min(policy.max_delay, policy.base_delay * (2 ** (attempt - 1)))
    return random.uniform(0.0, ceiling) if ceiling else 0.0

def run_tx(connection_factory: Callable[[], Any], fn: Callable[[Any], T], *,
           policy: RetryPolicy | None = None,
           on_retry: Callable[[int, str | None, float], None] | None = None,
           retry_connection_errors: bool = True) -> T:
    """Execute fn in SERIALIZABLE; retry the entire closure on 40001/transient disconnect.

    A fresh connection is opened per attempt. `fn` must have no external side effects.
    Idempotency keys make replay safe when a disconnect makes COMMIT outcome ambiguous.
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
            state_is_serialization = state == "40001"
            should_retry = state_is_serialization or (retry_connection_errors and retryable(exc))
            if not should_retry or attempt == policy.max_attempts:
                log.exception("transaction failed attempt=%d/%d sqlstate=%s", attempt, policy.max_attempts, state)
                raise
            delay = backoff(attempt, policy)
            log.warning("transaction retry attempt=%d/%d sqlstate=%s delay=%.3fs", attempt, policy.max_attempts, state, delay)
            if on_retry:
                try:
                    on_retry(attempt, state, delay)
                except Exception:
                    log.exception("retry metrics callback failed; continuing transaction retry")
            if conn is not None:
                try: conn.close()
                except Exception: log.debug("error closing discarded connection", exc_info=True)
                conn = None
            time.sleep(delay)
        finally:
            if conn is not None:
                try: conn.close()
                except Exception: log.debug("error closing connection", exc_info=True)
    raise RuntimeError("unreachable transaction retry state")
