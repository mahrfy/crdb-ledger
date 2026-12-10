# Transaction contract (Member 3 -> Member 4)

What the API layer gets from the finished transaction core. Code lives at the
repo root: `db.py` (retry engine) and `repo.py` (transfer write path). Run API
code from the repo root so `import db` / `import repo` resolve.

## Setup

```python
import os
from db import connection_factory
from repo import transfer

factory = connection_factory(os.environ["DATABASE_URL"])
```

`DATABASE_URL` points at HAProxy, never at a single node, e.g.
`postgresql://root@localhost:26257/ledger?sslmode=disable`.
`connection_factory` opens a **fresh** connection per attempt with
`autocommit=True` and a 5s connect timeout. Do not hand `run_tx` a pooled
connection: it closes the connection it was given after each attempt.

## transfer()

```python
result = transfer(
    factory,
    from_account_id,   # UUID or UUID string
    to_account_id,     # UUID or UUID string, must differ from sender
    amount_minor,      # int minor units (cents), never float
    idempotency_key,   # client-generated, stable across retries, <=128 chars
    retry_policy=RetryPolicy(max_attempts=10, base_delay=0.025, max_delay=2.0),
    on_retry=None,     # optional fn(attempt, sqlstate, delay) for metrics/logs
)
# result.transfer_id: UUID, result.replayed: bool
```

Rules:

- Same key + same payload on retry returns the original result with
  `replayed=True`; money moves exactly once. This also covers a lost COMMIT
  response (ambiguous outcome): resend with the **same** key.
- Same key + different payload raises `IdempotencyConflict`.
- Never generate a new key for a retry of the same logical request.
- `run_tx` retries the whole transaction body (SQLSTATE `40001`, `40003`,
  connection states `08xxx`/`57Pxx`, transport `OperationalError`/`OSError`)
  with capped exponential backoff + full jitter. Do not add another retry
  loop around `transfer()`; `on_retry` is the counting hook.

## Error mapping for HTTP

| Exception | HTTP |
|---|---|
| `ValueError` (bad UUID, amount, key) | 400 |
| `repo.AccountNotFound` | 404 |
| `repo.IdempotencyConflict` | 409 |
| `repo.InsufficientFunds`, `repo.CurrencyMismatch` | 422 |
| `psycopg.errors.SerializationFailure` / `StatementCompletionUnknown` / `OperationalError` after retries | 503 (retry exhausted) |
| other `psycopg.Error` | 500 |

Log the idempotency key, `transfer_id`, and `replayed` on every transfer.

## Legacy path

`DB Schema/transfer.py: perform_transfer(connection, ...)` keeps the old
single-connection signature for the CLI/tests. It cannot recover a dead
connection. New API code uses `repo.transfer(factory, ...)` only.
