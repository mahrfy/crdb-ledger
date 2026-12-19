# Transaction contract (Member 3 -> Member 4)

This is what the API layer gets from the transaction core. Both modules are
at the repo root: `db.py` has the retry loop and `repo.py` has the transfer
operation, so API code should be run from the repo root.

## Setup

```python
import os
from db import connection_factory
from repo import transfer

factory = connection_factory(os.environ["DATABASE_URL"])
```

`DATABASE_URL` should point to HAProxy (`localhost:26257`), not to a single
node, for example
`postgresql://root@localhost:26257/ledger?sslmode=disable`. The factory opens
a new connection on each call with `autocommit=True` and a 5 s connect
timeout. `run_tx` closes the connection after every attempt, so don't pass it
a shared or pooled connection.

## Calling transfer()

```python
result = transfer(
    factory,
    from_account_id,   # UUID or UUID string
    to_account_id,     # UUID or UUID string, must differ from sender
    amount_minor,      # integer minor units (piastres/cents), never float
    idempotency_key,   # client-generated, stable across retries, <=128 chars
    retry_policy=RetryPolicy(max_attempts=10, base_delay=0.025, max_delay=2.0),
    on_retry=None,     # optional fn(attempt, sqlstate, delay)
)
# result.transfer_id: UUID, result.replayed: bool
```

How it behaves:

- If the key and payload match an existing transfer, the original result is
  returned with `replayed=True` and no money moves again. This covers a lost
  COMMIT response too, so retry with the same key when the outcome is unclear.
- Reusing a key with a different payload raises `IdempotencyConflict`.
- Don't generate a new key for a retry of the same request.
- `run_tx` retries the whole closure on SQLSTATE `40001`, `40003`, connection
  states `08xxx`/`57Pxx`, and transport `OperationalError`/`OSError`, using
  capped exponential backoff with full jitter. There is no need for another
  retry loop around `transfer()`; use `on_retry` if you want to count retries.

## Error mapping in the API

The mappings below are implemented in `api/main.py` and covered by
`tests/test_api_http.py`:

| Exception / validation failure | HTTP |
|---|---|
| Pydantic validation (bad UUID/type, non-positive amount, same accounts, blank account name) or `ValueError` from `repo.transfer` (e.g. whitespace-only key) | 422 |
| `repo.AccountNotFound` | 404 |
| `repo.IdempotencyConflict` | 409 |
| `repo.InsufficientFunds` | 409 |
| `repo.CurrencyMismatch` | 422 |
| `psycopg.Error`/`OSError` after retries where `db.retryable(exc)` is true (`40001`, `40003`, connection states `08xxx`/`57Pxx`, transport failures) | 503 with `Retry-After: 1` |
| any other `psycopg.Error` | 500 |

Each transfer logs the idempotency key, `transfer_id` and `replayed` flag.

## Legacy path

`DB Schema/transfer.py: perform_transfer(connection, ...)` keeps the old
single-connection signature for the CLI and existing tests. It can't reconnect
if that connection dies. New API code should use `repo.transfer(factory, ...)`.
