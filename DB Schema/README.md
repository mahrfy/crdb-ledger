# Database

The schema is written for CockroachDB `v23.1.17` (the version in our Compose
file). CockroachDB accepts the PostgreSQL wire protocol, but it is not
PostgreSQL, so the scripts below use CockroachDB SQL and avoid PostgreSQL-only
partitioning syntax.

## Tables and view

- **accounts** holds UUID-keyed accounts with a name, currency and cached
  balance in integer minor units (e.g. piastres). Only the transfer service
  should change `balance_minor`, in the same transaction as the transfer row.
- **transfers** records each movement with its sender, recipient, currency,
  amount and a unique `idempotency_key`. Sender and recipient must be
  different accounts, and the transfer currency has to match both accounts.
- **ledger_entries** is a read-only view over `transfers`. Each transfer
  produces one debit row for the sender and one credit row for the recipient,
  so a transfer can't have only one side or post to a different account. The
  view only covers transfers; the starting balances in `seed.sql` are demo
  snapshots, not a full journal of opening balances.

The supported write path is `repo.transfer()` at the repo root. It calls
`db.run_tx()` with a connection factory, inserts the transfer, checks funds
and updates the sender with a conditional `UPDATE`, credits the recipient,
and updates the timestamps, all in one `SERIALIZABLE` transaction. If any step
fails, the whole transaction rolls back. Retryable errors (`40001`, `40003`
and transient connection errors) are retried on a fresh connection with capped
exponential backoff. A repeated key returns the original transfer only when
the payload matches; otherwise it raises `IdempotencyConflict`.

`DB Schema/transfer.py` is a thin CLI and adapter for callers that already
hold a connection. It cannot recover a dead connection, so application code
should call `repo.transfer()` from the repo root.

The view guarantees balanced postings for every persisted transfer, including
rows inserted outside the service. The balance column still relies on the
service updating it atomically: direct writes to `transfers` bypass balance
maintenance, and the schema has no roles or permissions that block such
writes. Treat `repo.transfer()` (and its CLI wrapper) as the only supported
way to write transfers.

## Keys, indexes and distribution

Entity primary keys are PostgreSQL-compatible `UUID` columns using
CockroachDB's `gen_random_uuid()` default. Random UUIDs avoid sequential IDs,
which would create a monotonically increasing primary-key write hotspot. The
trade-off is wider indexes and less locality than an integer key.

`indexes.sql` adds covering `(account, created_at DESC, id)` indexes for
sender and recipient history. The `ledger_entries` view can read both posting
sides from these indexes, and the stored `currency_code` and `amount_minor`
columns avoid a primary-index join. CockroachDB indexes the unique
idempotency constraint itself. Foreign keys use `RESTRICT` so accounts with
history can't be deleted or have their IDs changed by accident.

We did not add partitioning or a hash-sharded index. CockroachDB already
splits table and index ranges across nodes, and random UUID primary keys
remove the obvious sequential-key hotspot. Hash-sharding a small ledger
index would add write and read overhead without a measured hotspot to justify
it. If load tests later show a hot index, the next step would be to compare a
hash-sharded index with the current plan and benchmark writes and reads
before changing anything. A single very active account would still put most
of its history on one range; sharding that index would spread writes but make
reads fan out more.

## Constraints and relationships

- One sender and one recipient per transfer; an account can appear in many
  transfers. Through `transfers`, accounts have a many-to-many relationship.
  The current requirements didn't call for a one-to-one entity, so we didn't
  add one.
- Every transfer produces two view rows, a debit and a credit for the two
  distinct accounts.
- Currency codes are three uppercase letters, enforced by `CHECK` constraints
  and composite foreign keys from `transfers` to `accounts`.
- Account names are trimmed and limited to 1-100 characters. Idempotency keys
  are 1-128 characters and can't be blank. Amounts must be positive integers.
- `CHECK (balance_minor >= 0)` blocks negative balances, and the transfer
  service only debits when the balance is sufficient.
- Referenced accounts can't be deleted (or have referenced keys updated)
  because of the `RESTRICT` foreign keys.

## Setup and execution

Start the cluster from the repo root:

```sh
make up
```

Then apply the files in order:

```sh
docker compose exec -T crdb1 cockroach sql --insecure < 'DB Schema/schema.sql'
docker compose exec -T crdb1 cockroach sql --insecure < 'DB Schema/indexes.sql'
docker compose exec -T crdb1 cockroach sql --insecure < 'DB Schema/partitioning.sql'
docker compose exec -T crdb1 cockroach sql --insecure < 'DB Schema/seed.sql'
```

`partitioning.sql` is comment-only (see above), so running it does nothing.

If your database was created with the older physical `ledger_entries` table,
run the migration once before `schema.sql`:

```sh
docker compose exec -T crdb1 cockroach sql --insecure \
  < 'DB Schema/migrate_ledger_entries_to_view.sql'
```

It renames the old table to `ledger_entries_legacy` and keeps the rows.
Check and reconcile that archive before dropping it. Fresh databases can skip
this step.

Install the small Python requirements in a virtual environment and run a
transfer through the CLI:

```sh
python -m venv .venv
.venv/bin/pip install -r 'DB Schema/requirements.txt'
DATABASE_URL='postgresql://root@localhost:26257/ledger?sslmode=disable' \
  .venv/bin/python 'DB Schema/transfer.py' SENDER_UUID RECIPIENT_UUID AMOUNT_MINOR IDEMPOTENCY_KEY
```

Example:

```sh
.venv/bin/python 'DB Schema/transfer.py' SENDER_UUID RECIPIENT_UUID 250 demo-001
```

Use the same key if you retry that logical request; don't generate a new one.

`schema.sql` creates and selects `ledger`. `indexes.sql`, `partitioning.sql`
and `seed.sql` also start with `USE ledger`. The seed uses fixed IDs and
`ON CONFLICT DO NOTHING`, so re-running it won't duplicate rows or overwrite
existing balances. The seed statements run in a transaction.

To reset only the database schema, drop and recreate it and apply the files
again:

```sh
docker compose exec -T crdb1 cockroach sql --insecure \
  -e 'DROP DATABASE ledger CASCADE'
```

Don't run that against data you want to keep. `make clean` is the bigger
reset that removes the Compose volumes.

## Validation

After applying the scripts, check the seed data:

```sh
docker compose exec -T crdb1 cockroach sql --insecure --database=ledger \
  -e 'SHOW TABLES; SELECT count(*) FROM accounts; SELECT count(*) FROM transfers; SELECT count(*) FROM ledger_entries; SELECT sum(balance_minor) FROM accounts;'
```

With the demo seed you should get 3 accounts, 2 transfers, 4 view rows and
a balance sum of 105000 minor units (USD).

The integration tests need a running cluster, the schema applied, and
`DATABASE_URL` pointing at `ledger`:

```sh
DATABASE_URL='postgresql://root@localhost:26257/ledger?sslmode=disable' \
  .venv/bin/python 'DB Schema/test_transfer.py'
```

They cover idempotent replay, rollback on insufficient funds, balanced
postings, concurrent transfers from one account, and concurrent replays with
the same key. Useful invalid cases to test by hand: non-positive amount, same
sender and recipient, mismatched currency, duplicate idempotency key,
negative balance, and a bad foreign key.

`erd.svg` is the rendered diagram; `erd.mmd` and `erd.dbml` are the editable
sources. `ledger_entries` is a view, not a table, so it has no indexes of its
own.

## Transaction core (Member 3)

The retry engine is in `db.py` and the transfer logic is in `repo.py`. Use a
connection factory instead of holding one connection:

```python
import os
from repo import transfer
from db import RetryPolicy, connection_factory

url = os.environ["DATABASE_URL"]
result = transfer(
    connection_factory(url),
    sender_uuid,
    recipient_uuid,
    250,                         # integer minor units, never float
    "client-generated-stable-key",
    retry_policy=RetryPolicy(max_attempts=10, base_delay=0.025, max_delay=2.0),
)
```

`run_tx(connection_factory, fn)` opens a fresh connection and runs the whole
closure in a `SERIALIZABLE` transaction. It retries the full closure on
SQLSTATE `40001`, ambiguous-completion `40003`, transient connection
SQLSTATEs (`08000`, `08001`, `08003`, `08004`, `08006`, `08007`, `57P01`,
`57P02`, `57P03`) and transport-level `OperationalError`/`OSError`. Delays use
capped exponential backoff with full jitter, and `max_attempts` counts the
first try. Retries are logged and reported through
`on_retry(attempt, sqlstate, delay)`.

If the connection drops during `COMMIT`, the outcome is ambiguous: the
database may have committed even though the client didn't get a reply.
Rerunning with the same idempotency key is safe because the unique constraint
and payload check return the existing transfer instead of moving money again.
That is why a retry must reuse the same key.

Keep side effects out of the transaction closure (`fn`). It can run more than
once, so don't send HTTP responses, publish messages or change external state
inside it. Do those after commit, or use an outbox table if the side effect
must be tied to the transaction.

`DB Schema/transfer.py` remains as a CLI and a backwards-compatible adapter
for code that already has a connection. New code should call
`repo.transfer()` so it gets a fresh connection on each attempt.

Run the fast retry tests without a cluster:

```sh
.venv/bin/python 'DB Schema/test_transaction_core.py'
```

Run the CockroachDB integration tests after `make up` and applying the schema:

```sh
DATABASE_URL='postgresql://root@localhost:26257/ledger?sslmode=disable' \
  .venv/bin/python 'DB Schema/test_transfer.py'
```
