# Database

This schema targets the CockroachDB `v23.1.17` cluster defined in the project
Compose file. CockroachDB speaks the PostgreSQL wire protocol, but it is not
PostgreSQL: use CockroachDB SQL and do not apply PostgreSQL-only partitioning
syntax to this project.

## Architecture

- **accounts** stores UUID-keyed accounts, currency, and the current balance in
  integer minor units (for example, cents). The balance is a cached value and
  must be updated by the transfer service in the same transaction as the
  transfer row.
- **transfers** records a movement between two distinct accounts and its
  idempotency key. A transfer must use the same currency as both accounts.
- **ledger_entries** is a read-only view over transfers. Every transfer row
  produces one debit for its sender and one equal credit for its recipient.
  This makes missing, duplicated, or misdirected transfer postings impossible.
  The view contains transfer activity only; seeded account balances are
  demonstration snapshots, not a fully journaled opening-balance history.

`transfer.py` is the supported write path. It inserts the transfer, conditionally
debits the sender, credits the recipient, and updates both timestamps in one
CockroachDB `SERIALIZABLE` transaction. A failure at any point rolls back the
entire transaction. It retries SQLSTATE `40001` with bounded exponential
backoff. On an idempotency-key conflict it returns the existing transfer only
when the request payload matches; a different payload is rejected. Callers
must use the same key if they retry after an ambiguous connection failure.

The database view guarantees balanced transfer postings for every persisted
transfer, including rows inserted outside the service. The cached account
balance still depends on the transfer service (or another trusted writer)
updating it atomically; direct SQL writes to `transfers` bypass balance
maintenance. The current schema has no database roles/permissions configured
to prevent such writes. Treat the service as the only supported write path.

## UUIDs, indexes, and distribution

All entity primary keys use PostgreSQL-wire-compatible native `UUID` columns
with CockroachDB's built-in `gen_random_uuid()` default. Random UUIDs avoid
exposing sequential identifiers and avoid the monotonically increasing primary
key write hotspot associated with sequential IDs. UUID indexes are wider than
integer indexes and random IDs sacrifice locality, so they have storage and
cache costs.

`indexes.sql` adds covering sender/recipient transfer-history indexes. The
view uses these indexes for the two posting sides; currency and amount are
stored in the indexes to avoid primary-index joins. The unique idempotency
constraint is indexed by CockroachDB. Foreign keys restrict deletion and key
updates so transfer history cannot be orphaned.

No partition or hash-sharded index is configured. CockroachDB distributes
table/index ranges across nodes; this is distinct from PostgreSQL hash
partitioning, CockroachDB hash-sharded indexes, and application-managed
distributed sharding. Random UUID primary keys already remove the obvious
sequential-key hotspot. The current course project has no measured production
write rate or demonstrated hot sequential secondary index to justify the extra
write/read cost of hash sharding. If load tests reveal a hot index, evaluate a
CockroachDB hash-sharded index against the real query plan and benchmark both
write distribution and read fan-out before adopting it. A single highly active
account can still concentrate account-prefixed history writes; sharding that
index would trade write distribution for less efficient reads.

## Constraints and relationships

- Each transfer has one sender and one recipient; an account may send or
  receive many transfers.
- Each transfer emits exactly two view rows: a debit and credit for its two
  distinct accounts. Across transfers, accounts and transfers have a
  many-to-many relationship through this view.
- Currency codes must be three uppercase letters; composite foreign keys
  enforce currency consistency between each transfer and its accounts.
- Account names and idempotency keys are length-checked; transfers and postings
  require positive integer minor-unit amounts. A transfer cannot target itself.
- The database rejects negative balances, and the transfer service debits only
  when sufficient balance remains. Deleting/updating referenced accounts is
  restricted to preserve history.
- No one-to-one entity relationship is required by the current project
  requirements, so none is introduced.

## Setup and execution

Start the local three-node cluster from the repository root:

```sh
make up
```

Apply the files in order using the CockroachDB CLI in a running node:

```sh
docker compose exec -T crdb1 cockroach sql --insecure < 'DB Schema/schema.sql'
docker compose exec -T crdb1 cockroach sql --insecure < 'DB Schema/indexes.sql'
docker compose exec -T crdb1 cockroach sql --insecure < 'DB Schema/partitioning.sql'
docker compose exec -T crdb1 cockroach sql --insecure < 'DB Schema/seed.sql'
```

For a database created with the earlier physical `ledger_entries` table, first
run the migration once:

```sh
docker compose exec -T crdb1 cockroach sql --insecure \
  < 'DB Schema/migrate_ledger_entries_to_view.sql'
```

It preserves those rows as `ledger_entries_legacy`; inspect/reconcile that
archive before deleting it. Then apply `schema.sql` to create the new view.
Fresh databases skip this migration.

Install the narrow Python client dependency in a virtual environment. Set
`DATABASE_URL` to the `ledger` database and run transfers with:

```sh
python -m venv .venv
.venv/bin/pip install -r 'DB Schema/requirements.txt'
DATABASE_URL='postgresql://root@localhost:26257/ledger?sslmode=disable' \
  .venv/bin/python 'DB Schema/transfer.py' SENDER_UUID RECIPIENT_UUID AMOUNT_MINOR IDEMPOTENCY_KEY
```

For example:

```sh
.venv/bin/python 'DB Schema/transfer.py' SENDER_UUID RECIPIENT_UUID 250 demo-001
```

Use an idempotency key unique to the logical request, not a new key on retry.

The schema creates and selects the `ledger` database. `indexes.sql`, the
comment-only `partitioning.sql`, and `seed.sql` select that database. The seed
uses fixed demonstration IDs and `ON CONFLICT DO NOTHING`, so re-running it
does not duplicate those rows or overwrite existing account balances. Each
seed run is transactional.

For a clean database-only reset, explicitly drop and recreate the application
database, then reapply all files:

```sh
docker compose exec -T crdb1 cockroach sql --insecure \
  -e 'DROP DATABASE ledger CASCADE'
```

Do not use the reset command when the database contains data to preserve.
`make clean` is a broader reset that removes all Compose cluster volumes.

## Validation

After applying the scripts, inspect the schema and seed totals:

```sh
docker compose exec -T crdb1 cockroach sql --insecure --database=ledger \
  -e 'SHOW TABLES; SELECT count(*) FROM accounts; SELECT count(*) FROM transfers; SELECT count(*) FROM ledger_entries; SELECT sum(balance_minor) FROM accounts;'
```

Expected seed counts are 3 accounts, 2 transfers, and 4 view rows; the
account-balance sum is 105000 USD minor units. Run the integration tests with
```sh
DATABASE_URL='postgresql://root@localhost:26257/ledger?sslmode=disable' \
  .venv/bin/python 'DB Schema/test_transfer.py'
```

The tests exercise idempotent replay, rollback on insufficient funds, balanced
postings, and concurrent transfers from one account. Verify invalid DDL cases
separately with a non-positive amount, same sender/recipient, mismatched
currency, duplicate idempotency key, negative balance, and invalid foreign key.

`erd.svg` is the rendered diagram; `erd.mmd` and `erd.dbml` are editable
sources. The ledger view is not a physical table and has no independent
indexes; its rows come directly from the transfer table.

## Transaction core (Member 3)

The reusable transaction engine is in `db.py`; the transfer write path is in
`repo.py`. Application code should use the repository API with a **connection
factory**, not keep and reuse a single connection:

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

`run_tx(connection_factory, fn)` runs the complete closure in a fresh
`SERIALIZABLE` transaction. SQLSTATE `40001` retries the entire closure; ambiguous-completion `40003` and
transient connection SQLSTATEs (`08000`, `08001`, `08003`, `08004`, `08006`, `08007`,
`57P01`, `57P02`, `57P03`) and transport-level `OperationalError`/`OSError`
are retried with a fresh connection. The retry delay uses capped exponential
backoff with full jitter. `max_attempts` includes the first attempt. Every
retry is logged and can be counted through `on_retry(attempt, sqlstate, delay)`.

A connection loss during COMMIT has an ambiguous outcome: the database may
have committed even though the client did not receive confirmation. The
repository safely resolves this by rerunning with the **same idempotency key**;
the unique constraint and payload comparison return the original transfer
instead of applying the money movement again. Never generate a new key for a
retry of the same logical request.

The transaction callback must contain database operations only. Do not send
HTTP responses, publish messages, or mutate external state from a callback
that may be executed more than once. Any such work belongs after successful
commit (or in a transactional outbox, if later required).

`transfer.py` remains as a CLI and a backwards-compatible connection-taking
adapter. New API/CLI code should use `repo.transfer()` because only its fresh
connection factory can recover from a dead connection.

Run fast retry-engine tests without a cluster:

```sh
.venv/bin/python 'DB Schema/test_transaction_core.py'
```

Run CockroachDB integration tests after `make up` and applying the schema:

```sh
DATABASE_URL='postgresql://root@localhost:26257/ledger?sslmode=disable' \
  .venv/bin/python 'DB Schema/test_transfer.py'
```
