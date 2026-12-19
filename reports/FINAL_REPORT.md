# Distributed Database Systems — Final Project Report

**Project:** crdb-ledger — Distributed Banking / Ledger System  
**Course:** Distributed Database Systems, Fall 2026  
**Faculty:** Faculty of Computers and Data Sciences, Alexandria University  
**Professor:** Dr. Hatem  
**TAs:** Eng. Zeina Sherif, Aly Sewelam  
**Repository:** https://github.com/m3azfy/crdb-ledger

**Team members:**

| Name | University ID |
|---|---:|
| Youssef Ehab Ashour | 2301186 |
| Fares Hassan Abdelsalam | 23011408 |
| Ahmed Abdelraouf Ibrahim | 22010023 |
| Moaz Maher El-Sayed | 23011552 |
| Amr Mohammed Ali | 23011400 |

**Submission date:** 21 December 2026

---

## 1. Project overview

For our final project we built a small banking transfer service on top of
CockroachDB. The cluster has three nodes, and HAProxy sits in front of them as
the only SQL endpoint the application knows about. The service is exposed as
a REST API; the assignment did not ask for a graphical interface.

We wanted to show the main transaction problems in a distributed database in
practice: transfers must be atomic, transactions that fail with a
serialization error must be retried, a client retry must not move money
twice, and losing one node should not stop the application from opening new
database connections.

## 2. Architecture

- **CockroachDB:** three nodes (`crdb1`, `crdb2`, `crdb3`) running v23.1.17.
- **HAProxy:** listens on port `26257`, health-checks each node and forwards
  SQL connections to the healthy ones.
- **Python API:** FastAPI endpoints for creating and reading accounts,
  creating transfers and reading a transfer.
- **Driver:** Psycopg 3.
- **Transaction layer:** `db.py` has the retry loop, `repo.py` has the
  idempotent transfer operation.

The application always connects through HAProxy, never directly to a
particular CockroachDB node. For this local demo the cluster runs with
`--insecure`; this is not how we would configure it in production.

## 3. Database design

The schema is in `DB Schema/schema.sql`, the indexes in
`DB Schema/indexes.sql` and the sample rows in `DB Schema/seed.sql`.

- **accounts:** account ID, name, currency, current balance and timestamps.
- **transfers:** transfer ID, unique idempotency key, sender, recipient,
  currency, amount and timestamp.
- **ledger_entries:** a view over `transfers` that outputs one debit and one
  credit row for every transfer.

Primary keys are random UUIDs, so inserts don't all hit the end of one key
range. Money is stored as an integer number of minor units (for example,
`12500` means 125.00), never as a float. Foreign keys and check constraints
keep currencies consistent, prevent transfers to the same account, and reject
negative balances or non-positive amounts. The ERD is in
`DB Schema/erd.svg`, with editable sources in `erd.dbml` and `erd.mmd`.

## 4. Transaction safety

### 4.1 Serialization retries

`db.run_tx()` runs the database work in a `SERIALIZABLE` transaction. If the
transaction is aborted with SQLSTATE `40001` or `40003`, it opens a fresh
connection and runs the whole closure again, with capped exponential backoff
and jitter. The maximum number of attempts is configurable.

### 4.2 Idempotent transfer requests

Every transfer request carries an `Idempotency-Key` header. The
`transfers.idempotency_key` unique constraint means one key can only create
one transfer row. If the same key arrives again with the same sender,
recipient and amount, the API returns the original transfer with
`replayed=true` and HTTP 200. If the payload is different, the request is
rejected with `IdempotencyConflict` (HTTP 409). When a client is unsure
whether a request succeeded, it should retry with the same key.

### 4.3 Node failure and reconnection

All connections go through HAProxy. When a node goes down, HAProxy stops
sending new connections to it. If an in-flight call loses its connection, the
retry loop opens a new connection (which HAProxy routes to a healthy node)
and runs the transfer again. If retries are exhausted, the API returns HTTP
503 with `Retry-After: 1`, and the client can safely retry with the same
idempotency key.

## 5. API

Start the cluster with `make up`, then run the API from the repo root:

```bash
python -m pip install -r requirements.txt
uvicorn api.main:app --host 0.0.0.0 --port 8000
```

The default connection string points to `localhost:26257/ledger` through
HAProxy. Set `DATABASE_URL` to override it; `.env.example` shows the format.
Swagger UI is available at `http://localhost:8000/docs`.

| Method | Endpoint | Purpose |
|---|---|---|
| GET | `/health` | Check database connectivity |
| POST | `/accounts` | Create an account |
| GET | `/accounts/{account_id}` | Read an account and its balance |
| POST | `/transfers` | Transfer money; needs the `Idempotency-Key` header |
| GET | `/transfers/{transfer_id}` | Read a transfer |

All amounts are integer minor units.

## 6. Testing and results

### 6.1 Automated tests

We wrote unit tests for the retry engine and HTTP tests for request
validation and error mapping. The API tests mock the database, so they run
without a cluster:

```bash
python -m pip install -r requirements-dev.txt
python -m pytest -q 'DB Schema/test_transaction_core.py' tests/test_api_http.py
```

Result on 18 December 2026: **27 passed**. The integration tests in
`DB Schema/test_transfer.py` need a running cluster with the schema applied
and `DATABASE_URL` pointing to `ledger`. A GitHub Actions workflow runs the
database-independent tests on pushes and pull requests.

### 6.2 Concurrent transfer load test

`loadtest/loadtest.py` is an end-to-end test. It recreates a separate
`ledger_loadtest` database from `DB Schema/schema.sql` and
`DB Schema/indexes.sql`, starts the real FastAPI application against it
through HAProxy, and sends concurrent `POST /transfers` requests. Retries are
handled by the application's own `db.run_tx()` and `repo.transfer()`, not by
the test script. About 5% of successful transfers are replayed with the same
key and payload; each replay must return HTTP 200 with `replayed=true` and the
same transfer ID. During the run the script samples every node's SQL counters
and HAProxy sessions.

The baseline run used 32 workers for 60 seconds with 1,000 accounts:

| Metric | Result |
|---|---:|
| Successful transfers (`201`) | 1,268 |
| Replays checked / verified as no-ops | 58 / 58 |
| Errors | 0 |
| Throughput | 20.8 transfers/second |
| p50 latency | 1455.7 ms |
| p95 latency | 1757.8 ms |
| p99 latency | 1893.5 ms |
| SQL query share: `crdb1` / `crdb2` / `crdb3` | 36.2% / 29.4% / 34.4% |
| HAProxy sessions: `crdb1` / `crdb2` / `crdb3` | 483 / 394 / 456 |
| Balances conserved / negative balances | yes / 0 |
| `ledger_entries` balanced | yes (2,536 rows = 2 x 1,268) |

All three nodes served a significant part of the SQL workload. The raw
`summary.json`, `requests.csv`, `node_samples.json`, `api.log` and chart are
in `loadtest/results/`.

### 6.3 Stopping a node during the load test

The basic failover demo is:

```bash
make demo
```

It stops `crdb2`, checks SQL through HAProxy, restarts the node and waits for
recovery. For a node failure while the API is under load we used:

```bash
python3 -m pip install -r requirements-dev.txt
bash scripts/chaos-loadtest.sh crdb2 10 15
```

The script waits until the load test is actually sending requests (using a
ready file), stops `crdb2` after 10 seconds, keeps it down for 15 seconds,
restarts it while load is still running, and waits for the cluster to become
ready. The result from the 18 December 2026 run:

| Metric | Result |
|---|---:|
| Successful transfers (`201`) | 950 |
| Replays checked / verified as no-ops | 47 / 47 |
| Client-visible errors | 0 |
| Throughput | 15.6 transfers/second |
| p50 / p95 / p99 latency | 1827.5 / 2328.2 / 6468.1 ms |
| SQL query share: `crdb1` / `crdb2` / `crdb3` | 43.5% / 20.6% / 35.9% |
| `crdb2` not-ready samples | 8 of 26 (about 16 s) |
| Balances conserved / negative balances | yes / 0 |
| `ledger_entries` balanced | yes (1,900 rows = 2 x 950) |

The health samples show `crdb2` unavailable for about 16 seconds, while the
API kept completing requests with no errors. The p99 is higher than in the
baseline run because requests in flight on the stopped node had to fail over
and retry through HAProxy. `crdb2` still served 20.6% of SQL queries across
the whole run (before the outage and after restart), so all three nodes were
used. The files are in `loadtest/chaos-results/`.

We also ran `make demo` earlier in the project. The selected node stopped,
SQL stayed available through HAProxy, and after restarting the node the
cluster returned to three healthy, fully replicated ranges.

## 7. Running from a clean checkout

```bash
git clone https://github.com/m3azfy/crdb-ledger.git
cd crdb-ledger
python -m pip install -r requirements-dev.txt
make up
make schema
make status
```

`make schema` applies the schema, indexes and demo seed data. Running it
again is safe with the files in this repo. Start the API in another terminal
with `make api`, then open `http://localhost:8000/docs`. Use `make demo` for
the failover demo and `make chaos-demo node=crdb2` for the chaos run. More
detail is in `README.md`, `loadtest/README.md` and
`docs/failover-runbook.md`.

## 8. Limitations and conclusion

This is a course demo, not a production banking system. The cluster uses
insecure local networking, the API has no authentication, and the feature set
is deliberately small. Each transaction opens a new connection through
HAProxy, which adds latency on slower machines, so our numbers describe this
setup rather than a production benchmark.

Even with those limits, the project covers the main goals of the course. We
deployed a three-node CockroachDB cluster, designed a schema that keeps
transfers consistent, added serializable retries and idempotency to the
application, routed connections through HAProxy, and tested the result under
concurrent load and during a node outage. Both recorded load runs finished
with zero client errors, conserved balances, balanced double-entry rows and
verified idempotent replays.
