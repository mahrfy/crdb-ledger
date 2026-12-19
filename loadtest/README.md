# Load test

`loadtest.py` sends concurrent transfers through the real API and database,
then reports throughput/latency and shows that all three CockroachDB nodes
did SQL work.

## What it actually runs

- Builds a fresh `ledger_loadtest` database from `DB Schema/schema.sql` and
  `DB Schema/indexes.sql` (the application's own files, not a copy).
- Starts the FastAPI app (`uvicorn api.main:app`) against that database via
  HAProxy. If `--api-url` is given, it uses an API that is already running
  against the same database instead.
- Sends concurrent `POST /transfers` requests with unique `Idempotency-Key`
  headers. Retries for serialization errors and dropped connections happen in
  the app (`db.run_tx()` / `repo.transfer()`), not in the test script.
- Replays about 5% of successful transfers with the same key and payload. A
  replay has to return HTTP 200, `replayed=true` and the same `transfer_id`.
- Polls each node's `/_status/vars` and `/health?ready=1` every 2 seconds,
  plus HAProxy's stats CSV. That gives per-node SQL activity and shows when a
  node stops being ready.
- Checks afterwards that total money is unchanged, no balance is negative,
  and `ledger_entries` has exactly two balanced rows per transfer.

## How it maps to the requirements

| Requirement | Where it is covered |
|---|---|
| Retry a failed serialization | `db.run_tx` retries SQLSTATE `40001`/`40003` on a fresh connection with exponential backoff and jitter; the load test hits it through real concurrent API calls |
| Idempotent send | Every transfer has a UUID key; a repeated key must return the original result with `replayed=true`, and 5% of transfers are replayed on purpose |
| Connection failover | The app opens a fresh connection through HAProxy for each attempt; stopping a node sends new connections to the healthy nodes and in-flight calls retry |
| Load test with all nodes used | Per-node `sql_query_count`/`sql_conns` from `/_status/vars`, plus HAProxy sessions per backend |
| Multiple simultaneous insertions | `--workers N` threads send `POST /transfers` against the same 1,000 accounts |
| Stop a node while the app is running | `scripts/chaos-loadtest.sh` waits until load is flowing, stops the node, restarts it, and checks the run |

## Running it

```bash
pip install -r requirements-dev.txt
make up
make schema
python3 loadtest/loadtest.py --workers 32 --duration 60
# run the same test while stopping a node
bash scripts/chaos-loadtest.sh crdb2 10 15
```

`chaos-loadtest.sh [node] [delay] [down_seconds]` defaults to `crdb2 10 15`.
It waits for the load test's ready file before starting the delay, stops the
node while requests are still going, brings it back after `down_seconds`,
runs `scripts/wait-ready.sh`, and exits with the load test's return code.
Chaos results are written to `loadtest/chaos-results/`.

Options: `--workers`, `--duration`, `--accounts`, `--replay-rate`, `--dsn`,
`--admin-dsn`, `--api-url`, `--haproxy-port`, `--out`, `--ready-file`.
The test always rebuilds its own database and refuses to use `ledger`,
`defaultdb`, `postgres` or `system`. `--reset` is still accepted but does
nothing now because every run rebuilds the test database. The app's `ledger`
database is never modified.

## Output files

Default output folder is `loadtest/results/` (or `--out`):

- `summary.json`: TPS, p50/p95/p99 latency, verified replays, errors, query
  share per node, readiness samples, down-node observations, invariants
- `requests.csv`: one row per request (start time, latency, status, HTTP
  status, whether a replay was verified)
- `node_samples.json`: raw health and counter samples every 2 s
- `loadtest.png`: throughput, latency histogram, queries per node, and
  queries/s per node over time
- `api.log`: uvicorn log from the API process the load test started

## Results from 18 December 2026

Both runs used the three-node v23.1.17 cluster with HAProxy, 32 workers for
60 seconds and 1,000 seeded accounts. Timings will vary by machine; rerun
`make loadtest` to reproduce them.

Baseline run (`loadtest/results/`):

| Metric | Result |
|---|---:|
| Successful transfers (`201`) | 1,268 |
| Replays checked / verified no-op | 58 / 58 |
| Errors | 0 |
| Throughput | 20.8 transfers/s |
| p50 / p95 / p99 latency | 1455.7 / 1757.8 / 1893.5 ms |
| SQL query share (`crdb1` / `crdb2` / `crdb3`) | 36.2% / 29.4% / 34.4% |
| Money conserved / negative balances | yes / 0 |
| Double-entry balanced | yes (2,536 view rows = 2 x 1,268) |

Chaos run (`loadtest/chaos-results/`), with `crdb2` stopped for about 16 s
during the run:

| Metric | Result |
|---|---:|
| Successful transfers (`201`) | 950 |
| Replays checked / verified no-op | 47 / 47 |
| Errors | 0 |
| Throughput | 15.6 transfers/s |
| p50 / p95 / p99 latency | 1827.5 / 2328.2 / 6468.1 ms |
| SQL query share (`crdb1` / `crdb2` / `crdb3`) | 43.5% / 20.6% / 35.9% |
| `crdb2` not-ready samples | 8 of 26 (~16 s observed down) |
| Money conserved / negative balances | yes / 0 |
| Double-entry balanced | yes (1,900 view rows = 2 x 950) |

The chaos run has a higher p99 because some requests were in flight on the
stopped node and had to be retried over HAProxy. `all_nodes_utilised` stayed
true because `crdb2` served traffic before and after the outage.

## Notes

- Every API transfer opens a new connection through HAProxy (the transaction
  core takes a connection factory), so on a slow host a lot of the latency is
  connection setup. The numbers above measure the whole API + database path.
- UUID primary keys avoid a single hot range, and the script also tries to
  pre-split the accounts table so each node can own ranges.
- Replaying a transfer is safe because of the unique idempotency key. That is
  what makes a retry after an ambiguous COMMIT safe.
- HTTP 409 (insufficient funds) counts as a normal rejection, not an error.
  With 1,000 accounts at 1,000,000 minor units and transfers of 1-100, none
  were rejected in the recorded runs.
