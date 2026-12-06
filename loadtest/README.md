# Load test

`loadtest.py` drives concurrent, idempotent money transfers through HAProxy
(`localhost:26257`) and produces latency/throughput numbers plus proof that
every CockroachDB node is serving traffic.

## Requirements covered

| Assignment requirement | How it is met |
|---|---|
| Retry on failed serialization | `run_tx` retries on SQLSTATE `40001`/`40003` with exponential backoff and full jitter |
| Idempotent sends | every transfer has a UUID idempotency key (`INSERT ... ON CONFLICT DO NOTHING`); ~5% of transfers are replayed on purpose and must be no-ops |
| Connection failover | on connection loss the worker reconnects through HAProxy and resends with the same key, so a lost commit is never applied twice |
| Load test, all nodes utilised | per-node `sql_query_count` and `sql_conns` from each node's `/_status/vars`, plus HAProxy sessions per backend |
| Multiple insertions at once | `--workers N` concurrent writers on a shared account set (real contention, so retries occur) |
| Take down a node while running | run `make kill-node node=crdb2` mid-test; the run continues |

## Run

```bash
pip install -r loadtest/requirements.txt
make up
python3 loadtest/loadtest.py --reset --workers 32 --duration 60
# failover scenario: while it runs, in another terminal
make kill-node node=crdb2
make restart-node node=crdb2
```

Options: `--accounts`, `--replay-rate`, `--dsn`, `--haproxy-port`, `--out`.
The test uses its own database `loadtest` (tables `lt_accounts`, `lt_transfers`)
and does not touch the application schema.

## Output (`loadtest/results/`)

- `summary.json`: TPS, p50/p95/p99 latency, retries, errors, per-node query share, invariant checks
- `requests.csv`: one row per request (start time, latency, status, retries)
- `node_samples.json`: raw per-node samples taken every 2 s
- `loadtest.png`: throughput over time, latency histogram, queries per node, per-node queries/s over time (the dip shows the killed node)

## Invariants checked after every run

- total money across accounts is unchanged (transfers conserve balance)
- no negative balances
- no replayed idempotency key applied twice
- exit code is non-zero if any of these fail or unexpected errors occur

A node with under 15% of queries triggers a warning; this is expected when a
node was killed during the run.

## Design notes

- UUID primary keys avoid a single hot range; the script also pre-splits the accounts table so all nodes hold data.
- Account updates are issued in sorted-id order and the ledger row is inserted first, so replays are detected before balances change.
- Insufficient-funds rejections (CHECK constraint) count as normal business outcomes, not errors.
