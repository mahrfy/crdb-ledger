# crdb-ledger

Final project for Distributed Database Systems (Fall 2026): a small banking
ledger running on a three-node CockroachDB cluster.

Team: Youssef Ehab Ashour (2301186), Fares Hassan Abdelsalam (23011408),
Ahmed Abdelraouf Ibrahim (22010023), Moaz Maher El-Sayed (23011552) and Amr
Mohammed Ali (23011400).

## Quick start (WSL)

You need Docker with Compose, `make`, `curl` and Python 3 in WSL (tested on
Ubuntu 24.04).

```bash
git clone https://github.com/m3azfy/crdb-ledger.git
cd crdb-ledger
make up          # start the 3 nodes, run init, wait for placement + HAProxy
make schema      # create the ledger schema, indexes and demo data
make status      # node health, replica placement and leaseholders
```

SQL goes through HAProxy on port 26257:

```
postgresql://root@localhost:26257/defaultdb?sslmode=disable
```

`.env.example` has the same settings for the app. The cluster runs with
`--insecure` for the course demo, and published ports are bound to localhost.

- DB consoles: http://localhost:8080, http://localhost:8081, http://localhost:8082
- HAProxy stats: http://localhost:8025

If Docker Desktop is still holding an old port after you update a running
checkout, run `make down` then `make up`. The data volumes are kept.

## Repository layout

```
docker-compose.yml        3 cockroach nodes + haproxy + one-shot init
haproxy/haproxy.cfg       SQL frontend on :26257, health checks, stats on :8025
scripts/init.sh           one-time cluster init (safe to run again)
scripts/lib.sh            shared SQL / HAProxy helpers
scripts/wait-ready.sh     waits for replica placement and HAProxy readiness
scripts/node-status.sh    liveness, replica placement, leaseholders
scripts/failover-demo.sh  stops one node, checks SQL through HAProxy, restarts it
scripts/chaos-loadtest.sh runs the load test while one node is stopped
db.py, repo.py            retry logic and the idempotent transfer core
api/                      FastAPI routes, Pydantic models and SQL helpers
tests/                    API tests (mocked DB) and a small concurrent demo
loadtest/                 end-to-end load test, results and chaos results
reports/                  report source and PDF
DB Schema/                schema, indexes, seed, transfer CLI and ERDs
docs/                     transaction contract and failover runbook
Makefile                  shortcuts for running everything above
```

## Make targets

| Target | Description |
|---|---|
| `make up` / `make cluster-up` | Start the cluster, initialize it and wait until it is ready |
| `make down` / `make cluster-down` | Stop the containers but keep the data |
| `make clean` | Stop everything and delete the volumes |
| `make status` | Node health, under-replicated ranges and leaseholders |
| `make kill-node node=crdb2` | Stop one node |
| `make restart-node node=crdb2` | Start it again |
| `make logs` | Follow container logs |
| `make init-check` | Run the init job again |
| `make demo` | Stop `crdb2`, check failover through HAProxy, then restart |
| `make schema` | Apply `schema.sql`, `indexes.sql` and `seed.sql` through `crdb1` |
| `make api` | Run the FastAPI app with uvicorn on port 8000 |
| `make test-unit` | Run unit and API tests (no database needed) |
| `make loadtest` | Run the 60-second end-to-end load test |
| `make chaos-demo node=crdb2` | Run the load test and stop a node mid-run |

The [failover runbook](docs/failover-runbook.md) covers the failover demo
with other nodes and the manual commands. Schema details and design notes
are in [DB Schema/README.md](DB%20Schema/README.md).

## Running the API

After `make up` and `make schema`:

```bash
python -m pip install -r requirements.txt
make api
```

Swagger UI is at `http://localhost:8000/docs`. By default the app connects
to `postgresql://root@localhost:26257/ledger?sslmode=disable` through HAProxy.
To use the `.env.example` values instead:

```bash
cp .env.example .env
set -a && . ./.env && set +a
```

## Tests and demos

```bash
python -m pip install -r requirements-dev.txt
make test-unit              # 27 tests, no database needed
make schema
make demo                   # stop/restart one node and verify SQL failover
make loadtest               # 60-second load run, output in loadtest/results/
make chaos-demo node=crdb2  # load run during a node outage, output in loadtest/chaos-results/
```

The load test builds its own `ledger_loadtest` database from the application
schema and starts the real FastAPI app against it, so the `ledger` database is
not touched. Check `loadtest/README.md` for the flags and output files. The
report is at `reports/FINAL_REPORT.pdf` (Markdown source:
`reports/FINAL_REPORT.md`). Evidence from the 18 December 2026 runs is in
`loadtest/results/` and `loadtest/chaos-results/`.

## Current status

All parts are in place. Results from our last local run on 18 December 2026:

- `make test-unit`: 27 passed (`DB Schema/test_transaction_core.py` and
  `tests/test_api_http.py`).
- Baseline load test, 60 s with 32 workers: 1,268 successful transfers, no
  errors, 58/58 replayed keys confirmed as no-ops, all three nodes used,
  balances conserved and `ledger_entries` balanced.
- Chaos load test: `crdb2` was stopped for about 16 s while traffic was
  running. 950 transfers succeeded, no errors, all nodes used across the run,
  balances conserved and the view stayed balanced.
- `make demo` (single-node failover and recovery) passed; we ran it earlier
  while building the project.

## Transaction core (Member 3)

Application code imports `db.run_tx()` and `repo.transfer()` from the repo
root. The API passes `store.connect` as the connection factory, which opens
a new psycopg connection per attempt (`autocommit=True`, 5 s connect timeout).
`DB Schema/transfer.py` is only a CLI wrapper and cannot recover from a dead
connection. The retry rules and usage examples are in `docs/contract.md` and
the "Transaction core" section of `DB Schema/README.md`.
