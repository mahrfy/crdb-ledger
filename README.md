# crdb-ledger

Distributed database final project — a simple banking/ledger app on a real
multi-node CockroachDB cluster. Course: Distributed Database Systems, Fall 2026.

## Quick start (WSL)

Prereqs: Docker with Compose, `make`, and `curl` in WSL (Ubuntu 24.04).

```bash
git clone https://github.com/mahrfy/crdb-ledger.git
cd crdb-ledger
make up          # waits for 3 nodes, replica placement and HAProxy SQL
make status      # node liveness, replica placement and leaseholders
```

Connect to SQL through HAProxy:

```
postgresql://root@localhost:26257/defaultdb?sslmode=disable
```

`.env.example` has the same connection settings for the app. The cluster is
insecure for the course demo; published ports are bound to localhost.

- DB consoles: http://localhost:8080, http://localhost:8081, http://localhost:8082
- HAProxy stats: http://localhost:8025

If Docker Desktop still holds an old port after updating a running checkout,
use `make down` followed by `make up`. The data volumes are kept.

## Layout

```
docker-compose.yml     3x cockroach + 1x haproxy + one-shot init
haproxy/haproxy.cfg    front :26257, health checks, stats :8025
scripts/init.sh        idempotent cluster init (safe to re-run)
scripts/lib.sh         common SQL and HAProxy checks
scripts/wait-ready.sh  waits for replica placement and HAProxy readiness
scripts/node-status.sh node liveness, replica placement and leaseholders
scripts/failover-demo.sh  stop one node, read via HAProxy, verify recovery
Makefile               up / down / status / kill-node / restart-node
docs/failover-runbook.md
DB Schema/             CockroachDB schema, indexes, demo seed, transfer CLI, and ERDs
```

## Makefile targets

| target | what it does |
|---|---|
| `make up` / `make cluster-up` | start, initialize and wait for readiness |
| `make down` / `make cluster-down` | stop, keep data |
| `make clean` | stop and wipe volumes |
| `make status` | node + range health |
| `make kill-node node=crdb2` | stop one node (chaos) |
| `make restart-node node=crdb2` | bring it back |
| `make logs` | follow all logs |
| `make init-check` | rerun the idempotent init job |
| `make demo` | stop `crdb2` and verify failover and recovery |

See the [failover runbook](docs/failover-runbook.md) for the demo with a
different node, the manual steps, and what to capture for the report.

See [DB Schema/README.md](DB%20Schema/README.md) for schema setup, seed data,
validation, and database design details.

## Status

The three-node cluster is ready for schema and app development. The database
schema and seed instructions are in `DB Schema/`.


## Transaction core (Member 3)

The application-facing modules are at the repository root: `db.py` provides
`run_tx(connection_factory, fn)` and `repo.py` provides the idempotent
`transfer(connection_factory, ...)` operation. Both are also mirrored under
`DB Schema/` for the existing database deliverable and CLI workflow. New API
code should import from the repository root and supply a factory that opens a
`db.connection_factory(url)` (fresh `psycopg` connection, `autocommit=True`, 5s connect timeout). See
`DB Schema/README.md#transaction-core-member-3` for retry semantics, example
usage, and test commands.
