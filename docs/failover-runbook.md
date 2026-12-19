# Failover runbook

How to show that the cluster keeps serving SQL after losing a node. The
application-level check (no lost or doubled transfers while a node is down)
is done separately by `loadtest/loadtest.py`; see `loadtest/README.md`.

## One-shot demo

Start with all three nodes up:

```bash
make cluster-up
make demo                         # stops crdb2 by default
make demo node=crdb1
./scripts/failover-demo.sh crdb3  # or pick a node
```

The script checks the baseline, stops the selected node, waits for HAProxy to
mark it `DOWN` or `MAINT`, and runs a SQL query over a new HAProxy connection.
After restarting the node it waits for all three backends to be `UP`, for
replica placement to settle and for SQL to work again, then prints `healthy
again`. If anything fails after the node was stopped, it tries to restart the
node before exiting with an error.

Output from one `make demo` run:

```text
### killing crdb2
crdb1 UP
crdb2 DOWN
crdb3 UP
check
still serving after node loss

### restarting crdb2
all ranges replicated; HAProxy ready
under_replicated=0
crdb1 UP
crdb2 UP
crdb3 UP
check
healthy again
```

## Doing it manually

```bash
make status
make kill-node node=crdb2
# wait until crdb2 leaves rotation: http://localhost:8025
docker compose exec -T crdb1 cockroach sql --insecure --host=haproxy:26257 \
    -e 'select count(*) from system.namespace;'
make restart-node node=crdb2
bash scripts/wait-ready.sh
make status
```

## What the numbers mean

`under_replicated` counts ranges whose metadata lists fewer than three
replicas. It can stay `0` during a short outage because the metadata still
lists the unreachable node. That's why the demo also checks the HAProxy
backend states and runs an actual SQL query instead of relying on this number
alone.

Existing connections to the stopped node have to reconnect. HAProxy sends
new connections to the healthy nodes and closes idle sessions after 30 s. If
Compose gives a restarted container a new IP, HAProxy resolves the service
name again and puts it back once the health check passes.

## Chaos run with application traffic

`scripts/chaos-loadtest.sh` runs the end-to-end load test (FastAPI through
HAProxy to the real transfer core), stops one node while requests are being
sent, waits, restarts it and checks the results. Output goes to
`loadtest/chaos-results/`:

- `summary.json`: request errors, per-node query share, not-ready samples,
  balance conservation and double-entry checks
- `requests.csv`: one row per API request with latency and status
- `node_samples.json`: health and query counters sampled every 2 s
- `loadtest.png`: throughput, latency, queries per node and per-node queries/s
- `api.log`: uvicorn log from the run

The recorded numbers are in section 6 of `reports/FINAL_REPORT.md`.
