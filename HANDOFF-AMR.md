Amr - this ZIP is the updated repo. Branch: transaction-core
(3 commits on top of main 374bdf6: 7927f9d, 263a7b1, bb11ec4).

What is inside
- db.py / repo.py at the repo root: the retry transaction core (Member 3),
  single copy (the DB Schema/ duplicates are gone).
- connection_factory(url) helper: fresh autocommit connection, 5s timeout.
- docs/contract.md: handoff notes for Youssef (API) - signatures + error map.
- Tests: 7 unit tests (no cluster) + integration tests, incl. a new test
  through repo.transfer with a connection factory.
- loadtest/results now also has requests.csv + node_samples.json from
  PR #2, so PR #2 can be closed after this branch merges.
- .gitignore: only a root-level /results/ is ignored now.

Verified on mahrfy's machine (WSL + Docker, 10 Dec):
- make up: 3 nodes v23.1.17 live, under_replicated=0
- schema + indexes + seed applied clean; 3 accounts / 2 transfers /
  4 ledger entries; sum(balance_minor) = 105000
- integration: 7/7 pass (the contention test hit real 40001 retries)
- CLI: transfer + same-key replay -> same transfer_id, replayed=true,
  sum conserved, exactly 1 row
- loadtest smoke (8 workers, 20s): 7015 ok, 0 errors, money conserved,
  all nodes above 15% of queries
- make demo: killed crdb2 -> HAProxy DOWN -> still serving ->
  restart -> all UP, under_replicated=0

To land it in the shared repo
1. Unzip, then: cd crdb-ledger
2. git checkout transaction-core
3. git push origin transaction-core
4. Open PR transaction-core -> main, merge it, close PR #2.

Not in here (other members' work): Youssef's API, Fares' chaos/CI/report.
The old mahrfy account is still locked; m3azfy is the new one.
