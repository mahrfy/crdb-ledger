#!/usr/bin/env python3
"""
Load test for the crdb-ledger cluster.

What it does
  * Hammers the cluster through HAProxy (localhost:26257) with concurrent
    idempotent transfers. Each transfer retries on 40001 (backoff + jitter) and
    reconnects on connection loss, so it keeps running through `make kill-node`.
  * ~5% of transfers are deliberately replayed with the same idempotency key to
    prove replays are no-ops.
  * Scrapes each node's /_status/vars and HAProxy's stats CSV during the run to
    PROVE every node did work (SQL queries, connections, sessions per backend).
  * Writes CSV/JSON results and PNG charts, then checks invariants
    (money conserved, no negative balances).

It uses its own tables (lt_accounts, lt_transfers) in database `loadtest`,
so it does not touch the app schema.

Setup:   pip install "psycopg[binary]" matplotlib
Run:     python loadtest/loadtest.py --workers 32 --duration 60
Failover: while it runs, in another terminal:  make kill-node node=crdb2
"""
import argparse
import csv
import json
import os
import random
import statistics
import threading
import time
import urllib.request
import uuid

import psycopg
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

INITIAL_BALANCE = 1_000_000
NODES = {"crdb1": 8080, "crdb2": 8081, "crdb3": 8082}  # published console ports


# ---------------------------------------------------------------- tx helper
def run_tx(conn_factory, state, fn, max_retries=12):
    """Run fn(cur) in one transaction.
    Retries on 40001/40003 (serialization / ambiguous commit) with exponential
    backoff + full jitter; reconnects on connection loss. Returns (result, retries).
    Safe only because fn is idempotent (keyed by idempotency key)."""
    retries = 0
    while True:
        try:
            if state["conn"] is None or state["conn"].closed:
                state["conn"] = conn_factory()
            with state["conn"].transaction():
                with state["conn"].cursor() as cur:
                    return fn(cur), retries
        except psycopg.Error as e:
            code = getattr(e, "sqlstate", None)
            lost = isinstance(e, psycopg.OperationalError) and code != "40001"
            if code in ("40001", "40003") or lost:
                if lost:
                    try:
                        state["conn"].close()
                    except Exception:
                        pass
                    state["conn"] = None
                retries += 1
                if retries > max_retries:
                    raise
                time.sleep(random.uniform(0, min(1.0, 0.02 * 2 ** retries)))
                continue
            raise


def transfer_fn(key, src, dst, amount):
    def fn(cur):
        cur.execute(
            "INSERT INTO lt_transfers (idempotency_key, src, dst, amount) "
            "VALUES (%s,%s,%s,%s) ON CONFLICT (idempotency_key) DO NOTHING "
            "RETURNING idempotency_key", (key, src, dst, amount))
        if cur.fetchone() is None:
            return "replay"
        first, second = sorted([(src, -amount), (dst, amount)])
        for acct, delta in (first, second):
            cur.execute("UPDATE lt_accounts SET balance = balance + %s WHERE id = %s",
                        (delta, acct))
        return "ok"
    return fn


# ------------------------------------------------------------------- setup
def setup(args):
    admin = psycopg.connect(args.dsn.replace("/loadtest", "/defaultdb"), autocommit=True)
    admin.execute("CREATE DATABASE IF NOT EXISTS loadtest")
    admin.close()
    conn = psycopg.connect(args.dsn, autocommit=True)
    if args.reset:
        conn.execute("DROP TABLE IF EXISTS lt_transfers, lt_accounts")
    conn.execute("""CREATE TABLE IF NOT EXISTS lt_accounts (
        id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
        balance INT8 NOT NULL CHECK (balance >= 0))""")
    conn.execute("""CREATE TABLE IF NOT EXISTS lt_transfers (
        idempotency_key UUID PRIMARY KEY,
        src UUID NOT NULL, dst UUID NOT NULL, amount INT8 NOT NULL CHECK (amount > 0),
        created_at TIMESTAMPTZ NOT NULL DEFAULT now())""")
    n = conn.execute("SELECT count(*) FROM lt_accounts").fetchone()[0]
    if n != args.accounts:
        conn.execute("TRUNCATE lt_transfers")
        conn.execute("DELETE FROM lt_accounts WHERE true")
        conn.execute("INSERT INTO lt_accounts (balance) SELECT %s FROM generate_series(1,%s)",
                     (INITIAL_BALANCE, args.accounts))
    # spread ranges so every node holds data to serve
    try:
        conn.execute("ALTER TABLE lt_accounts SPLIT AT SELECT gen_random_uuid() "
                     "FROM generate_series(1,8)")
    except psycopg.Error:
        pass
    ids = [r[0] for r in conn.execute("SELECT id FROM lt_accounts")]
    conn.close()
    return ids


# --------------------------------------------------------------- monitoring
def http_get(url, timeout=2):
    with urllib.request.urlopen(url, timeout=timeout) as r:
        return r.read().decode()


def scrape_nodes(verbose=False):
    """Cumulative SQL statement count + open SQL connections per node.
    Tolerates labelled metrics (name{node_id="1"} 5) and falls back to summing
    per-statement counters if sql_query_count is missing."""
    out = {}
    for name, port in NODES.items():
        try:
            tot = {}
            for line in http_get(f"http://localhost:{port}/_status/vars").splitlines():
                if not line or line[0] == "#":
                    continue
                metric = line.split("{")[0].split(" ")[0]
                try:
                    tot[metric] = tot.get(metric, 0.0) + float(line.rsplit(" ", 1)[1])
                except (ValueError, IndexError):
                    pass
            q = tot.get("sql_query_count")
            if q is None:
                q = sum(tot.get(m, 0.0) for m in ("sql_select_count", "sql_insert_count",
                                                   "sql_update_count", "sql_delete_count"))
            out[name] = (q, tot.get("sql_conns", 0.0))
            if verbose:
                print(f"  metrics {name}: queries={q:.0f} conns={out[name][1]:.0f}")
        except Exception as e:
            out[name] = None  # node down / unreachable
            if verbose:
                print(f"  metrics {name}: UNREADABLE ({type(e).__name__}: {e})")
    return out


def scrape_haproxy(port):
    """Cumulative sessions per backend server (field 8 = stot)."""
    out = {}
    try:
        for line in http_get(f"http://localhost:{port}/;csv").splitlines():
            f = line.split(",")
            if len(f) > 17 and f[0] == "crdb_nodes" and f[1] in NODES:
                out[f[1]] = (int(f[7] or 0), f[17])
    except Exception:
        pass
    return out


def sampler(stop, samples, hap_port, interval=2.0):
    t0 = time.time()
    while not stop.wait(interval):
        samples.append({"t": time.time() - t0, "nodes": scrape_nodes(),
                        "haproxy": scrape_haproxy(hap_port)})


# ------------------------------------------------------------------- worker
def worker(args, ids, deadline, results, lock):
    state = {"conn": None}
    factory = lambda: psycopg.connect(args.dsn, autocommit=True, connect_timeout=5)  # noqa: E731
    local = []
    while time.time() < deadline:
        src, dst = random.sample(ids, 2)
        amount = random.randint(1, 100)
        key = uuid.uuid4()
        t = time.time()
        status, retries = "error", 0
        try:
            status, retries = run_tx(factory, state, transfer_fn(key, src, dst, amount))
            if random.random() < args.replay_rate:  # idempotent resend
                r2, _ = run_tx(factory, state, transfer_fn(key, src, dst, amount))
                status = "ok" if r2 == "replay" else "REPLAY_APPLIED_TWICE"
        except psycopg.errors.CheckViolation:
            status = "rejected"  # insufficient funds, expected business outcome
        except Exception as e:
            status = f"error:{type(e).__name__}"
        local.append((t, time.time() - t, status, retries))
    with lock:
        results.extend(local)


# ------------------------------------------------------------------ reports
def pct(xs, p):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(len(xs) * p))] if xs else 0.0


def report(args, results, samples, base, final, ids, base_hap):
    os.makedirs(args.out, exist_ok=True)
    t0 = min(r[0] for r in results)
    ok = [r for r in results if r[2] == "ok"]
    lat = [r[1] * 1000 for r in ok]
    dur = max(r[0] + r[1] for r in results) - t0
    errors = [r for r in results if r[2].startswith("error") or r[2] == "REPLAY_APPLIED_TWICE"]

    with open(f"{args.out}/requests.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["t_start_s", "latency_ms", "status", "retries"])
        for r in sorted(results):
            w.writerow([round(r[0] - t0, 3), round(r[1] * 1000, 2), r[2], r[3]])

    # per-node query delta over the whole run (counter reset => node restarted)
    node_q = {}
    for n in NODES:
        b, e = (base.get(n) or (0, 0))[0], (final.get(n) or (0, 0))[0]
        node_q[n] = e - b if e >= b else e
    total_q = sum(node_q.values()) or 1
    share = {n: node_q[n] / total_q for n in NODES}
    hap_sessions = {}
    last_hap = samples[-1]["haproxy"] if samples else {}
    for n in NODES:
        hap_sessions[n] = last_hap.get(n, (0,))[0] - base_hap.get(n, (0,))[0]
    hap_total = sum(hap_sessions.values()) or 1
    hap_share = {n: hap_sessions[n] / hap_total for n in NODES}
    # prefer SQL query share; fall back to HAProxy session share if metrics unreadable
    if sum(node_q.values()) > 0:
        util_source, util_share = "sql_query_count", share
    else:
        util_source, util_share = "haproxy_sessions", hap_share

    # invariants
    conn = psycopg.connect(args.dsn, autocommit=True)
    total, neg = conn.execute("SELECT sum(balance), count(*) FILTER (WHERE balance<0) "
                              "FROM lt_accounts").fetchone()
    ledger_rows = conn.execute("SELECT count(*) FROM lt_transfers").fetchone()[0]
    conn.close()
    conserved = int(total) == INITIAL_BALANCE * len(ids)

    summary = {
        "duration_s": round(dur, 1), "workers": args.workers,
        "transfers_ok": len(ok), "rejected_insufficient_funds":
            sum(1 for r in results if r[2] == "rejected"),
        "errors": len(errors), "retries_total": sum(r[3] for r in results),
        "throughput_tps": round(len(ok) / dur, 1),
        "latency_ms": {"p50": round(pct(lat, .5), 1), "p95": round(pct(lat, .95), 1),
                       "p99": round(pct(lat, .99), 1),
                       "mean": round(statistics.mean(lat), 1) if lat else 0},
        "sql_queries_per_node": node_q,
        "sql_query_share_per_node": {n: round(s, 3) for n, s in share.items()},
        "haproxy_sessions_per_node": hap_sessions,
        "haproxy_session_share_per_node": {n: round(v, 3) for n, v in hap_share.items()},
        "utilisation_source": util_source,
        "invariants": {"money_conserved": conserved, "negative_balances": neg,
                       "ledger_rows": ledger_rows},
        "all_nodes_utilised": all(s >= 0.15 for s in util_share.values()),
    }
    with open(f"{args.out}/summary.json", "w") as f:
        json.dump(summary, f, indent=2)
    with open(f"{args.out}/node_samples.json", "w") as f:
        json.dump(samples, f, indent=2)

    # ---- charts
    secs = {}
    for r in ok:
        secs[int(r[0] + r[1] - t0)] = secs.get(int(r[0] + r[1] - t0), 0) + 1
    xs = range(int(dur) + 1)
    fig, ax = plt.subplots(2, 2, figsize=(12, 8))
    ax[0][0].plot(xs, [secs.get(x, 0) for x in xs])
    ax[0][0].set(title="Throughput (successful transfers/s)", xlabel="seconds", ylabel="TPS")
    ax[0][1].hist(lat, bins=60)
    for p, c in ((.5, "g"), (.95, "orange"), (.99, "r")):
        ax[0][1].axvline(pct(lat, p), color=c, label=f"p{int(p*100)}={pct(lat,p):.0f}ms")
    ax[0][1].set(title="Latency distribution", xlabel="ms"); ax[0][1].legend()
    if util_source == "sql_query_count":
        ax[1][0].bar(list(NODES), [node_q[n] for n in NODES], color=["#4c78a8", "#f58518", "#54a24b"])
        ax[1][0].set(title="SQL queries served per node (/_status/vars)", ylabel="queries")
    else:
        ax[1][0].bar(list(NODES), [hap_sessions[n] for n in NODES], color=["#4c78a8", "#f58518", "#54a24b"])
        ax[1][0].set(title="Connections routed per node (HAProxy)", ylabel="sessions")
    for n in NODES:
        pts = [(s["t"], s["nodes"].get(n)) for s in samples]
        t = [p[0] for p in pts[1:]]
        rate = []
        for (t1, a), (t2, b) in zip(pts, pts[1:]):
            rate.append(max(0, (b[0] - a[0]) / (t2 - t1)) if a and b else 0)
        ax[1][1].plot(t, rate, label=n)
    ax[1][1].set(title="Per-node SQL queries/s (dip = killed node)", xlabel="seconds")
    ax[1][1].legend()
    fig.tight_layout()
    fig.savefig(f"{args.out}/loadtest.png", dpi=130)

    # ---- console
    print(json.dumps(summary, indent=2))
    print(f"\nWrote {args.out}/ (summary.json, requests.csv, node_samples.json, loadtest.png)")
    if not conserved or neg or errors:
        print("FAIL: invariant violated or errors seen"); return 1
    if not summary["all_nodes_utilised"]:
        print("WARN: a node served <15% of queries (expected if you killed it mid-run)")
    return 0


# --------------------------------------------------------------------- main
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dsn", default="postgresql://root@localhost:26257/loadtest?sslmode=disable")
    ap.add_argument("--workers", type=int, default=32)
    ap.add_argument("--duration", type=int, default=60, help="seconds")
    ap.add_argument("--accounts", type=int, default=1000)
    ap.add_argument("--replay-rate", type=float, default=0.05)
    ap.add_argument("--haproxy-port", type=int, default=8025)
    ap.add_argument("--out", default="loadtest/results")
    ap.add_argument("--reset", action="store_true", help="drop and recreate test tables")
    args = ap.parse_args()

    ids = setup(args)
    print(f"seeded {len(ids)} accounts; {args.workers} workers for {args.duration}s")
    base = scrape_nodes(verbose=True)
    base_hap = scrape_haproxy(args.haproxy_port)
    print("  haproxy:", base_hap or "UNREADABLE")
    stop, samples = threading.Event(), []
    threading.Thread(target=sampler, args=(stop, samples, args.haproxy_port), daemon=True).start()

    results, lock = [], threading.Lock()
    deadline = time.time() + args.duration
    threads = [threading.Thread(target=worker, args=(args, ids, deadline, results, lock))
               for _ in range(args.workers)]
    for t in threads: t.start()
    for t in threads: t.join()
    stop.set()
    final = scrape_nodes()
    raise SystemExit(report(args, results, samples, base, final, ids, base_hap))


if __name__ == "__main__":
    main()
