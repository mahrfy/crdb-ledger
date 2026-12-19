#!/usr/bin/env python3
"""End-to-end load test for the crdb-ledger app and cluster.

Creates a fresh ledger_loadtest database from the app schema, starts the
FastAPI app (unless --api-url is given), sends concurrent idempotent
POST /transfers requests, and replays about 5% of them to confirm they are
no-ops. Node /_status/vars and HAProxy stats are sampled during the run, then
the test checks balance and double-entry invariants.

Run:   python loadtest/loadtest.py --workers 32 --duration 60
Chaos: bash scripts/chaos-loadtest.sh crdb2 10 15
"""
import argparse
import csv
import json
import os
import random
import re
import socket
import statistics
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from pathlib import Path

import psycopg

try:  # charts are optional when only JSON results are needed
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt  # noqa: E402
except ImportError:  # pragma: no cover - reported at runtime
    plt = None

INITIAL_BALANCE = 1_000_000  # minor units per seeded account
NODES = {"crdb1": 8080, "crdb2": 8081, "crdb3": 8082}  # console/health ports
REPO_ROOT = Path(__file__).resolve().parent.parent
LOADTEST_DB = "ledger_loadtest"
PROTECTED_DATABASES = {"ledger", "defaultdb", "postgres", "system"}
SAMPLE_INTERVAL = 2.0


# ---- helpers ----
def http_get(url, timeout=2.0):
    with urllib.request.urlopen(url, timeout=timeout) as r:
        return r.read().decode()


def post_transfer(api_url, payload, key, timeout=15.0):
    """POST /transfers. Returns (http_status, parsed_json_body)."""
    req = urllib.request.Request(
        api_url.rstrip("/") + "/transfers",
        data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json", "Idempotency-Key": key},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read()
            return r.status, json.loads(raw or b"{}")
    except urllib.error.HTTPError as e:
        raw = e.read()
        try:
            body = json.loads(raw or b"{}")
        except ValueError:
            body = {"detail": raw.decode(errors="replace")[:200]}
        return e.code, body


def db_name_from_dsn(dsn):
    return urllib.parse.urlparse(dsn).path.lstrip("/") or "defaultdb"


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


# ---- database setup ----
def schema_statements():
    """Application schema + indexes, without CREATE DATABASE / USE lines."""
    statements = []
    for rel in ("schema.sql", "indexes.sql"):
        raw = (REPO_ROOT / "DB Schema" / rel).read_text()
        raw = "\n".join(line for line in raw.splitlines()
                        if not line.lstrip().startswith("--"))
        raw = re.sub(r"(?im)^\s*(CREATE DATABASE|USE)\b[^;]*;\s*", "", raw)
        for chunk in raw.split(";"):
            chunk = chunk.strip()
            if chunk:
                statements.append(chunk)
    return statements


def prepare_database(admin_dsn, dsn, accounts):
    dbname = db_name_from_dsn(dsn)
    if dbname in PROTECTED_DATABASES:
        raise SystemExit(f"refusing to use protected database {dbname!r}; use {LOADTEST_DB!r}")
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", dbname):
        raise SystemExit(f"unsafe database name {dbname!r}")

    # This database belongs to the load test, so every run starts from a
    # clean copy of the application schema.
    admin = psycopg.connect(admin_dsn, autocommit=True, connect_timeout=5)
    admin.execute(f"DROP DATABASE IF EXISTS {dbname} CASCADE")
    admin.execute(f"CREATE DATABASE {dbname}")
    admin.close()

    conn = psycopg.connect(dsn, autocommit=True, connect_timeout=5)
    for statement in schema_statements():
        conn.execute(statement)

    rows = conn.execute(
        "INSERT INTO accounts (account_name, currency_code, balance_minor) "
        "SELECT 'Load test ' || CAST(g AS STRING), 'USD', %s "
        "FROM generate_series(1, %s) AS g RETURNING id",
        (INITIAL_BALANCE, accounts),
    ).fetchall()
    ids = [str(r[0]) for r in rows]

    # Spread the seeded accounts over several ranges so every node can own
    # leaseholders. Best effort only: range splits are for speed, not
    # correctness.
    try:
        conn.execute(
            "ALTER TABLE accounts SPLIT AT SELECT gen_random_uuid() FROM generate_series(1, 8)"
        )
    except psycopg.Error as exc:
        print(f"  note: range pre-split skipped ({type(exc).__name__}: {exc})")
    conn.close()
    return ids


# ---- API process ----
def start_api(dsn, log_path):
    port = free_port()
    url = f"http://127.0.0.1:{port}"
    env = os.environ.copy()
    env["DATABASE_URL"] = dsn
    log = open(log_path, "w")
    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "api.main:app", "--host", "127.0.0.1",
         "--port", str(port), "--log-level", "info"],
        cwd=str(REPO_ROOT), env=env, stdout=log, stderr=subprocess.STDOUT,
    )
    deadline = time.time() + 20
    while time.time() < deadline:
        if proc.poll() is not None:
            log.close()
            raise SystemExit(f"API process exited early (rc={proc.returncode}); see {log_path}")
        try:
            http_get(f"{url}/health", timeout=2)  # raises until the API + database respond
            log.flush()
            return url, proc, log
        except Exception:
            time.sleep(0.25)
    stop_api(proc, log)
    raise SystemExit(f"API did not become healthy within 20s; see {log_path}")


def stop_api(proc, log):
    if proc is not None and proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)
    if log is not None:
        log.close()


# ---- sampling ----
def scrape_nodes(verbose=False):
    """Per node: readiness (HTTP health) and cumulative SQL counters."""
    out = {}
    for name, port in NODES.items():
        entry = {"ready": False, "sql_queries": None, "sql_conns": None}
        try:
            http_get(f"http://127.0.0.1:{port}/health?ready=1", timeout=2)
            entry["ready"] = True
        except urllib.error.HTTPError:
            entry["ready"] = False
        except Exception:
            entry["ready"] = False
        try:
            totals = {}
            for line in http_get(f"http://127.0.0.1:{port}/_status/vars", timeout=2).splitlines():
                if not line or line[0] == "#":
                    continue
                metric = line.split("{")[0].split(" ")[0]
                try:
                    totals[metric] = totals.get(metric, 0.0) + float(line.rsplit(" ", 1)[1])
                except (ValueError, IndexError):
                    pass
            q = totals.get("sql_query_count")
            if q is None:
                q = sum(totals.get(m, 0.0) for m in (
                    "sql_select_count", "sql_insert_count", "sql_update_count", "sql_delete_count"))
            entry["sql_queries"] = q
            entry["sql_conns"] = totals.get("sql_conns", 0.0)
            if verbose:
                print(f"  metrics {name}: queries={q:.0f} conns={entry['sql_conns']:.0f}")
        except Exception as exc:
            if verbose:
                print(f"  metrics {name}: UNREADABLE ({type(exc).__name__})")
        out[name] = entry
    return out


def scrape_haproxy(port):
    """Cumulative sessions per backend (field 8, stot) and current status."""
    out = {}
    try:
        for line in http_get(f"http://127.0.0.1:{port}/;csv", timeout=2).splitlines():
            f = line.split(",")
            if len(f) > 17 and f[0] == "crdb_nodes" and f[1] in NODES:
                out[f[1]] = (int(f[7] or 0), f[17])
    except Exception:
        pass
    return out


def sampler(stop, samples, hap_port, interval=SAMPLE_INTERVAL):
    t0 = time.time()
    while not stop.wait(interval):
        samples.append({
            "t": round(time.time() - t0, 2),
            "nodes": scrape_nodes(),
            "haproxy": scrape_haproxy(hap_port),
        })


def counter_total(values):
    """Total increase of a cumulative counter, tolerating gaps and resets."""
    total = 0.0
    prev = None
    for value in values:
        if value is None:
            continue
        if prev is not None and value >= prev:
            total += value - prev
        prev = value
    return total


# ---- workload ----
def worker(api_url, ids, deadline, replay_rate, results, lock):
    local = []
    while time.time() < deadline:
        src, dst = random.sample(ids, 2)
        amount = random.randint(1, 100)
        key = str(uuid.uuid4())
        payload = {"from_account": src, "to_account": dst, "amount_minor": amount}
        started = time.time()
        status, http_status, transfer_id = "error:no_response", None, None
        try:
            http_status, body = post_transfer(api_url, payload, key)
            if http_status == 201:
                status = "ok"
                transfer_id = body.get("transfer_id")
            elif http_status == 200 and body.get("replayed") is True:
                status, transfer_id = "replay", body.get("transfer_id")
            elif http_status == 409:
                status = "rejected"  # insufficient funds: normal business outcome
            else:
                status = f"error:http_{http_status}"
        except Exception as exc:
            status = f"error:{type(exc).__name__}"
        elapsed = time.time() - started

        replay_checked = False
        if status == "ok" and random.random() < replay_rate:
            replay_checked = True
            try:
                code2, body2 = post_transfer(api_url, payload, key)
                if not (code2 == 200 and body2.get("replayed") is True
                        and body2.get("transfer_id") == transfer_id):
                    status = f"error:replay_mismatch_http_{code2}"
            except Exception as exc:
                status = f"error:replay_{type(exc).__name__}"
        local.append((started, elapsed, status, http_status, replay_checked))
    with lock:
        results.extend(local)


# ---- results ----
def pct(xs, p):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(len(xs) * p))] if xs else 0.0


def report(args, results, samples, base, final, base_hap, final_hap):
    os.makedirs(args.out, exist_ok=True)
    t0 = min(r[0] for r in results) if results else time.time()
    ok = [r for r in results if r[2] == "ok"]
    lat = [r[1] * 1000 for r in ok]
    dur = (max(r[0] + r[1] for r in results) - t0) if results else 0.0
    errors = [r for r in results if r[2].startswith("error")]
    replays_verified = sum(1 for r in results if r[4] and not r[2].startswith("error"))
    replay_checked_total = sum(1 for r in results if r[4])

    with open(os.path.join(args.out, "requests.csv"), "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["t_start_s", "latency_ms", "status", "http_status", "replay_checked"])
        for r in sorted(results):
            w.writerow([round(r[0] - t0, 3), round(r[1] * 1000, 2), r[2], r[3] or "", int(r[4])])

    # per-node SQL query totals from the sampled counter chain (base -> samples -> final)
    node_q, node_conns = {}, {}
    for n in NODES:
        q_series = [base.get(n, {}).get("sql_queries")]
        q_series += [s["nodes"].get(n, {}).get("sql_queries") for s in samples]
        q_series.append(final.get(n, {}).get("sql_queries"))
        node_q[n] = counter_total(q_series)

        c_series = [base.get(n, {}).get("sql_conns")]
        c_series += [s["nodes"].get(n, {}).get("sql_conns") for s in samples]
        c_series.append(final.get(n, {}).get("sql_conns"))
        node_conns[n] = counter_total(c_series)

    total_q = sum(node_q.values()) or 1.0
    share = {n: node_q[n] / total_q for n in NODES}

    # HAProxy routed sessions per backend
    hap_sessions = {}
    for n in NODES:
        series = [base_hap.get(n, (0, ""))[0]]
        series += [s["haproxy"].get(n, (0, ""))[0] for s in samples]
        series.append(final_hap.get(n, (0, ""))[0])
        hap_sessions[n] = counter_total(series)
    hap_total = sum(hap_sessions.values()) or 1.0
    hap_share = {n: hap_sessions[n] / hap_total for n in NODES}
    if total_q > 0:
        util_source, util_share = "sql_query_count", share
    else:
        util_source, util_share = "haproxy_sessions", hap_share

    ready_samples = {n: {"ready": 0, "not_ready": 0} for n in NODES}
    for s in samples:
        for n in NODES:
            if s["nodes"].get(n, {}).get("ready"):
                ready_samples[n]["ready"] += 1
            else:
                ready_samples[n]["not_ready"] += 1
    node_down_observed = [n for n in NODES if ready_samples[n]["not_ready"] > 0]
    node_down_seconds = {
        n: round(ready_samples[n]["not_ready"] * SAMPLE_INTERVAL, 1)
        for n in node_down_observed
    }

    # invariants checked in the load-test database itself
    conn = psycopg.connect(args.dsn, autocommit=True, connect_timeout=5)
    total, neg, accounts_count = conn.execute(
        "SELECT coalesce(sum(balance_minor), 0), count(*) FILTER (WHERE balance_minor < 0), "
        "count(*) FROM accounts").fetchone()
    transfer_rows = conn.execute("SELECT count(*) FROM transfers").fetchone()[0]
    view_rows = conn.execute("SELECT count(*) FROM ledger_entries").fetchone()[0]
    view_net = conn.execute(
        "SELECT coalesce(sum(CASE WHEN side = 'debit' THEN -amount_minor ELSE amount_minor END), 0) "
        "FROM ledger_entries").fetchone()[0]
    conn.close()
    conserved = int(total) == INITIAL_BALANCE * accounts_count
    balanced_view = (view_rows == 2 * transfer_rows) and (int(view_net) == 0)

    summary = {
        "driver": "HTTP POST /transfers -> FastAPI (api.main) -> repo.transfer -> HAProxy -> CockroachDB",
        "database": db_name_from_dsn(args.dsn),
        "duration_s": round(dur, 1),
        "workers": args.workers,
        "transfers_ok": len(ok),
        "replays_checked": replay_checked_total,
        "replays_verified_noop": replays_verified,
        "rejected_insufficient_funds": sum(1 for r in results if r[2] == "rejected"),
        "errors": len(errors),
        "error_samples": [r[2] for r in errors[:5]],
        "throughput_tps": round(len(ok) / dur, 1) if dur else 0.0,
        "latency_ms": {
            "p50": round(pct(lat, .5), 1),
            "p95": round(pct(lat, .95), 1),
            "p99": round(pct(lat, .99), 1),
            "mean": round(statistics.mean(lat), 1) if lat else 0.0,
        },
        "sql_queries_per_node": {n: round(v, 1) for n, v in node_q.items()},
        "sql_query_share_per_node": {n: round(v, 3) for n, v in share.items()},
        "sql_conns_per_node": {n: round(v, 1) for n, v in node_conns.items()},
        "haproxy_sessions_per_node": {n: round(v, 1) for n, v in hap_sessions.items()},
        "haproxy_session_share_per_node": {n: round(v, 3) for n, v in hap_share.items()},
        "utilisation_source": util_source,
        "node_ready_samples": ready_samples,
        "node_down_observed": node_down_observed,
        "node_down_seconds_approx": node_down_seconds,
        "invariants": {
            "money_conserved": conserved,
            "total_balance_minor": int(total),
            "expected_total_minor": INITIAL_BALANCE * accounts_count,
            "negative_balances": int(neg),
            "accounts": int(accounts_count),
            "ledger_rows": int(transfer_rows),
            "ledger_entry_rows": int(view_rows),
            "ledger_entries_balanced": balanced_view,
        },
        "all_nodes_utilised": all(s >= 0.15 for s in util_share.values()),
    }
    with open(os.path.join(args.out, "summary.json"), "w") as f:
        json.dump(summary, f, indent=2)
    with open(os.path.join(args.out, "node_samples.json"), "w") as f:
        json.dump(samples, f, indent=2)

    # ---- charts
    if plt is not None:
        secs = {}
        for r in ok:
            secs[int(r[0] + r[1] - t0)] = secs.get(int(r[0] + r[1] - t0), 0) + 1
        xs = list(range(int(dur) + 1))
        fig, ax = plt.subplots(2, 2, figsize=(12, 8))
        ax[0][0].plot(xs, [secs.get(x, 0) for x in xs])
        ax[0][0].set(title="Throughput (successful transfers/s)", xlabel="seconds", ylabel="TPS")
        ax[0][1].hist(lat, bins=60)
        for p, c in ((.5, "g"), (.95, "orange"), (.99, "r")):
            ax[0][1].axvline(pct(lat, p), color=c, label=f"p{int(p*100)}={pct(lat, p):.0f}ms")
        ax[0][1].set(title="Latency distribution", xlabel="ms")
        ax[0][1].legend()
        if util_source == "sql_query_count":
            ax[1][0].bar(list(NODES), [node_q[n] for n in NODES], color=["#4c78a8", "#f58518", "#54a24b"])
            ax[1][0].set(title="SQL queries served per node (/_status/vars)", ylabel="queries")
        else:
            ax[1][0].bar(list(NODES), [hap_sessions[n] for n in NODES], color=["#4c78a8", "#f58518", "#54a24b"])
            ax[1][0].set(title="Connections routed per node (HAProxy)", ylabel="sessions")
        for n in NODES:
            pts = [(s["t"], (s["nodes"].get(n) or {}).get("sql_queries")) for s in samples]
            t = [p[0] for p in pts[1:]]
            rate = []
            for (_, a), (_, b) in zip(pts, pts[1:]):
                rate.append(max(0, (b - a) / SAMPLE_INTERVAL) if a is not None and b is not None else 0)
            ax[1][1].plot(t, rate, label=n)
        ax[1][1].set(title="Per-node SQL queries/s (drop to 0 = node down)", xlabel="seconds")
        ax[1][1].legend()
        fig.tight_layout()
        fig.savefig(os.path.join(args.out, "loadtest.png"), dpi=130)
        plt.close(fig)

    print(json.dumps(summary, indent=2))
    print(f"\nWrote {args.out}/ (summary.json, requests.csv, node_samples.json, loadtest.png)")
    if not conserved or neg or not balanced_view or errors:
        print("FAIL: invariant violated or request errors seen")
        return 1
    if len(ok) != transfer_rows:
        print(f"FAIL: successful responses ({len(ok)}) != transfer rows ({transfer_rows})")
        return 1
    if replays_verified != replay_checked_total:
        print("FAIL: a replay was not a verified no-op")
        return 1
    if not summary["all_nodes_utilised"]:
        print("WARN: a node served <15% of queries (expected if it was down for much of the run)")
    return 0


# ---- entry point ----
def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dsn", default=f"postgresql://root@localhost:26257/{LOADTEST_DB}?sslmode=disable",
                    help="database the load test recreates; the API is pointed at it")
    ap.add_argument("--admin-dsn", default="postgresql://root@localhost:26257/defaultdb?sslmode=disable")
    ap.add_argument("--api-url", default=None,
                    help="use an already running API instead of starting uvicorn (it must use --dsn)")
    ap.add_argument("--workers", type=int, default=32)
    ap.add_argument("--duration", type=int, default=60, help="seconds")
    ap.add_argument("--accounts", type=int, default=1000)
    ap.add_argument("--replay-rate", type=float, default=0.05)
    ap.add_argument("--haproxy-port", type=int, default=8025)
    ap.add_argument("--out", default="loadtest/results")
    ap.add_argument("--ready-file", default=None,
                    help="write a timestamp here right before the workers start (used by the chaos script)")
    ap.add_argument("--reset", action="store_true",
                    help="accepted for compatibility; the load-test database is rebuilt on every run")
    args = ap.parse_args()

    if plt is None:
        raise SystemExit("matplotlib is required: pip install -r requirements-dev.txt")
    os.makedirs(args.out, exist_ok=True)

    ids = prepare_database(args.admin_dsn, args.dsn, args.accounts)
    print(f"seeded {len(ids)} accounts in {db_name_from_dsn(args.dsn)}")

    proc = log = None
    api_url = args.api_url
    if not api_url:
        api_url, proc, log = start_api(args.dsn, os.path.join(args.out, "api.log"))
        print(f"started API at {api_url} (log: {args.out}/api.log)")
    try:
        base = scrape_nodes(verbose=True)
        base_hap = scrape_haproxy(args.haproxy_port)
        print("  haproxy:", base_hap or "UNREADABLE")
        stop, samples = threading.Event(), []
        threading.Thread(
            target=sampler, args=(stop, samples, args.haproxy_port), daemon=True
        ).start()

        results, lock = [], threading.Lock()
        deadline = time.time() + args.duration
        if args.ready_file:
            Path(args.ready_file).write_text(str(time.time()))
        print(f"{args.workers} workers for {args.duration}s against {api_url}")
        threads = [
            threading.Thread(target=worker,
                             args=(api_url, ids, deadline, args.replay_rate, results, lock))
            for _ in range(args.workers)
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        stop.set()
        final = scrape_nodes()
        final_hap = scrape_haproxy(args.haproxy_port)
        rc = report(args, results, samples, base, final, base_hap, final_hap)
    finally:
        stop_api(proc, log)
    raise SystemExit(rc)


if __name__ == "__main__":
    main()
