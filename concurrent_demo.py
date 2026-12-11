"""Concurrent-transfers demo against the running API (needs the API + cluster up).

Run from the repo root:  python tests/concurrent_demo.py
Optional:                python tests/concurrent_demo.py http://localhost:8000
"""
import sys
import uuid
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

import httpx

BASE = sys.argv[1] if len(sys.argv) > 1 else "http://localhost:8000"
PAIRS = 10               # 10 sender accounts + 10 receiver accounts
PER_PAIR = 10            # 10 transfers per pair -> 100 transfers at the same time
START = 100_000          # each sender starts with 1000.00 EGP
client = httpx.Client(base_url=BASE, timeout=60)


def new_account(name, balance):
    r = client.post("/accounts", json={"account_name": name, "opening_balance_minor": balance})
    r.raise_for_status()
    return r.json()["id"]


def balance(account_id):
    return client.get(f"/accounts/{account_id}").json()["balance_minor"]


def send(src, dst, amount, key):
    r = client.post("/transfers", headers={"Idempotency-Key": key},
                    json={"from_account": src, "to_account": dst, "amount_minor": amount})
    return r.status_code


print("Creating accounts...")
senders = [new_account(f"demo-sender-{i}", START) for i in range(PAIRS)]
receivers = [new_account(f"demo-receiver-{i}", 0) for i in range(PAIRS)]
total_before = PAIRS * START

# ---- Test 1: many different transfers at the same time ----
jobs = [(senders[i], receivers[i], 1, str(uuid.uuid4()))
        for i in range(PAIRS) for _ in range(PER_PAIR)]
print(f"\nTest 1: sending {len(jobs)} transfers at the same time...")
with ThreadPoolExecutor(max_workers=20) as pool:
    codes = list(pool.map(lambda j: send(*j), jobs))
print("Status codes:", dict(Counter(codes)), " (201 = done, 503 = busy, try again)")
ok = codes.count(201)
total_after = sum(balance(a) for a in senders + receivers)
print(f"Money before: {total_before}   Money after: {total_after}")
test1 = total_after == total_before and sum(balance(r) for r in receivers) == ok
print("TEST 1:", "PASS - no money lost or created" if test1 else "FAIL")

# ---- Test 2: the SAME transfer sent 20 times at the same time ----
src, dst, key = senders[0], receivers[0], str(uuid.uuid4())
before = balance(src)
print("\nTest 2: sending the SAME transfer (same key) 20 times at once...")
with ThreadPoolExecutor(max_workers=20) as pool:
    codes = list(pool.map(lambda _: send(src, dst, 1, key), range(20)))
print("Status codes:", dict(Counter(codes)), " (expect one 201, the rest 200)")
moved = before - balance(src)
print(f"Money moved: {moved} (expected 1)")
print("TEST 2:", "PASS - it moved only once" if moved == 1 else "FAIL")
