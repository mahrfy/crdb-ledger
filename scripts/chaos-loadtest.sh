#!/usr/bin/env bash
# Run the end-to-end load test, stop one CockroachDB node while requests are
# flowing, bring it back after a short outage, and return the load test result.
set -euo pipefail
cd "$(dirname "$0")/.."

node="${1:-crdb2}"
delay="${2:-10}"
down="${3:-15}"
if [[ ! "$node" =~ ^crdb[123]$ ]] || ! [[ "$delay" =~ ^[0-9]+$ ]] || ! [[ "$down" =~ ^[0-9]+$ ]]; then
  echo "usage: $0 [crdb1|crdb2|crdb3] [seconds-before-node-stop] [seconds-node-stays-down]" >&2
  exit 2
fi
out="${OUT:-loadtest/chaos-results}"

python_bin="${PYTHON:-python3}"
"$python_bin" -c 'import psycopg, matplotlib, uvicorn' >/dev/null 2>&1 || {
  echo "Install dependencies first: python3 -m pip install -r requirements-dev.txt" >&2
  exit 2
}

ready_file="$(mktemp)"
cleanup() {
  rm -f "$ready_file"
  if [[ "${node_stopped:-0}" == 1 ]]; then
    echo "Restarting $node..."
    docker compose start "$node" >/dev/null || echo "WARNING: could not restart $node; run: make up" >&2
  fi
}
trap cleanup EXIT INT TERM

"$python_bin" loadtest/loadtest.py --workers 32 --duration 60 --out "$out" \
  --ready-file "$ready_file" &
load_pid=$!

# Wait until setup is finished and requests are actually flowing before
# counting the delay; otherwise a node could be stopped while the load test
# is still creating its database.
for _ in $(seq 1 90); do
  [ -s "$ready_file" ] && break
  if ! kill -0 "$load_pid" 2>/dev/null; then
    echo "ERROR: load test exited during setup" >&2
    wait "$load_pid" || true
    exit 1
  fi
  sleep 1
done
if [ ! -s "$ready_file" ]; then
  echo "ERROR: load test did not start its workload within 90s" >&2
  kill "$load_pid" 2>/dev/null || true
  exit 2
fi

echo "Load test running (PID $load_pid). Stopping $node in ${delay}s for ${down}s..."
sleep "$delay"
make kill-node node="$node"
node_stopped=1
echo "$node stopped; load test continues through HAProxy."
sleep "$down"
echo "Restarting $node while the load test is still running..."
make restart-node node="$node"
node_stopped=0
bash scripts/wait-ready.sh || echo "WARNING: cluster was not fully ready before the load test ended" >&2
load_status=0
wait "$load_pid" || load_status=$?
exit "$load_status"
