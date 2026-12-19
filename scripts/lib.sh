# shared helpers, sourced by the other scripts.

crdb_exec() {
    timeout -k 1s 6s docker compose exec -T --interactive=false "$@"
}

sql() {
    local node="$1"
    shift
    crdb_exec "$node" cockroach sql --insecure "$@"
}

pick_node() {
    local running node
    running=$(timeout -k 1s 3s docker compose ps --status running --services) || return 1
    for node in $running; do
        if [[ "$node" =~ ^crdb[123]$ ]] && sql "$node" -e 'select 1' >/dev/null 2>&1; then
            printf '%s\n' "$node"
            return 0
        fi
    done
    return 1
}

replica_gaps() {
    sql "$1" --format=csv -e \
        "select count(*) from crdb_internal.ranges where coalesce(array_length(replicas,1),0) < 3;" \
        | tail -n 1
}

proxy_states() {
    local csv
    csv=$(crdb_exec haproxy sh -c "wget -qO- 'http://127.0.0.1:8025/;csv'") || return 1
    awk -F, '$1 == "crdb_nodes" && $2 ~ /^crdb[123]$/ { print $2, $18 }' <<< "$csv"
}

proxy_matches() {
    local states="$1" stopped="${2:-}" node
    for node in crdb1 crdb2 crdb3; do
        if [ "$node" = "$stopped" ]; then
            grep -Eq "^$node (DOWN|MAINT)( |$)" <<< "$states" || return 1
        else
            grep -Fxq "$node UP" <<< "$states" || return 1
        fi
    done
}

published_sql_ready() {
    # Open a TCP connection to the published HAProxy port and send a
    # PostgreSQL SSLRequest. CockroachDB should answer with 'N' (no SSL).
    # python3 keeps this working the same in WSL and Linux.
    timeout -k 1s 6s python3 - <<'PY' >/dev/null 2>&1
import socket
import sys

try:
    with socket.create_connection(("127.0.0.1", 26257), timeout=5) as sock:
        sock.settimeout(5)
        sock.sendall(b"\x00\x00\x00\x08\x04\xd2\x16\x2f")
        sys.exit(0 if sock.recv(1) == b"N" else 1)
except OSError:
    sys.exit(1)
PY
}
