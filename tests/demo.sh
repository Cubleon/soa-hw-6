#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
run_id="HW6-$(date +%s)-$$"

test_service() {
    docker compose exec -T wms python -m tests.e2e "$1" "$run_id"
}

wait_for_nodes() {
    local expected="$1" status up
    for ((i = 0; i < 45; i++)); do
        if status="$(docker exec cassandra-1 nodetool status 2>/dev/null)"; then
            up="$(awk '$1 == "UN" {n++} END {print n+0}' <<< "$status")"
            if [[ "$up" == "$expected" ]]; then
                printf '%s\n' "$status"
                return
            fi
        fi
        sleep 2
    done
    echo "Expected $expected Up/Normal Cassandra nodes" >&2
    return 1
}

test_service functional
test_service seed_failover
wait_for_nodes 3

# Restore the demo services if an assertion fails during either outage.
restore() {
    docker start cassandra-2 >/dev/null || true
    docker compose start consumer >/dev/null || true
}
trap restore EXIT

docker stop cassandra-2 >/dev/null
wait_for_nodes 2
test_service failover
docker start cassandra-2 >/dev/null
wait_for_nodes 3

docker compose stop consumer
test_service stage_partial_batch
docker compose start consumer
test_service replay

docker compose stop consumer
test_service publish_backlog
test_service alert
docker compose start consumer
test_service metrics
trap - EXIT
echo "All Smart Warehouse demo checks passed ($run_id)."
