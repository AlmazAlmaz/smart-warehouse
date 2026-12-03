#!/usr/bin/env bash
# Why the writes use QUORUM and not ALL: with CL=ALL one dead node stops the whole processing.
# Also the way to see cassandra_write_errors_total grow. QUORUM is restored at the end.
. "$(dirname "$0")/lib.sh"
cd "$(dirname "$0")/.."

SKU="SKU-ALL-$(date +%s)"
restore() {
  docker start cassandra-2 >/dev/null
  CASSANDRA_WRITE_CONSISTENCY=QUORUM docker compose up -d --no-deps consumer >/dev/null 2>&1
}
trap restore EXIT

write_errors() { curl -fsS "$CONSUMER/metrics" | awk '/^cassandra_write_errors_total/ {print int($2)}'; }
write_errors_above() { [ "$(write_errors)" -gt "$1" ]; }

step "Consumer with CASSANDRA_WRITE_CONSISTENCY=ALL"
CASSANDRA_WRITE_CONSISTENCY=ALL docker compose up -d --no-deps consumer
wait_for "consumer /health = 200" 60 health_is 200

step "docker stop cassandra-2"
docker stop cassandra-2
send "{\"event_type\":\"PRODUCT_RECEIVED\",\"product_id\":\"$SKU\",\"zone_id\":\"ZONE-A\",\"quantity\":100}"
wait_for "cassandra_write_errors_total grows" 60 write_errors_above 2
docker logs --since 30s consumer 2>&1 | grep 'batch write failed' | tail -1 | cut -c1-240

step "Back to QUORUM, the node is still down"
CASSANDRA_WRITE_CONSISTENCY=QUORUM docker compose up -d --no-deps consumer
wait_for "the same event is processed: available = 100" 60 is_available "$SKU" ZONE-A 100

step "docker start cassandra-2"
docker start cassandra-2
wait_for "3 nodes UN" 120 nodes_up 3
