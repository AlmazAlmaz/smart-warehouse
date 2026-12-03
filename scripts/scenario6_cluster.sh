#!/usr/bin/env bash
# Scenario 6: the system works with one Cassandra node down; CL=ONE / QUORUM / ALL with a dead node.
. "$(dirname "$0")/lib.sh"

SKU="SKU-006-$(date +%s)"
trap 'docker start cassandra-2 cassandra-3 >/dev/null' EXIT

compare_levels() {
  for level in ONE QUORUM ALL; do
    if cql "SELECT available_quantity FROM inventory_by_product_zone WHERE product_id = '$SKU' AND zone_id = 'ZONE-A'" "$level" >/dev/null 2>/tmp/cl_error; then
      echo "  CL=$level: OK"
    else
      echo "  CL=$level: $(grep -oE 'Cannot achieve consistency level [A-Z]+|required_replicas[^}]*' /tmp/cl_error | sort -u | tr '\n' ' ')"
    fi
  done
  rm -f /tmp/cl_error
}

step "3 nodes are up"
docker exec cassandra-1 nodetool status
wait_for "3 nodes UN" 60 nodes_up 3

step "PRODUCT_RECEIVED $SKU quantity=200"
send "{\"event_type\":\"PRODUCT_RECEIVED\",\"product_id\":\"$SKU\",\"zone_id\":\"ZONE-A\",\"quantity\":200}"
wait_for "available = 200" 30 is_available "$SKU" ZONE-A 200
errors_before=$(curl -fsS "$CONSUMER/metrics" | awk '/^cassandra_write_errors_total/ {print int($2)}')

step "docker stop cassandra-2"
docker stop cassandra-2
wait_for "2 nodes UN" 60 nodes_up 2
docker exec cassandra-1 nodetool status | grep -E '^(UN|DN)'

step "PRODUCT_SHIPPED quantity=50 with one node down"
send "{\"event_type\":\"PRODUCT_SHIPPED\",\"product_id\":\"$SKU\",\"zone_id\":\"ZONE-A\",\"quantity\":50}"
wait_for "available = 150" 30 is_available "$SKU" ZONE-A 150
wait_for "consumer /health = 200" 10 health_is 200
errors_after=$(curl -fsS "$CONSUMER/metrics" | awk '/^cassandra_write_errors_total/ {print int($2)}')
echo "cassandra_write_errors_total: $errors_before -> $errors_after"

step "Consistency levels with 1 of 3 nodes down"
compare_levels

step "docker stop cassandra-3: no quorum, the consumer waits and does not lose events"
docker stop cassandra-3
send "{\"event_type\":\"PRODUCT_SHIPPED\",\"product_id\":\"$SKU\",\"zone_id\":\"ZONE-A\",\"quantity\":30}"
wait_for "consumer /health = 503" 30 health_is 503
curl -s "$CONSUMER/health"; echo
echo "Consistency levels with 2 of 3 nodes down"
compare_levels
wait_for "lag grows" 60 lag_above 5

step "docker start cassandra-2 cassandra-3"
docker start cassandra-2 cassandra-3
wait_for "3 nodes UN" 180 nodes_up 3
wait_for "consumer /health = 200" 90 health_is 200
wait_for "the delayed event is processed: available = 120" 60 is_available "$SKU" ZONE-A 120
wait_for "lag is back to normal" 90 lag_below 5
docker exec cassandra-1 nodetool status | grep -E '^(UN|DN)'
