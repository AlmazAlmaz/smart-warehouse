#!/usr/bin/env bash
# kill -9 of the consumer in the middle of a stream: nothing is lost and nothing is applied twice.
. "$(dirname "$0")/lib.sh"

SKU="SKU-CRASH-$(date +%s)"
COUNT=${1:-300}
trap 'docker start consumer >/dev/null' EXIT

step "$COUNT x PRODUCT_RECEIVED quantity=1 while the consumer is stopped"
docker stop consumer >/dev/null
for _ in $(seq 1 "$COUNT"); do
  send "{\"event_type\":\"PRODUCT_RECEIVED\",\"product_id\":\"$SKU\",\"zone_id\":\"ZONE-A\",\"quantity\":1}" >/dev/null
done

step "kill -9 in the middle of the backlog, three times"
for part in 1 2 3; do
  since=$(date -u +%Y-%m-%dT%H:%M:%SZ)
  docker start consumer >/dev/null
  until [ "$(docker logs --since "$since" consumer 2>&1 | grep -c 'outcome=applied')" -gt $((COUNT / 5)) ]; do sleep 0.1; done
  docker kill consumer >/dev/null
  echo "killed, available = $(available "$SKU" ZONE-A) of $COUNT"
done

step "Final start"
since=$(date -u +%Y-%m-%dT%H:%M:%SZ)
docker start consumer >/dev/null
wait_for "available = $COUNT" 120 is_available "$SKU" ZONE-A "$COUNT"
wait_for "lag is low" 120 lag_below 10
[ "$(available "$SKU" ZONE-A)" = "$COUNT" ] || fail "available = $(available "$SKU" ZONE-A)"
pass "exactly $COUNT; redelivered events skipped after the last start: $(docker logs --since "$since" consumer 2>&1 | grep -c 'outcome=duplicate' || true)"
