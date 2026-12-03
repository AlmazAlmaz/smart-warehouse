#!/usr/bin/env bash
# Scenario 7: a stopped consumer -> lag grows -> alert fires -> consumer is started -> lag goes down.
# The WMS generator must be running: it is the load.
. "$(dirname "$0")/lib.sh"

trap 'docker start consumer >/dev/null' EXIT

step "/health and /metrics"
wait_for "consumer /health = 200" 60 health_is 200
curl -s "$CONSUMER/health"; echo
curl -fsS "$CONSUMER/metrics" | grep -E '^(consumer_lag|events_processed_total|cassandra_write_errors_total|event_processing_duration_seconds_count)'
wait_for "lag is low" 60 lag_below 10
wait_for "alert ConsumerLagHigh is inactive" 60 alert_is ConsumerLagHigh inactive

step "docker stop consumer"
docker stop consumer
for _ in 1 2 3 4; do sleep 3; echo "lag = $(lag)"; done
wait_for "lag is above the threshold (20)" 120 lag_above 20
wait_for "alert ConsumerLagHigh is firing" 90 alert_is ConsumerLagHigh firing
wait_for "alert ConsumerDown is firing" 60 alert_is ConsumerDown firing

step "docker start consumer"
docker start consumer
wait_for "consumer /health = 200" 60 health_is 200
wait_for "lag is low again" 90 lag_below 10
wait_for "alert ConsumerLagHigh is inactive" 60 alert_is ConsumerLagHigh inactive
