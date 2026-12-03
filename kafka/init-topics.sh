#!/usr/bin/env bash
# Creates the topics (idempotent) and prints their layout.
set -euo pipefail

: "${BOOTSTRAP_SERVERS:?}" "${TOPIC:?}" "${DLQ_TOPIC:?}" "${PARTITIONS:?}"

create() {
  local topic="$1" partitions="$2" retention_ms="$3"
  kafka-topics --bootstrap-server "$BOOTSTRAP_SERVERS" --create --if-not-exists \
    --topic "$topic" --partitions "$partitions" --replication-factor 1 \
    --config retention.ms="$retention_ms"
}

# 7 days: processed_events in Cassandra lives longer (14 days), so every redelivered event is recognised as a duplicate
create "$TOPIC" "$PARTITIONS" 604800000
# 30 days: time to investigate and replay failed events
create "$DLQ_TOPIC" 1 2592000000

kafka-topics --bootstrap-server "$BOOTSTRAP_SERVERS" --describe --topic "$TOPIC"
kafka-topics --bootstrap-server "$BOOTSTRAP_SERVERS" --describe --topic "$DLQ_TOPIC"
echo "topics are ready"
