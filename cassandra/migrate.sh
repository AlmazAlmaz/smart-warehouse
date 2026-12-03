#!/usr/bin/env bash
# Applies versioned CQL migrations once. Applied versions are stored in warehouse.schema_migrations.
set -euo pipefail

: "${CASSANDRA_HOST:?}"
CQL=(cqlsh --request-timeout=60 "$CASSANDRA_HOST" 9042)

for attempt in $(seq 1 60); do
  if "${CQL[@]}" -e "SELECT now() FROM system.local" >/dev/null 2>&1; then
    break
  fi
  echo "waiting for cassandra ($attempt/60)"
  sleep 2
done

# dc1 is the data center of all three nodes (CASSANDRA_DC); RF=3 puts a replica of every row on each of them
"${CQL[@]}" -e "
  CREATE KEYSPACE IF NOT EXISTS warehouse
  WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 3} AND durable_writes = true;
  CREATE TABLE IF NOT EXISTS warehouse.schema_migrations (version text PRIMARY KEY, applied_at timestamp);"

for file in /migrations/*.cql; do
  version="$(basename "$file" .cql)"
  if "${CQL[@]}" -e "CONSISTENCY QUORUM; SELECT version FROM warehouse.schema_migrations WHERE version = '${version}'" \
      | grep -qw "$version"; then
    echo "skip ${version} (already applied)"
    continue
  fi
  echo "apply ${version}"
  "${CQL[@]}" -f "$file"
  "${CQL[@]}" -e "CONSISTENCY QUORUM; INSERT INTO warehouse.schema_migrations (version, applied_at) VALUES ('${version}', toTimestamp(now()))" >/dev/null
done

echo "cassandra migrations are up to date"
