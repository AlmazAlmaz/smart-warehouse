# Helpers of the demo scripts. Needs only bash, curl and docker.
set -euo pipefail

WMS=${WMS_URL:-http://localhost:8000}
CONSUMER=${CONSUMER_URL:-http://localhost:8001}
LAG_EXPORTER=${LAG_EXPORTER_URL:-http://localhost:8002}
PROMETHEUS=${PROMETHEUS_URL:-http://localhost:9090}

step() { printf '\n\033[1m== %s\033[0m\n' "$*"; }
fail() { printf '\033[31mFAIL: %s\033[0m\n' "$*" >&2; exit 1; }
pass() { printf '\033[32mOK: %s\033[0m\n' "$*"; }

send() { curl -fsS -X POST "$WMS/events" -H 'Content-Type: application/json' -d "$1"; echo; }

# cql <query> [consistency level] [node]
cql() { docker exec "${3:-cassandra-1}" cqlsh --no-color -k warehouse -e "CONSISTENCY ${2:-QUORUM}; $1"; }

# available <product> <zone>
available() {
  cql "SELECT available_quantity FROM inventory_by_product_zone WHERE product_id = '$1' AND zone_id = '$2'" \
    | awk '/^ *-?[0-9]+ *$/ {print $1}'
}

# wait_for <what> <seconds> <command...>: until the command succeeds
wait_for() {
  local what="$1" seconds="$2" deadline
  shift 2
  deadline=$(( $(date +%s) + seconds ))
  until "$@"; do
    [ "$(date +%s)" -lt "$deadline" ] || fail "$what: not reached in ${seconds}s"
    sleep 1
  done
  pass "$what"
}

is_available() { [ "$(available "$1" "$2")" = "$3" ]; }
nodes_up() { [ "$(docker exec cassandra-1 nodetool status | grep -c '^UN')" = "$1" ]; }
health_is() { [ "$(curl -s -o /dev/null -w '%{http_code}' "$CONSUMER/health")" = "$1" ]; }
lag() { curl -fsS "$LAG_EXPORTER/metrics" | awk '/^consumer_lag\{/ {sum += $2} END {print int(sum)}'; }
lag_above() { [ "$(lag)" -gt "$1" ]; }
lag_below() { [ "$(lag)" -lt "$1" ]; }
alert_is() { # alert_is <name> <firing|inactive>
  local state
  state=$(curl -fsS "$PROMETHEUS/api/v1/rules" | tr '{' '\n' | grep "\"state\":" | grep "\"name\":\"$1\"" \
    | sed -E 's/.*"state":"([a-z]+)".*/\1/' | head -1)
  [ "$state" = "$2" ]
}
