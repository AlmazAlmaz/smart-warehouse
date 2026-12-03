from __future__ import annotations

from prometheus_client import Counter, Gauge, Histogram, disable_created_metrics

from .errors import ErrorCode
from .events import EVENT_TYPES

disable_created_metrics()

EVENTS_PROCESSED = Counter(
    "events_processed_total", "Events that changed the state in Cassandra", ["event_type"]
)
EVENTS_SKIPPED = Counter(
    "events_skipped_total", "Events that were recognised and ignored", ["reason"]
)
EVENTS_DLQ = Counter(
    "events_dlq_total", "Events sent to the dead letter queue", ["error_code"]
)
EVENT_RETRIES = Counter(
    "event_retries_total", "Repeated attempts to process an event", ["reason"]
)
PROCESSING_SECONDS = Histogram(
    "event_processing_duration_seconds", "Time from the received message to the saved result (without the offset commit)",
    buckets=(0.002, 0.005, 0.01, 0.02, 0.03, 0.05, 0.075, 0.1, 0.25, 0.5, 1, 2.5, 5, 10),
)
CASSANDRA_WRITE_ERRORS = Counter("cassandra_write_errors_total", "Failed attempts to write a batch to Cassandra")
CASSANDRA_READ_ERRORS = Counter("cassandra_read_errors_total", "Failed attempts to read the state from Cassandra")
ASSIGNED_PARTITIONS = Gauge("consumer_assigned_partitions", "Partitions assigned to this consumer")

# every series exists from the start: rate() sees the first increment
for _event_type in EVENT_TYPES:
    EVENTS_PROCESSED.labels(_event_type)
for _reason in ("duplicate", "stale"):
    EVENTS_SKIPPED.labels(_reason)
for _code in ErrorCode:
    EVENTS_DLQ.labels(_code.value)
for _reason in ("infrastructure", "order_waits_for_stock"):
    EVENT_RETRIES.labels(_reason)
