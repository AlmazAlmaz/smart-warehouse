from __future__ import annotations

import os
from dataclasses import dataclass, field


def _env(name: str, default: str):
    return field(default_factory=lambda: os.getenv(name, default))


def _env_number(name: str, default: str, cast=float):
    return field(default_factory=lambda: cast(os.getenv(name, default)))


@dataclass(frozen=True)
class Settings:
    bootstrap_servers: str = _env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    topic: str = _env("KAFKA_TOPIC", "warehouse-events")
    dlq_topic: str = _env("KAFKA_DLQ_TOPIC", "warehouse-events-dlq")
    group_id: str = _env("KAFKA_GROUP_ID", "warehouse-state-consumer")
    schema_registry_url: str = _env("SCHEMA_REGISTRY_URL", "http://localhost:8081")

    cassandra_hosts: str = _env("CASSANDRA_HOSTS", "localhost")
    cassandra_dc: str = _env("CASSANDRA_DC", "dc1")
    cassandra_keyspace: str = _env("CASSANDRA_KEYSPACE", "warehouse")
    write_consistency: str = _env("CASSANDRA_WRITE_CONSISTENCY", "QUORUM")
    read_consistency: str = _env("CASSANDRA_READ_CONSISTENCY", "QUORUM")
    request_timeout: float = _env_number("CASSANDRA_REQUEST_TIMEOUT_SECONDS", "5")
    write_attempts: int = _env_number("CASSANDRA_WRITE_ATTEMPTS", "3", int)

    # infrastructure errors: the event is retried until it succeeds, the whole consumer waits
    retry_base_seconds: float = _env_number("RETRY_BASE_SECONDS", "1")
    retry_max_seconds: float = _env_number("RETRY_MAX_SECONDS", "15")
    # an order may overtake the receipt of its goods (another partition): short retries before the DLQ
    order_retry_attempts: int = _env_number("ORDER_RETRY_ATTEMPTS", "3", int)
    order_retry_seconds: float = _env_number("ORDER_RETRY_SECONDS", "1")

    max_future_seconds: float = _env_number("MAX_EVENT_FUTURE_SECONDS", "86400")
    lag_interval_seconds: float = _env_number("LAG_INTERVAL_SECONDS", "5")


settings = Settings()
