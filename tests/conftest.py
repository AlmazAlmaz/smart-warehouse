"""Fixtures of the integration tests. Every run uses its own products, zones and orders (prefix IT-<run>),
so the suite can be executed any number of times against the same stack."""
from __future__ import annotations

import json
import os
import time
import uuid
from dataclasses import dataclass
from typing import Callable, TypeVar

import httpx
import pytest
from cassandra import ConsistencyLevel
from cassandra.cluster import EXEC_PROFILE_DEFAULT, Cluster, ExecutionProfile
from cassandra.policies import DCAwareRoundRobinPolicy
from confluent_kafka import Consumer, TopicPartition

T = TypeVar("T")

WMS_URL = os.getenv("WMS_URL", "http://localhost:8000")
CONSUMER_URL = os.getenv("CONSUMER_URL", "http://localhost:8001")
LAG_EXPORTER_URL = os.getenv("LAG_EXPORTER_URL", "http://localhost:8002")
PROMETHEUS_URL = os.getenv("PROMETHEUS_URL", "http://localhost:9090")
SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081")
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "warehouse-events")
DLQ_TOPIC = os.getenv("KAFKA_DLQ_TOPIC", "warehouse-events-dlq")

PREFIX = f"IT-{uuid.uuid4().hex[:8]}"


def wait_until(probe: Callable[[], T | None], timeout: float = 30, what: str = "condition") -> T:
    deadline = time.monotonic() + timeout
    while True:
        value = probe()
        if value:
            return value
        if time.monotonic() > deadline:
            raise AssertionError(f"timed out after {timeout}s waiting for {what}")
        time.sleep(0.1)


@pytest.fixture(scope="session")
def http():
    with httpx.Client(timeout=30) as client:
        yield client


@pytest.fixture(scope="session")
def cql():
    profile = ExecutionProfile(
        load_balancing_policy=DCAwareRoundRobinPolicy(local_dc="dc1"), consistency_level=ConsistencyLevel.QUORUM
    )
    cluster = Cluster(
        os.getenv("CASSANDRA_HOSTS", "localhost").split(","), execution_profiles={EXEC_PROFILE_DEFAULT: profile},
        protocol_version=5,
    )
    yield cluster.connect("warehouse")
    cluster.shutdown()


@dataclass(frozen=True)
class Sent:
    event_id: str
    partition: int
    offset: int
    schema_version: int


class Warehouse:
    """What the scenarios do: send an event, look into Cassandra."""

    def __init__(self, http: httpx.Client, cql) -> None:
        self.http = http
        self.cql = cql

    def send(self, event_type: str, *, wait: bool = True, **fields) -> Sent:
        response = self.http.post(f"{WMS_URL}/events", json={"event_type": event_type, **fields})
        assert response.status_code == 201, response.text
        body = response.json()
        sent = Sent(body["event_id"], body["partition"], body["offset"], body["schema_version"])
        if wait:
            self.outcome(sent.event_id)
        return sent

    def outcome(self, event_id: str, timeout: float = 30) -> str:
        def probe():
            row = self.cql.execute(
                "SELECT outcome FROM processed_events WHERE event_id = %s", (uuid.UUID(event_id),)
            ).one()
            return row and row.outcome

        return wait_until(probe, timeout, f"event {event_id} to be processed")

    # the same stock in the three tables: (available, reserved)
    def by_product_zone(self, product: str, zone: str) -> tuple[int, int] | None:
        row = self.cql.execute(
            "SELECT * FROM inventory_by_product_zone WHERE product_id = %s AND zone_id = %s", (product, zone)
        ).one()
        return row and (row.available_quantity, row.reserved_quantity)

    def by_product(self, product: str) -> dict[str, tuple[int, int]]:
        rows = self.cql.execute("SELECT * FROM inventory_by_product WHERE product_id = %s", (product,))
        return {r.zone_id: (r.available_quantity, r.reserved_quantity) for r in rows}

    def totals(self, product: str) -> tuple[int, int] | None:
        row = self.cql.execute("SELECT * FROM inventory_by_product WHERE product_id = %s", (product,)).one()
        return row and (row.total_available, row.total_reserved)

    def by_zone(self, zone: str) -> dict[str, tuple[int, int]]:
        rows = self.cql.execute("SELECT * FROM inventory_by_zone WHERE zone_id = %s", (zone,))
        return {r.product_id: (r.available_quantity, r.reserved_quantity) for r in rows}

    def order(self, order_id: str):
        return list(self.cql.execute("SELECT * FROM orders_by_id WHERE order_id = %s", (order_id,)))

    def history(self, product: str, month: str):
        return list(self.cql.execute(
            "SELECT * FROM event_history_by_product WHERE product_id = %s AND month = %s", (product, month)
        ))

    def expect(self, product: str, stocks: dict[str, tuple[int, int]]) -> None:
        """All three tables hold exactly this state and agree with each other."""
        wait_until(lambda: self.by_product(product) == stocks, 10, f"{product} == {stocks}: {self.by_product(product)}")
        for zone, stock in stocks.items():
            assert self.by_product_zone(product, zone) == stock
            assert self.by_zone(zone)[product] == stock
        assert self.totals(product) == (sum(a for a, _ in stocks.values()), sum(r for _, r in stocks.values()))


@pytest.fixture(scope="session")
def wh(http, cql) -> Warehouse:
    return Warehouse(http, cql)


@pytest.fixture
def names(request) -> Callable[[str], str]:
    """Unique ids of a test: names('SKU') -> IT-<run>-<test>-SKU."""
    test = uuid.uuid4().hex[:6]
    return lambda name: f"{PREFIX}-{test}-{name}"


@pytest.fixture(scope="session")
def dlq():
    """Finds the DLQ message of a source message by its partition and offset."""
    consumer = Consumer({"bootstrap.servers": BOOTSTRAP_SERVERS, "group.id": f"{PREFIX}-dlq", "enable.auto.commit": False})
    consumer.assign([TopicPartition(DLQ_TOPIC, 0, 0)])
    seen: list[dict] = []

    def find(sent: Sent, timeout: float = 30) -> dict:
        def probe():
            message = consumer.poll(0.1)
            if message is not None and message.error() is None:
                seen.append(json.loads(message.value()))
            return next(
                (m for m in seen if (m["kafka_metadata"]["partition"], m["kafka_metadata"]["offset"])
                 == (sent.partition, sent.offset)),
                None,
            )

        return wait_until(probe, timeout, f"DLQ message for partition {sent.partition} offset {sent.offset}")

    yield find
    consumer.close()


def metric(http: httpx.Client, url: str, name: str, **labels) -> float:
    """Sum of the samples of a metric that have the given labels."""
    total = 0.0
    for line in http.get(f"{url}/metrics").text.splitlines():
        if line.startswith((name + "{", name + " ")) and all(f'{k}="{v}"' in line for k, v in labels.items()):
            total += float(line.rsplit(" ", 1)[1])
    return total
