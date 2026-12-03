"""E2E scenarios of the assignment: HTTP -> Kafka -> consumer -> Cassandra.
Scenarios 6 and 7 stop containers and live in scripts/; what does not need that is checked here."""
from __future__ import annotations

import base64
import json
import uuid
from datetime import datetime, timezone

import httpx
import pytest
from conftest import (
    CONSUMER_URL, LAG_EXPORTER_URL, PROMETHEUS_URL, SCHEMA_REGISTRY_URL, TOPIC, WMS_URL, Sent, metric, wait_until,
)

RECEIVED_SUBJECT = f"{TOPIC}-warehouse.events.ProductReceived"


def test_scenario_1_warehouse_cycle(wh, names):
    sku, a, b, order_id = names("SKU-001"), names("ZONE-A"), names("ZONE-B"), names("ORDER")

    wh.send("PRODUCT_RECEIVED", product_id=sku, zone_id=a, quantity=100)
    wh.expect(sku, {a: (100, 0)})
    wh.send("PRODUCT_RESERVED", product_id=sku, zone_id=a, quantity=30)
    wh.expect(sku, {a: (70, 30)})
    wh.send("PRODUCT_MOVED", product_id=sku, from_zone_id=a, to_zone_id=b, quantity=20)
    wh.expect(sku, {a: (50, 30), b: (20, 0)})
    wh.send("PRODUCT_SHIPPED", product_id=sku, zone_id=a, quantity=10)
    wh.expect(sku, {a: (40, 30), b: (20, 0)})

    wh.send("ORDER_CREATED", order_id=order_id, items=[{"product_id": sku, "quantity": 15}])
    wh.expect(sku, {a: (25, 45), b: (20, 0)})
    assert [(r.status, r.product_id, r.zone_id, r.quantity) for r in wh.order(order_id)] == [("CREATED", sku, a, 15)]

    wh.send("ORDER_COMPLETED", order_id=order_id)
    wh.expect(sku, {a: (25, 30), b: (20, 0)})
    assert wh.order(order_id)[0].status == "COMPLETED"


def test_release_and_count(wh, names):
    sku, zone = names("SKU"), names("ZONE")
    wh.send("PRODUCT_RECEIVED", product_id=sku, zone_id=zone, quantity=100)
    wh.send("PRODUCT_RESERVED", product_id=sku, zone_id=zone, quantity=40)
    wh.send("PRODUCT_RELEASED", product_id=sku, zone_id=zone, quantity=15)
    wh.expect(sku, {zone: (75, 25)})
    wh.send("INVENTORY_COUNTED", product_id=sku, zone_id=zone, counted_quantity=70)
    wh.expect(sku, {zone: (70, 25)})


def test_scenario_2_idempotency(wh, http, names):
    sku, zone = names("SKU-002"), names("ZONE-A")
    event = {"event_id": str(uuid.uuid4()), "product_id": sku, "zone_id": zone, "quantity": 50}
    wh.send("PRODUCT_RECEIVED", **event)
    wh.expect(sku, {zone: (50, 0)})

    duplicates = metric(http, CONSUMER_URL, "events_skipped_total", reason="duplicate")
    for _ in range(3):
        wh.send("PRODUCT_RECEIVED", **event)
    # the next event of the product is in the same partition: when it is processed, the duplicates are processed too
    wh.send("PRODUCT_SHIPPED", product_id=sku, zone_id=zone, quantity=1)
    wh.expect(sku, {zone: (49, 0)})
    assert metric(http, CONSUMER_URL, "events_skipped_total", reason="duplicate") >= duplicates + 3


def test_duplicate_of_an_order_is_ignored(wh, names):
    sku, zone, order_id = names("SKU"), names("ZONE"), names("ORDER")
    wh.send("PRODUCT_RECEIVED", product_id=sku, zone_id=zone, quantity=100)
    event = {"event_id": str(uuid.uuid4()), "order_id": order_id, "items": [{"product_id": sku, "quantity": 10}]}
    wh.send("ORDER_CREATED", **event)
    wh.send("ORDER_CREATED", **event)
    wh.send("ORDER_COMPLETED", order_id=order_id)
    wh.expect(sku, {zone: (90, 0)})


def test_scenario_3_consistent_tables(wh, names):
    sku, a, b = names("SKU-003"), names("ZONE-A"), names("ZONE-B")
    wh.send("PRODUCT_RECEIVED", product_id=sku, zone_id=a, quantity=100)
    wh.expect(sku, {a: (100, 0)})  # compares the three tables and the totals
    assert wh.by_product_zone(sku, a) == (100, 0)
    assert wh.totals(sku) == (100, 0)
    assert wh.by_zone(a) == {sku: (100, 0)}
    wh.send("PRODUCT_MOVED", product_id=sku, from_zone_id=a, to_zone_id=b, quantity=60)
    wh.expect(sku, {a: (40, 0), b: (60, 0)})


def test_half_applied_batch_is_completed_and_not_applied_twice(wh, names):
    """The consumer crashed in the middle of a batch: the partition of the product is already written (100 + 50),
    the other tables and the mark "processed" are not. The event is redelivered."""
    sku, zone = names("SKU"), names("ZONE")
    wh.send("PRODUCT_RECEIVED", product_id=sku, zone_id=zone, quantity=100)
    wh.expect(sku, {zone: (100, 0)})
    event_id, now = str(uuid.uuid4()), datetime.now(timezone.utc)
    wh.cql.execute(
        "INSERT INTO inventory_by_product (product_id, zone_id, available_quantity, reserved_quantity, last_event_ts, "
        "last_event_id, last_reserved_delta, total_available, total_reserved) VALUES (%s, %s, 150, 0, %s, %s, 0, 150, 0)",
        (sku, zone, now, uuid.UUID(event_id)),
    )
    assert wh.by_product_zone(sku, zone) == (100, 0)  # the tables disagree

    wh.send("PRODUCT_RECEIVED", event_id=event_id, timestamp=now.isoformat(), product_id=sku, zone_id=zone, quantity=50)
    wh.expect(sku, {zone: (150, 0)})


def test_order_with_several_products_is_atomic(wh, names, dlq):
    first, second, zone, order_id = names("SKU-1"), names("SKU-2"), names("ZONE"), names("ORDER")
    wh.send("PRODUCT_RECEIVED", product_id=first, zone_id=zone, quantity=10)
    wh.send("PRODUCT_RECEIVED", product_id=second, zone_id=zone, quantity=10)
    items = [{"product_id": first, "quantity": 4}, {"product_id": second, "quantity": 6}]
    wh.send("ORDER_CREATED", order_id=order_id, items=items)
    wh.expect(first, {zone: (6, 4)})
    wh.expect(second, {zone: (4, 6)})
    # one position is impossible: nothing is reserved at all
    failed = wh.send("ORDER_CREATED", wait=False, order_id=names("ORDER-2"), items=[
        {"product_id": first, "quantity": 1}, {"product_id": second, "quantity": 100},
    ])
    assert dlq(failed)["error_code"] == "INSUFFICIENT_STOCK"
    wh.expect(first, {zone: (6, 4)})
    wh.expect(second, {zone: (4, 6)})


def test_scenario_4_out_of_order(wh, names):
    sku, zone = names("SKU-004"), names("ZONE-A")
    wh.send("PRODUCT_RECEIVED", product_id=sku, zone_id=zone, quantity=100, timestamp="2026-04-01T12:00:00Z")
    wh.send("PRODUCT_SHIPPED", product_id=sku, zone_id=zone, quantity=20, timestamp="2026-04-01T12:05:00Z")
    wh.expect(sku, {zone: (80, 0)})

    late = wh.send("PRODUCT_RECEIVED", product_id=sku, zone_id=zone, quantity=50, timestamp="2026-04-01T12:02:00Z")
    assert wh.outcome(late.event_id) == "STALE"
    wh.expect(sku, {zone: (80, 0)})
    assert [r.outcome for r in wh.history(sku, "2026-04")] == ["APPLIED", "STALE", "APPLIED"]  # newest first

    wh.send("PRODUCT_RECEIVED", product_id=sku, zone_id=zone, quantity=50, timestamp="2026-04-01T12:06:00Z")
    wh.expect(sku, {zone: (130, 0)})


def order_id_for(wh, names, sku: str, *, same_partition: bool) -> str:
    """An order id whose Kafka partition is (not) the partition of the product. The partition depends only on the key:
    a probe receipt with the candidate as its product id shows where the order will go."""
    partition = wh.send("PRODUCT_RECEIVED", product_id=sku, zone_id=names("OTHER"), quantity=1).partition
    for i in range(100):
        candidate = names(f"ORDER-{i}")
        probe = wh.send("PRODUCT_RECEIVED", product_id=candidate, zone_id=names("OTHER"), quantity=1)
        if (probe.partition == partition) == same_partition:
            return candidate
    raise AssertionError("no suitable order id")


def test_order_that_overtook_the_receipt_waits_for_it(wh, names):
    """Order and product events are in different partitions, their mutual order is not guaranteed."""
    sku, zone = names("SKU"), names("ZONE")
    order_id = order_id_for(wh, names, sku, same_partition=False)
    order = wh.send(
        "ORDER_CREATED", wait=False, order_id=order_id, items=[{"product_id": sku, "zone_id": zone, "quantity": 5}]
    )
    wh.send("PRODUCT_RECEIVED", product_id=sku, zone_id=zone, quantity=20)
    assert wh.outcome(order.event_id) == "APPLIED"
    wh.expect(sku, {zone: (15, 5), names("OTHER"): (1, 0)})


def test_order_before_the_receipt_in_one_partition_goes_to_dlq(wh, names, dlq):
    """Inside a partition the order of events is the truth: the order really came before its goods."""
    sku, zone = names("SKU"), names("ZONE")
    order_id = order_id_for(wh, names, sku, same_partition=True)
    order = wh.send(
        "ORDER_CREATED", wait=False, order_id=order_id, items=[{"product_id": sku, "zone_id": zone, "quantity": 5}]
    )
    wh.send("PRODUCT_RECEIVED", product_id=sku, zone_id=zone, quantity=20)
    assert dlq(order)["error_code"] == "INSUFFICIENT_STOCK"
    wh.expect(sku, {zone: (20, 0), names("OTHER"): (1, 0)})


def test_scenario_5_dead_letter_queue(wh, names, dlq):
    sku, zone = names("SKU-005"), names("ZONE-A")
    wh.send("PRODUCT_RECEIVED", product_id=sku, zone_id=zone, quantity=100)
    invalid = wh.send("PRODUCT_SHIPPED", wait=False, product_id=sku, zone_id=zone, quantity=-5)

    message = dlq(invalid)
    assert message["error_code"] == "VALIDATION_ERROR"
    assert message["error_reason"] == "Invalid quantity: -5 (must be positive)"
    assert message["original_event"]["event_id"] == invalid.event_id
    assert message["original_event"]["event_type"] == "PRODUCT_SHIPPED"
    assert (message["original_event"]["product_id"], message["original_event"]["quantity"]) == (sku, -5)
    assert message["kafka_metadata"]["topic"] == TOPIC
    assert datetime.fromisoformat(message["failed_at"]) <= datetime.now(timezone.utc)
    assert message["schema"]["subject"] == f"{TOPIC}-warehouse.events.ProductShipped"

    # the consumer goes on
    wh.send("PRODUCT_SHIPPED", product_id=sku, zone_id=zone, quantity=10)
    wh.expect(sku, {zone: (90, 0)})


@pytest.mark.parametrize("body", [b"not avro at all", b"\x00\x7f\xff\xff\xffgarbage", b"\x00"], ids=["text", "unknown-schema", "short"])
def test_undecodable_message_goes_to_dlq(wh, http, dlq, body):
    response = http.post(f"{WMS_URL}/events/raw", content=body)
    assert response.status_code == 201
    message = dlq(Sent("", response.json()["partition"], response.json()["offset"], 0))
    assert message["error_code"] == "DESERIALIZATION_ERROR"
    assert message["original_event"] is None
    assert base64.b64decode(message["original_message_base64"]) == body


@pytest.mark.parametrize(
    ("code", "event"),
    [
        ("VALIDATION_ERROR", {"event_type": "PRODUCT_MOVED", "product_id": "{sku}", "from_zone_id": "{zone}", "to_zone_id": "{zone}", "quantity": 1}),
        ("VALIDATION_ERROR", {"event_type": "PRODUCT_RECEIVED", "product_id": "", "zone_id": "{zone}", "quantity": 1}),
        ("VALIDATION_ERROR", {"event_type": "PRODUCT_RECEIVED", "product_id": "{sku}", "zone_id": "{zone}", "quantity": 1, "event_id": "not-a-uuid"}),
        ("VALIDATION_ERROR", {"event_type": "INVENTORY_COUNTED", "product_id": "{sku}", "zone_id": "{zone}", "counted_quantity": -1}),
        ("VALIDATION_ERROR", {"event_type": "ORDER_CREATED", "order_id": "{sku}", "items": []}),
        ("VALIDATION_ERROR", {"event_type": "PRODUCT_RECEIVED", "product_id": "{sku}", "zone_id": "{zone}", "quantity": 1, "timestamp": "2099-01-01T00:00:00Z"}),
        ("INSUFFICIENT_STOCK", {"event_type": "PRODUCT_SHIPPED", "product_id": "{sku}", "zone_id": "{zone}", "quantity": 1}),
        ("INSUFFICIENT_RESERVE", {"event_type": "PRODUCT_RELEASED", "product_id": "{sku}", "zone_id": "{zone}", "quantity": 1}),
        ("ORDER_NOT_FOUND", {"event_type": "ORDER_COMPLETED", "order_id": "{sku}"}),
    ],
)
def test_error_codes(wh, names, dlq, code, event):
    text = json.dumps(event).replace("{sku}", names("SKU")).replace("{zone}", names("ZONE"))
    event = json.loads(text)
    sent = wh.send(event.pop("event_type"), wait=False, **event)
    assert dlq(sent)["error_code"] == code


def test_invalid_order_transitions_go_to_dlq(wh, names, dlq):
    sku, zone, order_id = names("SKU"), names("ZONE"), names("ORDER")
    wh.send("PRODUCT_RECEIVED", product_id=sku, zone_id=zone, quantity=100)
    wh.send("ORDER_CREATED", order_id=order_id, items=[{"product_id": sku, "quantity": 10}])
    again = wh.send("ORDER_CREATED", wait=False, order_id=order_id, items=[{"product_id": sku, "quantity": 10}])
    assert dlq(again)["error_code"] == "ORDER_ALREADY_EXISTS"
    wh.send("ORDER_COMPLETED", order_id=order_id)
    again = wh.send("ORDER_COMPLETED", wait=False, order_id=order_id)
    assert dlq(again)["error_code"] == "INVALID_ORDER_STATE"
    wh.expect(sku, {zone: (90, 0)})


def test_scenario_6_keyspace_is_replicated_three_times(cql):
    row = cql.execute(
        "SELECT replication FROM system_schema.keyspaces WHERE keyspace_name = 'warehouse'"
    ).one()
    assert row.replication["class"].endswith("NetworkTopologyStrategy")
    assert row.replication["dc1"] == "3"
    hosts = cql.cluster.metadata.all_hosts()
    assert len(hosts) == 3 and all(host.is_up for host in hosts)


def test_scenario_7_health_and_metrics(wh, http, names):
    health = http.get(f"{CONSUMER_URL}/health")
    assert health.status_code == 200
    assert health.json() == {"status": "ok", "kafka": "ok", "cassandra": "ok"}

    sku, a, b, order_id = names("SKU-007"), names("ZONE-A"), names("ZONE-B"), names("ORDER")
    events = [
        ("PRODUCT_RECEIVED", {"product_id": sku, "zone_id": a, "quantity": 100}),
        ("PRODUCT_RECEIVED", {"product_id": sku, "zone_id": b, "quantity": 100, "supplier_id": "SUP-001"}),
        ("PRODUCT_SHIPPED", {"product_id": sku, "zone_id": a, "quantity": 1}),
        ("PRODUCT_MOVED", {"product_id": sku, "from_zone_id": a, "to_zone_id": b, "quantity": 2}),
        ("PRODUCT_RESERVED", {"product_id": sku, "zone_id": a, "quantity": 3}),
        ("PRODUCT_RELEASED", {"product_id": sku, "zone_id": a, "quantity": 1}),
        ("INVENTORY_COUNTED", {"product_id": sku, "zone_id": b, "counted_quantity": 90}),
        ("ORDER_CREATED", {"order_id": order_id, "items": [{"product_id": sku, "quantity": 4}]}),
        ("ORDER_COMPLETED", {"order_id": order_id}),
        ("PRODUCT_SHIPPED", {"product_id": sku, "zone_id": b, "quantity": 5}),
    ]
    types = {event_type for event_type, _ in events}
    before = {t: metric(http, CONSUMER_URL, "events_processed_total", event_type=t) for t in types}
    for event_type, fields in events:
        wh.send(event_type, **fields)
    for event_type in types:
        sent = sum(1 for t, _ in events if t == event_type)
        wait_until(
            lambda: metric(http, CONSUMER_URL, "events_processed_total", event_type=event_type)
            >= before[event_type] + sent,
            what=f"events_processed_total of {event_type}",
        )
    assert metric(http, CONSUMER_URL, "event_processing_duration_seconds_count") >= 10
    text = http.get(f"{CONSUMER_URL}/metrics").text
    assert "cassandra_write_errors_total " in text
    for url in (CONSUMER_URL, LAG_EXPORTER_URL):
        lag = [l for l in http.get(f"{url}/metrics").text.splitlines() if l.startswith("consumer_lag{")]
        assert len(lag) == 3  # one series per partition


def test_scenario_7_prometheus_scrapes_and_has_the_alert(http):
    targets = http.get(f"{PROMETHEUS_URL}/api/v1/targets").json()["data"]["activeTargets"]
    assert {t["labels"]["job"]: t["health"] for t in targets} == {"consumer": "up", "lag-exporter": "up"}
    groups = http.get(f"{PROMETHEUS_URL}/api/v1/rules").json()["data"]["groups"]
    assert "ConsumerLagHigh" in {rule["name"] for group in groups for rule in group["rules"]}


def test_scenario_8_schema_evolution(wh, http, names):
    sku, a, b = names("SKU-008"), names("ZONE-A"), names("ZONE-B")
    v1 = wh.send("PRODUCT_RECEIVED", product_id=sku, zone_id=a, quantity=10)
    v2 = wh.send("PRODUCT_RECEIVED", product_id=sku, zone_id=b, quantity=20, supplier_id="SUP-001")
    assert (v1.schema_version, v2.schema_version) == (1, 2)
    wh.expect(sku, {a: (10, 0), b: (20, 0)})

    for zone, supplier in ((a, None), (b, "SUP-001")):
        for query, args in (
            ("SELECT supplier_id FROM inventory_by_product_zone WHERE product_id = %s AND zone_id = %s", (sku, zone)),
            ("SELECT supplier_id FROM inventory_by_product WHERE product_id = %s AND zone_id = %s", (sku, zone)),
            ("SELECT supplier_id FROM inventory_by_zone WHERE zone_id = %s AND product_id = %s", (zone, sku)),
        ):
            assert wh.cql.execute(query, args).one().supplier_id == supplier
    month = datetime.now(timezone.utc).strftime("%Y-%m")
    history = {str(r.event_id): (r.schema_version, r.supplier_id) for r in wh.history(sku, month)}
    assert history == {v1.event_id: (1, None), v2.event_id: (2, "SUP-001")}

    # other events keep the supplier, the next V1 receipt resets it to the default
    supplier = lambda: wh.cql.execute(
        "SELECT supplier_id FROM inventory_by_product_zone WHERE product_id = %s AND zone_id = %s", (sku, b)
    ).one().supplier_id
    wh.send("PRODUCT_SHIPPED", product_id=sku, zone_id=b, quantity=1)
    assert supplier() == "SUP-001"
    wh.send("PRODUCT_RECEIVED", product_id=sku, zone_id=b, quantity=1)
    assert supplier() is None


def test_scenario_8_registry_keeps_both_versions(http):
    assert http.get(f"{SCHEMA_REGISTRY_URL}/subjects/{RECEIVED_SUBJECT}/versions").json() == [1, 2]
    assert http.get(f"{SCHEMA_REGISTRY_URL}/config/{RECEIVED_SUBJECT}").json()["compatibilityLevel"] == "BACKWARD"
    latest = json.loads(http.get(f"{SCHEMA_REGISTRY_URL}/subjects/{RECEIVED_SUBJECT}/versions/2").json()["schema"])
    supplier = next(f for f in latest["fields"] if f["name"] == "supplier_id")
    assert supplier["type"] == ["null", "string"] and supplier["default"] is None


def test_scenario_8_incompatible_schema_is_rejected(http):
    latest = json.loads(http.get(f"{SCHEMA_REGISTRY_URL}/subjects/{RECEIVED_SUBJECT}/versions/latest").json()["schema"])
    latest["fields"].append({"name": "batch_number", "type": "string"})  # a new required field without a default
    response = http.post(
        f"{SCHEMA_REGISTRY_URL}/subjects/{RECEIVED_SUBJECT}/versions",
        content=json.dumps({"schema": json.dumps(latest)}),
        headers={"Content-Type": "application/vnd.schemaregistry.v1+json"},
    )
    assert response.status_code == 409


def test_structurally_wrong_requests_are_rejected(http):
    for event in (
        {"event_type": "UNKNOWN"},
        {"event_type": "PRODUCT_SHIPPED", "product_id": "P", "zone_id": "Z"},
        {"event_type": "PRODUCT_RECEIVED", "product_id": "P", "zone_id": "Z", "quantity": "many"},
        {"event_type": "PRODUCT_RECEIVED", "product_id": "P", "zone_id": "Z", "quantity": 1, "supplier_id": "S", "schema_version": 1},
    ):
        response: httpx.Response = http.post(f"{WMS_URL}/events", json=event)
        assert response.status_code == 422
