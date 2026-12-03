"""Unit tests of the business rules: no Kafka, no Cassandra."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest

from app import domain, events
from app.domain import Order, OrderLine, Snapshot, Stock
from app.errors import ErrorCode, EventError, StaleEvent

T0 = datetime(2026, 4, 1, 12, tzinfo=timezone.utc)


def payload(event_type: str, minute: int = 0, **fields) -> dict:
    return {
        "event_id": str(uuid4()), "event_type": event_type, "timestamp": T0 + timedelta(minutes=minute), **fields
    }


def parse(record: str, version: int = 1, **fields):
    return events.parse(record, version, payload(**fields), max_future_seconds=10**9)


def received(quantity=100, minute=0, zone="A", **fields):
    return parse("ProductReceived", event_type="PRODUCT_RECEIVED", minute=minute, product_id="P", zone_id=zone,
                 quantity=quantity, **fields)


def shipped(quantity, minute=0):
    return parse("ProductShipped", event_type="PRODUCT_SHIPPED", minute=minute, product_id="P", zone_id="A",
                 quantity=quantity)


def order_created(*items, order_id="O-1", minute=0):
    return parse("OrderCreated", event_type="ORDER_CREATED", minute=minute, order_id=order_id,
                 items=[{"product_id": p, "quantity": q, "zone_id": z} for p, q, z in items])


def state(order=None, **stocks: tuple[int, int]) -> Snapshot:
    return Snapshot({("P", zone): Stock(*stock, last_event_ts=T0) for zone, stock in stocks.items()}, order)


def quantities(changes) -> dict:
    return {key: (stock.available, stock.reserved) for key, stock in changes.stocks.items()}


# ---------------------------------------------------------------- state transitions
def test_received_creates_and_increases_stock():
    assert quantities(domain.apply(received(100), Snapshot())) == {("P", "A"): (100, 0)}
    assert quantities(domain.apply(received(50), state(A=(100, 7)))) == {("P", "A"): (150, 7)}


def test_shipped_decreases_available():
    assert quantities(domain.apply(shipped(20), state(A=(100, 5)))) == {("P", "A"): (80, 5)}


def test_moved_keeps_the_total():
    event = parse("ProductMoved", event_type="PRODUCT_MOVED", product_id="P", from_zone_id="A", to_zone_id="B", quantity=20)
    assert quantities(domain.apply(event, state(A=(50, 0)))) == {("P", "A"): (30, 0), ("P", "B"): (20, 0)}


def test_reserved_and_released_are_opposite():
    fields = {"product_id": "P", "zone_id": "A", "quantity": 30, "order_id": None}
    reserve = parse("ProductReserved", event_type="PRODUCT_RESERVED", **fields)
    release = parse("ProductReleased", event_type="PRODUCT_RELEASED", **fields)
    assert quantities(domain.apply(reserve, state(A=(100, 0)))) == {("P", "A"): (70, 30)}
    assert quantities(domain.apply(release, state(A=(70, 30)))) == {("P", "A"): (100, 0)}


def test_counted_sets_available_and_keeps_the_reserve():
    event = parse("InventoryCounted", event_type="INVENTORY_COUNTED", product_id="P", zone_id="A", counted_quantity=42)
    assert quantities(domain.apply(event, state(A=(100, 30)))) == {("P", "A"): (42, 30)}


def test_order_reserves_and_ships_the_same_lines():
    created = order_created(("P", 15, None))
    changes = domain.apply(created, state(A=(40, 30), B=(20, 0)))
    assert quantities(changes) == {("P", "A"): (25, 45)}  # the zone with the largest stock
    assert changes.order.status == "CREATED"
    assert changes.order.lines == (OrderLine("P", "A", 15),)

    completed = parse("OrderCompleted", event_type="ORDER_COMPLETED", order_id="O-1", minute=1)
    changes = domain.apply(completed, state(order=changes.order, A=(25, 45), B=(20, 0)))
    assert quantities(changes) == {("P", "A"): (25, 30)}
    assert changes.order.status == "COMPLETED"


def test_order_takes_several_zones_if_one_is_not_enough():
    changes = domain.apply(order_created(("P", 50, None)), state(A=(40, 0), B=(20, 0)))
    assert quantities(changes) == {("P", "A"): (0, 40), ("P", "B"): (10, 10)}


def test_order_position_with_a_zone_takes_this_zone():
    changes = domain.apply(order_created(("P", 5, "B"), ("P", 10, None)), state(A=(40, 0), B=(20, 0)))
    assert quantities(changes) == {("P", "B"): (15, 5), ("P", "A"): (30, 10)}


def test_processing_is_deterministic():
    event, snapshot = order_created(("P", 25, None)), state(A=(20, 0), B=(20, 0), C=(20, 0))
    assert domain.apply(event, snapshot) == domain.apply(event, snapshot)


# ---------------------------------------------------------------- order of events
def test_older_event_is_stale():
    snapshot = Snapshot({("P", "A"): Stock(80, 0, last_event_ts=T0 + timedelta(minutes=5))})
    with pytest.raises(StaleEvent):
        domain.apply(received(50, minute=2), snapshot)


def test_equal_timestamp_is_not_stale():
    assert quantities(domain.apply(received(50, minute=0), state(A=(100, 0)))) == {("P", "A"): (150, 0)}


def test_zones_of_a_product_are_independent():
    snapshot = Snapshot({("P", "A"): Stock(80, 0, last_event_ts=T0 + timedelta(minutes=5))})
    assert quantities(domain.apply(received(50, minute=2, zone="B"), snapshot)) == {("P", "B"): (50, 0)}


def test_move_is_stale_if_one_of_the_zones_is_newer():
    event = parse("ProductMoved", event_type="PRODUCT_MOVED", product_id="P", from_zone_id="A", to_zone_id="B",
                  quantity=1, minute=2)
    snapshot = Snapshot({("P", "A"): Stock(10, 0, T0), ("P", "B"): Stock(0, 0, T0 + timedelta(minutes=5))})
    with pytest.raises(StaleEvent):
        domain.apply(event, snapshot)


def test_order_events_do_not_make_product_events_stale():
    changes = domain.apply(order_created(("P", 5, None), minute=10), state(A=(100, 0)))
    assert changes.stocks[("P", "A")].last_event_ts == T0


def test_order_completed_older_than_created_is_stale():
    order = Order("O-1", "CREATED", (OrderLine("P", "A", 5),), T0 + timedelta(minutes=5), None,
                  T0 + timedelta(minutes=5), uuid4())
    with pytest.raises(StaleEvent):
        domain.apply(parse("OrderCompleted", event_type="ORDER_COMPLETED", order_id="O-1", minute=1),
                     state(order=order, A=(95, 5)))


# ---------------------------------------------------------------- crash in the middle of a batch
def test_row_written_by_the_crashed_attempt_is_not_changed_twice():
    event = received(50)
    written = domain.apply(event, state(A=(100, 0))).stocks
    assert quantities(domain.apply(event, Snapshot(written))) == {("P", "A"): (150, 0)}


def test_order_keeps_the_allocation_of_the_crashed_attempt():
    event = order_created(("P", 30, None), ("Q", 5, None))
    before = {("P", "A"): Stock(40, 0, T0), ("P", "B"): Stock(35, 0, T0), ("Q", "A"): Stock(10, 0, T0)}
    first = domain.apply(event, Snapshot(before))
    # P is written, Q and the order are not; with P/A at 10 a fresh allocation would choose P/B
    half = {**before, ("P", "A"): first.stocks[("P", "A")]}
    second = domain.apply(event, Snapshot(half))
    assert quantities(second) == quantities(first) == {("P", "A"): (10, 30), ("Q", "A"): (5, 5)}
    assert second.order == first.order


# ---------------------------------------------------------------- errors
@pytest.mark.parametrize("quantity", [0, -5])
def test_quantity_must_be_positive(quantity):
    with pytest.raises(EventError) as error:
        shipped(quantity)
    assert error.value.code == ErrorCode.VALIDATION_ERROR
    assert error.value.reason == f"Invalid quantity: {quantity} (must be positive)"


def test_stock_cannot_become_negative():
    with pytest.raises(EventError) as error:
        domain.apply(shipped(101), state(A=(100, 0)))
    assert error.value.code == ErrorCode.INSUFFICIENT_STOCK and not error.value.retryable


def test_order_without_stock_may_be_retried():
    with pytest.raises(EventError) as error:
        domain.apply(order_created(("P", 101, None)), state(A=(100, 0)))
    assert error.value.code == ErrorCode.INSUFFICIENT_STOCK and error.value.retryable


def test_order_cannot_be_completed_twice():
    order = Order("O-1", "COMPLETED", (OrderLine("P", "A", 5),), T0, T0, T0, uuid4())
    with pytest.raises(EventError) as error:
        domain.apply(parse("OrderCompleted", event_type="ORDER_COMPLETED", order_id="O-1", minute=1),
                     state(order=order, A=(95, 5)))
    assert error.value.code == ErrorCode.INVALID_ORDER_STATE


def test_order_cannot_be_created_twice():
    order = Order("O-1", "CREATED", (OrderLine("P", "A", 5),), T0, None, T0, uuid4())
    with pytest.raises(EventError) as error:
        domain.apply(order_created(("P", 1, None)), state(order=order, A=(95, 5)))
    assert error.value.code == ErrorCode.ORDER_ALREADY_EXISTS


# ---------------------------------------------------------------- schema versions
def test_both_versions_give_the_same_canonical_event():
    body = payload("PRODUCT_RECEIVED", product_id="P", zone_id="A", quantity=1)
    v1 = events.parse("ProductReceived", 1, body, 10**9)
    v2 = events.parse("ProductReceived", 2, {**body, "supplier_id": "SUP-001"}, 10**9)
    assert (type(v1), v1.supplier_id) == (events.ProductReceived, None)
    assert (type(v2), v2.supplier_id) == (events.ProductReceived, "SUP-001")


def test_unknown_version_is_rejected():
    with pytest.raises(EventError) as error:
        events.parse("ProductReceived", 3, payload("PRODUCT_RECEIVED"), 10**9)
    assert error.value.code == ErrorCode.UNSUPPORTED_SCHEMA_VERSION


def test_timestamp_far_in_the_future_is_rejected():
    body = payload("PRODUCT_RECEIVED", product_id="P", zone_id="A", quantity=1)
    body["timestamp"] = datetime.now(timezone.utc) + timedelta(days=2)
    with pytest.raises(EventError) as error:
        events.parse("ProductReceived", 1, body, 86400)
    assert error.value.code == ErrorCode.VALIDATION_ERROR
