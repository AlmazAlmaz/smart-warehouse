"""Canonical events and the mapping (record name, schema version) -> canonical event.

Every supported version has its own explicit parser. V1 and V2 of ProductReceived come from one topic and end up
in the same ProductReceived object; the rest of the service does not know about versions."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Callable
from uuid import UUID

from .errors import ErrorCode, EventError

MAX_ORDER_ITEMS = 20  # keeps the logged batch far below batch_size_fail_threshold (50 KiB)
MAX_ID_LENGTH = 128


@dataclass(frozen=True)
class Event:
    event_id: UUID
    event_type: str
    timestamp: datetime
    schema_version: int


@dataclass(frozen=True)
class ProductReceived(Event):
    product_id: str
    zone_id: str
    quantity: int
    supplier_id: str | None  # V2; None for V1


@dataclass(frozen=True)
class ProductShipped(Event):
    product_id: str
    zone_id: str
    quantity: int


@dataclass(frozen=True)
class ProductMoved(Event):
    product_id: str
    from_zone_id: str
    to_zone_id: str
    quantity: int


@dataclass(frozen=True)
class ProductReserved(Event):
    product_id: str
    zone_id: str
    quantity: int
    order_id: str | None


@dataclass(frozen=True)
class ProductReleased(Event):
    product_id: str
    zone_id: str
    quantity: int
    order_id: str | None


@dataclass(frozen=True)
class InventoryCounted(Event):
    product_id: str
    zone_id: str
    counted_quantity: int


@dataclass(frozen=True)
class OrderItem:
    product_id: str
    quantity: int
    zone_id: str | None


@dataclass(frozen=True)
class OrderCreated(Event):
    order_id: str
    items: tuple[OrderItem, ...]


@dataclass(frozen=True)
class OrderCompleted(Event):
    order_id: str


# ---------------------------------------------------------------- field validation
def _invalid(reason: str) -> EventError:
    return EventError(ErrorCode.VALIDATION_ERROR, reason)


def _id(payload: dict, field: str) -> str:
    value = payload.get(field)
    if not isinstance(value, str) or not value.strip():
        raise _invalid(f"Invalid {field}: must be a non-empty string")
    if len(value) > MAX_ID_LENGTH:
        raise _invalid(f"Invalid {field}: longer than {MAX_ID_LENGTH} characters")
    return value


def _optional_id(payload: dict, field: str) -> str | None:
    return None if payload.get(field) is None else _id(payload, field)


def _quantity(payload: dict, field: str = "quantity") -> int:
    value = payload[field]
    if value <= 0:
        raise _invalid(f"Invalid {field}: {value} (must be positive)")
    return value


def _header(payload: dict, event_type: str, version: int) -> dict:
    if payload.get("event_type") != event_type:
        raise _invalid(f"Invalid event_type: {payload.get('event_type')!r} in a {event_type} record")
    try:
        event_id = UUID(payload["event_id"])
    except ValueError:
        raise _invalid(f"Invalid event_id: {payload['event_id']!r} is not a UUID") from None
    return {
        "event_id": event_id, "event_type": event_type, "timestamp": payload["timestamp"], "schema_version": version,
    }


# ---------------------------------------------------------------- parsers, one per schema version
def _received_v1(payload: dict) -> ProductReceived:
    # V1 has no supplier: the canonical event gets the default of the V2 field
    return ProductReceived(
        **_header(payload, "PRODUCT_RECEIVED", 1),
        product_id=_id(payload, "product_id"), zone_id=_id(payload, "zone_id"), quantity=_quantity(payload),
        supplier_id=None,
    )


def _received_v2(payload: dict) -> ProductReceived:
    return ProductReceived(
        **_header(payload, "PRODUCT_RECEIVED", 2),
        product_id=_id(payload, "product_id"), zone_id=_id(payload, "zone_id"), quantity=_quantity(payload),
        supplier_id=_optional_id(payload, "supplier_id"),
    )


def _shipped_v1(payload: dict) -> ProductShipped:
    return ProductShipped(
        **_header(payload, "PRODUCT_SHIPPED", 1),
        product_id=_id(payload, "product_id"), zone_id=_id(payload, "zone_id"), quantity=_quantity(payload),
    )


def _moved_v1(payload: dict) -> ProductMoved:
    event = ProductMoved(
        **_header(payload, "PRODUCT_MOVED", 1),
        product_id=_id(payload, "product_id"), from_zone_id=_id(payload, "from_zone_id"),
        to_zone_id=_id(payload, "to_zone_id"), quantity=_quantity(payload),
    )
    if event.from_zone_id == event.to_zone_id:
        raise _invalid(f"Invalid move: from_zone_id and to_zone_id are both {event.to_zone_id}")
    return event


def _reserved_v1(payload: dict) -> ProductReserved:
    return ProductReserved(
        **_header(payload, "PRODUCT_RESERVED", 1),
        product_id=_id(payload, "product_id"), zone_id=_id(payload, "zone_id"), quantity=_quantity(payload),
        order_id=_optional_id(payload, "order_id"),
    )


def _released_v1(payload: dict) -> ProductReleased:
    return ProductReleased(
        **_header(payload, "PRODUCT_RELEASED", 1),
        product_id=_id(payload, "product_id"), zone_id=_id(payload, "zone_id"), quantity=_quantity(payload),
        order_id=_optional_id(payload, "order_id"),
    )


def _counted_v1(payload: dict) -> InventoryCounted:
    counted = payload["counted_quantity"]
    if counted < 0:
        raise _invalid(f"Invalid counted_quantity: {counted} (must not be negative)")
    return InventoryCounted(
        **_header(payload, "INVENTORY_COUNTED", 1),
        product_id=_id(payload, "product_id"), zone_id=_id(payload, "zone_id"), counted_quantity=counted,
    )


def _order_created_v1(payload: dict) -> OrderCreated:
    items = payload["items"]
    if not 1 <= len(items) <= MAX_ORDER_ITEMS:
        raise _invalid(f"Invalid items: {len(items)} positions (must be 1..{MAX_ORDER_ITEMS})")
    return OrderCreated(
        **_header(payload, "ORDER_CREATED", 1),
        order_id=_id(payload, "order_id"),
        items=tuple(
            OrderItem(_id(item, "product_id"), _quantity(item), _optional_id(item, "zone_id")) for item in items
        ),
    )


def _order_completed_v1(payload: dict) -> OrderCompleted:
    return OrderCompleted(**_header(payload, "ORDER_COMPLETED", 1), order_id=_id(payload, "order_id"))


PARSERS: dict[tuple[str, int], Callable[[dict], Event]] = {
    ("ProductReceived", 1): _received_v1,
    ("ProductReceived", 2): _received_v2,
    ("ProductShipped", 1): _shipped_v1,
    ("ProductMoved", 1): _moved_v1,
    ("ProductReserved", 1): _reserved_v1,
    ("ProductReleased", 1): _released_v1,
    ("InventoryCounted", 1): _counted_v1,
    ("OrderCreated", 1): _order_created_v1,
    ("OrderCompleted", 1): _order_completed_v1,
}

EVENT_TYPES = (
    "PRODUCT_RECEIVED", "PRODUCT_SHIPPED", "PRODUCT_MOVED", "PRODUCT_RESERVED", "PRODUCT_RELEASED",
    "INVENTORY_COUNTED", "ORDER_CREATED", "ORDER_COMPLETED",
)


def parse(record_name: str, version: int, payload: dict, max_future_seconds: float) -> Event:
    parser = PARSERS.get((record_name, version))
    if parser is None:
        raise EventError(
            ErrorCode.UNSUPPORTED_SCHEMA_VERSION, f"No handler for {record_name} schema version {version}"
        )
    event = parser(payload)
    # an event from the far future would make every following event of the zone "stale"
    if event.timestamp > datetime.now(timezone.utc) + timedelta(seconds=max_future_seconds):
        raise _invalid(f"Invalid timestamp: {event.timestamp.isoformat()} is too far in the future")
    return event
