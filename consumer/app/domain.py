"""Business rules: (event, current state) -> new state. Pure functions without I/O, therefore deterministic.

New quantities are absolute values computed from the state that was read, not increments in the database:
writing the same result twice does not change anything."""
from __future__ import annotations

from dataclasses import dataclass, field, replace
from datetime import datetime
from enum import Enum
from typing import Callable, Iterable
from uuid import UUID

from .errors import ErrorCode, EventError, StaleEvent
from .events import (
    Event, InventoryCounted, OrderCompleted, OrderCreated, OrderItem, ProductMoved, ProductReceived, ProductReleased,
    ProductReserved, ProductShipped,
)

StockKey = tuple[str, str]  # product_id, zone_id

CREATED = "CREATED"
COMPLETED = "COMPLETED"


class Keep(Enum):
    KEEP = "keep"


KEEP = Keep.KEEP  # the event does not change the column


@dataclass(frozen=True)
class Stock:
    """Stock of one product in one zone."""

    available: int = 0
    reserved: int = 0
    last_event_ts: datetime | None = None  # last event of the product stream
    last_event_id: UUID | None = None  # last event of any kind
    last_reserved_delta: int = 0
    supplier_id: str | None | Keep = KEEP


@dataclass(frozen=True)
class OrderLine:
    product_id: str
    zone_id: str
    quantity: int


@dataclass(frozen=True)
class Order:
    order_id: str
    status: str
    lines: tuple[OrderLine, ...]
    created_at: datetime
    completed_at: datetime | None
    last_event_ts: datetime
    last_event_id: UUID


@dataclass(frozen=True)
class Snapshot:
    """State read before the event: all zones of every product involved, and the order if there is one."""

    stocks: dict[StockKey, Stock] = field(default_factory=dict)
    order: Order | None = None


@dataclass(frozen=True)
class Changes:
    stocks: dict[StockKey, Stock] = field(default_factory=dict)
    order: Order | None = None


class _Draft:
    """Collects the new state of one event."""

    def __init__(self, event: Event, snapshot: Snapshot) -> None:
        self._event = event
        self._snapshot = snapshot
        self.stocks: dict[StockKey, Stock] = {}

    def current(self, product_id: str, zone_id: str) -> Stock:
        return self._snapshot.stocks.get((product_id, zone_id), Stock())

    def ensure_fresh(self, product_id: str, *zones: str) -> None:
        """An event older than the last processed event of the same product and zone must not change the state.
        Equal timestamps are not stale: two operations may happen within one millisecond."""
        for zone_id in zones:
            last = self.current(product_id, zone_id)
            if last.last_event_ts is not None and self._event.timestamp < last.last_event_ts:
                raise StaleEvent(
                    f"event timestamp {self._event.timestamp.isoformat()} is older than the last processed "
                    f"{last.last_event_ts.isoformat()} of {product_id}/{zone_id}"
                )

    def change(
        self, product_id: str, zone_id: str, *, available: int = 0, reserved: int = 0,
        set_available: int | None = None, supplier_id: str | None | Keep = KEEP, product_stream: bool = True,
    ) -> None:
        stock = self.current(product_id, zone_id)
        if stock.last_event_id == self._event.event_id:
            # The previous attempt crashed in the middle of the batch, this row is already written.
            # Repeat the row as it is, do not apply the change twice.
            self.stocks[(product_id, zone_id)] = replace(stock, supplier_id=supplier_id)
            return
        new_available = stock.available + available if set_available is None else set_available
        new_reserved = stock.reserved + reserved
        if new_available < 0:
            raise _insufficient_stock(product_id, zone_id, stock.available, -available)
        if new_reserved < 0:
            raise EventError(
                ErrorCode.INSUFFICIENT_RESERVE,
                f"Not enough reserved stock of {product_id} in {zone_id}: "
                f"reserved={stock.reserved}, requested={-reserved}",
            )
        self.stocks[(product_id, zone_id)] = Stock(
            available=new_available,
            reserved=new_reserved,
            last_event_ts=self._event.timestamp if product_stream else stock.last_event_ts,
            last_event_id=self._event.event_id,
            last_reserved_delta=reserved,
            supplier_id=supplier_id,
        )


def _insufficient_stock(
    product_id: str, zone_id: str | None, available: int, requested: int, *, retryable: bool = False
) -> EventError:
    where = f" in {zone_id}" if zone_id else ""
    return EventError(
        ErrorCode.INSUFFICIENT_STOCK,
        f"Not enough available stock of {product_id}{where}: available={available}, requested={requested}",
        retryable=retryable,
    )


# ---------------------------------------------------------------- product stream
def _received(event: ProductReceived, draft: _Draft, _: Snapshot) -> None:
    draft.ensure_fresh(event.product_id, event.zone_id)
    draft.change(event.product_id, event.zone_id, available=event.quantity, supplier_id=event.supplier_id)


def _shipped(event: ProductShipped, draft: _Draft, _: Snapshot) -> None:
    draft.ensure_fresh(event.product_id, event.zone_id)
    draft.change(event.product_id, event.zone_id, available=-event.quantity)


def _moved(event: ProductMoved, draft: _Draft, _: Snapshot) -> None:
    # stale for one of the zones = stale: half of a move would create or lose goods
    draft.ensure_fresh(event.product_id, event.from_zone_id, event.to_zone_id)
    draft.change(event.product_id, event.from_zone_id, available=-event.quantity)
    draft.change(event.product_id, event.to_zone_id, available=event.quantity)


def _reserved(event: ProductReserved, draft: _Draft, _: Snapshot) -> None:
    draft.ensure_fresh(event.product_id, event.zone_id)
    draft.change(event.product_id, event.zone_id, available=-event.quantity, reserved=event.quantity)


def _released(event: ProductReleased, draft: _Draft, _: Snapshot) -> None:
    draft.ensure_fresh(event.product_id, event.zone_id)
    draft.change(event.product_id, event.zone_id, available=event.quantity, reserved=-event.quantity)


def _counted(event: InventoryCounted, draft: _Draft, _: Snapshot) -> None:
    draft.ensure_fresh(event.product_id, event.zone_id)
    draft.change(event.product_id, event.zone_id, set_available=event.counted_quantity)


# ---------------------------------------------------------------- order stream
# Order events are ordered by order_id, not by product: they come from another Kafka partition. They are compared with
# the last event of the order and do not move last_event_ts of the stock, otherwise an order that overtook a receipt
# would make the receipt stale.
def _order_created(event: OrderCreated, draft: _Draft, snapshot: Snapshot) -> Order:
    order = snapshot.order
    if order is not None and order.last_event_id != event.event_id:
        raise EventError(ErrorCode.ORDER_ALREADY_EXISTS, f"Order {event.order_id} already exists ({order.status})")
    lines: list[OrderLine] = []
    for product_id in dict.fromkeys(item.product_id for item in event.items):
        items = [item for item in event.items if item.product_id == product_id]
        for zone_id, quantity in _allocate(event, product_id, items, snapshot).items():
            draft.change(product_id, zone_id, available=-quantity, reserved=quantity, product_stream=False)
            lines.append(OrderLine(product_id, zone_id, quantity))
    return Order(
        order_id=event.order_id, status=CREATED, lines=tuple(lines), created_at=event.timestamp, completed_at=None,
        last_event_ts=event.timestamp, last_event_id=event.event_id,
    )


def _allocate(event: OrderCreated, product_id: str, items: Iterable[OrderItem], snapshot: Snapshot) -> dict[str, int]:
    """zone -> quantity to reserve. Positions with a zone take that zone, the rest take the zones with the largest
    stock first (the zone id breaks ties), so the same state always gives the same allocation."""
    zones = {zone: stock for (product, zone), stock in snapshot.stocks.items() if product == product_id}
    done = {z: s.last_reserved_delta for z, s in zones.items() if s.last_event_id == event.event_id}
    if done:  # this product was reserved by the attempt that crashed: keep its allocation
        return done

    left = {zone: stock.available for zone, stock in zones.items()}
    plan: dict[str, int] = {}

    def take(zone: str, quantity: int) -> None:
        left[zone] = left.get(zone, 0) - quantity
        plan[zone] = plan.get(zone, 0) + quantity

    for item in items:
        if item.zone_id is not None:
            if left.get(item.zone_id, 0) < item.quantity:
                raise _insufficient_stock(
                    product_id, item.zone_id, left.get(item.zone_id, 0), item.quantity, retryable=True
                )
            take(item.zone_id, item.quantity)
    need = sum(item.quantity for item in items if item.zone_id is None)
    if sum(left.values()) < need:
        raise _insufficient_stock(product_id, None, sum(left.values()), need, retryable=True)
    for zone in sorted(left, key=lambda z: (-left[z], z)):
        if need == 0:
            break
        quantity = min(need, left[zone])
        if quantity > 0:
            take(zone, quantity)
            need -= quantity
    return plan


def _order_completed(event: OrderCompleted, draft: _Draft, snapshot: Snapshot) -> Order:
    order = snapshot.order
    if order is None:
        raise EventError(ErrorCode.ORDER_NOT_FOUND, f"Order {event.order_id} does not exist")
    if event.timestamp < order.last_event_ts:
        raise StaleEvent(
            f"event timestamp {event.timestamp.isoformat()} is older than the last processed "
            f"{order.last_event_ts.isoformat()} of order {order.order_id}"
        )
    if order.status != CREATED and order.last_event_id != event.event_id:
        raise EventError(ErrorCode.INVALID_ORDER_STATE, f"Order {order.order_id} is already {order.status}")
    for line in order.lines:
        # the goods left available when the order was created, shipping only removes the reserve
        draft.change(line.product_id, line.zone_id, reserved=-line.quantity, product_stream=False)
    return replace(
        order, status=COMPLETED, completed_at=event.timestamp, last_event_ts=event.timestamp,
        last_event_id=event.event_id,
    )


HANDLERS: dict[type[Event], Callable] = {
    ProductReceived: _received,
    ProductShipped: _shipped,
    ProductMoved: _moved,
    ProductReserved: _reserved,
    ProductReleased: _released,
    InventoryCounted: _counted,
    OrderCreated: _order_created,
    OrderCompleted: _order_completed,
}


def apply(event: Event, snapshot: Snapshot) -> Changes:
    draft = _Draft(event, snapshot)
    order = HANDLERS[type(event)](event, draft, snapshot)
    return Changes(stocks=draft.stocks, order=order)


def products_of(event: Event) -> list[str]:
    """Products whose state is needed. ORDER_COMPLETED takes them from the order itself."""
    if isinstance(event, OrderCreated):
        return list(dict.fromkeys(item.product_id for item in event.items))
    if isinstance(event, OrderCompleted):
        return []
    return [event.product_id]


def order_of(event: Event) -> str | None:
    return event.order_id if isinstance(event, (OrderCreated, OrderCompleted)) else None
