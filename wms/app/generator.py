"""Background stream of valid warehouse operations.

Keeps its own model of the stock to publish only operations that are possible. Uses GEN-* products and zones,
so it never touches the data of manual checks and tests."""
from __future__ import annotations

import asyncio
import logging
import random
import uuid
from collections import defaultdict

from .events import (
    BaseEvent, InventoryCounted, OrderCompleted, OrderCreated, OrderItem, ProductMoved, ProductReceived,
    ProductReleased, ProductReserved, ProductShipped,
)
from .publisher import EventPublisher, PublishError

logger = logging.getLogger("wms.generator")

PRODUCTS = [f"GEN-SKU-{i:03d}" for i in range(1, 11)]
ZONES = ["GEN-ZONE-1", "GEN-ZONE-2", "GEN-ZONE-3"]
SUPPLIERS = ["SUP-001", "SUP-002", "SUP-003"]
MIN_STOCK = 100  # a zone with less stock is replenished first: operations never run out of goods


class Generator:
    def __init__(self, publisher: EventPublisher, rate: float) -> None:
        self._publisher = publisher
        self._rate = rate
        self._rng = random.Random()
        self._available: dict[tuple[str, str], int] = defaultdict(int)
        self._reserved: dict[tuple[str, str], int] = defaultdict(int)
        self._orders: dict[str, list[OrderItem]] = {}
        self._task: asyncio.Task | None = None
        self._published = 0

    def status(self) -> dict:
        running = self._task is not None and not self._task.done()
        return {"running": running, "events_per_second": self._rate, "published": self._published}

    def start(self) -> None:
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._run(), name="generator")

    async def stop(self) -> None:
        if self._task is not None:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None

    async def _run(self) -> None:
        logger.info("generator started: %s events/s", self._rate)
        while True:
            event = self._next_event()
            try:
                await self._publisher.publish(event)
                self._apply(event)
                self._published += 1
            except PublishError as exc:
                logger.error("generator could not publish: %s", exc)
            await asyncio.sleep(self._rng.expovariate(self._rate))

    def _next_event(self) -> BaseEvent:
        rng = self._rng
        product, zone = rng.choice(PRODUCTS), rng.choice(ZONES)
        if self._available[(product, zone)] < MIN_STOCK:
            return self._receive(product, zone)

        quantity = rng.randint(1, 10)
        choice = rng.choices(
            ["receive", "ship", "move", "reserve", "release", "count", "order", "complete"],
            weights=[15, 20, 15, 12, 8, 4, 14, 12],
        )[0]
        if choice == "ship":
            return ProductShipped(event_type="PRODUCT_SHIPPED", product_id=product, zone_id=zone, quantity=quantity)
        if choice == "move":
            target = rng.choice([z for z in ZONES if z != zone])
            return ProductMoved(
                event_type="PRODUCT_MOVED", product_id=product, from_zone_id=zone, to_zone_id=target, quantity=quantity
            )
        if choice == "reserve":
            return ProductReserved(event_type="PRODUCT_RESERVED", product_id=product, zone_id=zone, quantity=quantity)
        if choice == "release" and self._reserved[(product, zone)] > 0:
            return ProductReleased(
                event_type="PRODUCT_RELEASED", product_id=product, zone_id=zone,
                quantity=min(quantity, self._reserved[(product, zone)]),
            )
        if choice == "count":
            # the count usually finds a small shortage
            counted = self._available[(product, zone)] - rng.randint(0, 2)
            return InventoryCounted(
                event_type="INVENTORY_COUNTED", product_id=product, zone_id=zone, counted_quantity=counted
            )
        if choice == "order":
            products = rng.sample([p for p in PRODUCTS if self._available[(p, zone)] >= MIN_STOCK], k=1)
            others = [p for p in PRODUCTS if p not in products and self._available[(p, zone)] >= MIN_STOCK]
            products += rng.sample(others, k=min(len(others), rng.randint(0, 2)))
            return OrderCreated(
                event_type="ORDER_CREATED", order_id=f"GEN-ORDER-{uuid.uuid4().hex[:12]}",
                items=[OrderItem(product_id=p, quantity=rng.randint(1, 5), zone_id=zone) for p in products],
            )
        if choice == "complete" and self._orders:
            return OrderCompleted(event_type="ORDER_COMPLETED", order_id=rng.choice(list(self._orders)))
        return self._receive(product, zone)

    def _receive(self, product: str, zone: str) -> ProductReceived:
        # both schema versions are always present in the stream
        supplier = self._rng.choice([None, *SUPPLIERS])
        return ProductReceived(
            event_type="PRODUCT_RECEIVED", product_id=product, zone_id=zone,
            quantity=self._rng.randint(100, 200), supplier_id=supplier,
        )

    def _apply(self, event: BaseEvent) -> None:
        if isinstance(event, ProductReceived):
            self._available[(event.product_id, event.zone_id)] += event.quantity
        elif isinstance(event, ProductShipped):
            self._available[(event.product_id, event.zone_id)] -= event.quantity
        elif isinstance(event, ProductMoved):
            self._available[(event.product_id, event.from_zone_id)] -= event.quantity
            self._available[(event.product_id, event.to_zone_id)] += event.quantity
        elif isinstance(event, ProductReserved):
            self._available[(event.product_id, event.zone_id)] -= event.quantity
            self._reserved[(event.product_id, event.zone_id)] += event.quantity
        elif isinstance(event, ProductReleased):
            self._reserved[(event.product_id, event.zone_id)] -= event.quantity
            self._available[(event.product_id, event.zone_id)] += event.quantity
        elif isinstance(event, InventoryCounted):
            self._available[(event.product_id, event.zone_id)] = event.counted_quantity
        elif isinstance(event, OrderCreated):
            self._orders[event.order_id] = event.items
            for item in event.items:
                self._available[(item.product_id, item.zone_id)] -= item.quantity
        elif isinstance(event, OrderCompleted):
            del self._orders[event.order_id]
