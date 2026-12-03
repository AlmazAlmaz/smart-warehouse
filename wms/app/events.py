"""HTTP models of the events.

Only the structure is validated here (types, required fields). Business rules (positive quantity, enough stock, ...)
belong to the consumer: an event that breaks them must be published and end up in the DLQ."""
from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Annotated, Literal, Union

from pydantic import BaseModel, ConfigDict, Field, model_validator

Int32 = Annotated[int, Field(strict=True, ge=-(2**31), le=2**31 - 1)]


class BaseEvent(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    timestamp: datetime | None = Field(default=None, description="UTC; the current time if omitted")

    def schema_directory(self) -> str:
        return self.event_type.lower()

    def schema_version_to_use(self) -> int:
        return 1

    def key(self) -> str:
        """Kafka key: all events of one product go to one partition and keep their order."""
        return self.product_id

    def record(self, now: datetime) -> dict:
        timestamp = self.timestamp or now
        if timestamp.tzinfo is None:
            timestamp = timestamp.replace(tzinfo=timezone.utc)
        return {**self.model_dump(exclude={"schema_version"}), "timestamp": timestamp}


class ProductReceived(BaseEvent):
    event_type: Literal["PRODUCT_RECEIVED"]
    product_id: str
    zone_id: str
    quantity: Int32
    supplier_id: str | None = None
    schema_version: Literal[1, 2] | None = Field(
        default=None, description="1 or 2; by default 2 if supplier_id is given, otherwise 1"
    )

    @model_validator(mode="after")
    def v1_has_no_supplier(self) -> ProductReceived:
        if self.schema_version == 1 and self.supplier_id is not None:
            raise ValueError("supplier_id does not exist in schema version 1")
        return self

    def schema_version_to_use(self) -> int:
        return self.schema_version or (2 if self.supplier_id is not None else 1)

    def record(self, now: datetime) -> dict:
        record = super().record(now)
        if self.schema_version_to_use() == 1:
            del record["supplier_id"]
        return record


class ProductShipped(BaseEvent):
    event_type: Literal["PRODUCT_SHIPPED"]
    product_id: str
    zone_id: str
    quantity: Int32


class ProductMoved(BaseEvent):
    event_type: Literal["PRODUCT_MOVED"]
    product_id: str
    from_zone_id: str
    to_zone_id: str
    quantity: Int32


class ProductReserved(BaseEvent):
    event_type: Literal["PRODUCT_RESERVED"]
    product_id: str
    zone_id: str
    quantity: Int32
    order_id: str | None = None


class ProductReleased(BaseEvent):
    event_type: Literal["PRODUCT_RELEASED"]
    product_id: str
    zone_id: str
    quantity: Int32
    order_id: str | None = None


class InventoryCounted(BaseEvent):
    event_type: Literal["INVENTORY_COUNTED"]
    product_id: str
    zone_id: str
    counted_quantity: Int32


class OrderItem(BaseModel):
    model_config = ConfigDict(extra="forbid")

    product_id: str
    quantity: Int32
    zone_id: str | None = Field(default=None, description="the consumer allocates zones itself if omitted")


class OrderCreated(BaseEvent):
    event_type: Literal["ORDER_CREATED"]
    order_id: str
    items: list[OrderItem]

    def key(self) -> str:
        return self.order_id


class OrderCompleted(BaseEvent):
    event_type: Literal["ORDER_COMPLETED"]
    order_id: str

    def key(self) -> str:
        return self.order_id


WarehouseEvent = Annotated[
    Union[
        ProductReceived, ProductShipped, ProductMoved, ProductReserved, ProductReleased, InventoryCounted,
        OrderCreated, OrderCompleted,
    ],
    Field(discriminator="event_type"),
]
