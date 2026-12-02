from datetime import datetime, timezone
from typing import Annotated, Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, TypeAdapter


Identifier = Annotated[str, Field(pattern=r"^[a-zA-Z0-9][a-zA-Z0-9_.:-]{0,63}$")]
Quantity = Annotated[int, Field(gt=0)]
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)

EVENT_TYPES = (
    "PRODUCT_RECEIVED", "PRODUCT_SHIPPED", "PRODUCT_MOVED", "PRODUCT_RESERVED",
    "PRODUCT_RELEASED", "INVENTORY_COUNTED", "ORDER_CREATED", "ORDER_COMPLETED",
)


class Event(BaseModel):
    model_config = ConfigDict(extra="forbid")
    event_id: Identifier
    timestamp: AwareDatetime

    @property
    def version(self):
        delta = self.timestamp - EPOCH
        return (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds


class Item(BaseModel):
    model_config = ConfigDict(extra="forbid")
    product_id: Identifier
    zone_id: Identifier
    quantity: Quantity


class Received(Event):
    event_type: Literal["PRODUCT_RECEIVED"]
    product_id: Identifier
    zone_id: Identifier
    quantity: Quantity
    supplier_id: Identifier | None = None


class StockDelta(Event):
    event_type: Literal["PRODUCT_SHIPPED", "PRODUCT_RESERVED", "PRODUCT_RELEASED"]
    product_id: Identifier
    zone_id: Identifier
    quantity: Quantity


class Moved(Event):
    event_type: Literal["PRODUCT_MOVED"]
    product_id: Identifier
    from_zone_id: Identifier
    to_zone_id: Identifier
    quantity: Quantity


class Counted(Event):
    event_type: Literal["INVENTORY_COUNTED"]
    product_id: Identifier
    zone_id: Identifier
    counted_quantity: Annotated[int, Field(ge=0)]


class OrderCreated(Event):
    event_type: Literal["ORDER_CREATED"]
    order_id: Identifier
    items: Annotated[list[Item], Field(min_length=1, max_length=10)]


class OrderCompleted(Event):
    event_type: Literal["ORDER_COMPLETED"]
    order_id: Identifier


EVENT = TypeAdapter(Annotated[
    Received | StockDelta | Moved | Counted | OrderCreated | OrderCompleted,
    Field(discriminator="event_type"),
])


class BusinessError(Exception):
    pass


def validate(version, original):
    fields = {name: value for name, value in original.items() if value is not None}
    # V1 has no supplier field. Only a V2 receipt may provide one.
    if version == 1 and fields.get("event_type") == "PRODUCT_RECEIVED":
        fields["supplier_id"] = None
    return EVENT.validate_python(fields)
