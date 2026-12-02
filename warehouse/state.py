import json
from collections import Counter
from dataclasses import replace

from .config import DEFAULT_ZONE_CAPACITY
from .events import BusinessError, Counted, Moved, OrderCompleted, OrderCreated, Received


def is_stale(previous_version, event):
    return previous_version is not None and event.version <= previous_version


def operations(store, event):
    """Return inventory changes and an optional order mutation."""
    if isinstance(event, (OrderCreated, OrderCompleted)):
        order = store.get("order", event.order_id)
        if order is not None and is_stale(order.event_version, event):
            return None, None
        if isinstance(event, OrderCreated):
            if order is not None:
                raise BusinessError(f"Order {event.order_id} already exists")
            items = [item.model_dump() for item in event.items]
            order_status = "CREATED"
        else:
            if order is None or order.status != "CREATED":
                raise BusinessError(f"Order {event.order_id} must have status CREATED")
            items = json.loads(order.items)
            order_status = "COMPLETED"
        positions = Counter()
        for item in items:
            positions[item["product_id"], item["zone_id"]] += item["quantity"]
        order_mutation = (
            "save_order", (event.order_id, order_status, json.dumps(items), event.version)
        )
        return positions, order_mutation
    if isinstance(event, Moved):
        if event.from_zone_id == event.to_zone_id:
            raise BusinessError("Source and destination zones must be different")
        return {
            (event.product_id, event.from_zone_id): -event.quantity,
            (event.product_id, event.to_zone_id): event.quantity,
        }, None
    quantity = event.counted_quantity if isinstance(event, Counted) else event.quantity
    return {(event.product_id, event.zone_id): quantity}, None


def update_stock(stock, event, quantity):
    available = stock.available_quantity
    reserved = stock.reserved_quantity
    for_orders = stock.order_reserved_quantity
    if isinstance(event, Counted):
        available = quantity
    elif isinstance(event, (Received, Moved)):
        available += quantity
    elif event.event_type == "PRODUCT_SHIPPED":
        available -= quantity
    elif event.event_type in ("PRODUCT_RESERVED", "ORDER_CREATED"):
        available -= quantity
        reserved += quantity
        if isinstance(event, OrderCreated):
            for_orders += quantity
    elif event.event_type == "PRODUCT_RELEASED":
        available += quantity
        reserved -= quantity
    elif isinstance(event, OrderCompleted):
        reserved -= quantity
        for_orders -= quantity

    if available < 0:
        raise BusinessError("Insufficient available quantity")
    if not 0 <= for_orders <= reserved:
        raise BusinessError("Insufficient reserved quantity")
    return replace(
        stock, available_quantity=available, reserved_quantity=reserved,
        order_reserved_quantity=for_orders, event_version=event.version,
    )


def plan_event(store, event):
    operations_by_position, order_mutation = operations(store, event)
    if operations_by_position is None:
        return "stale", []
    previous = {position: store.stock(*position) for position in operations_by_position}
    if any(is_stale(stock.event_version, event) for stock in previous.values()):
        return "stale", []

    available_changes = Counter()
    reserved_changes = Counter()
    zone_changes = Counter()
    mutations = []
    for (product_id, zone_id), quantity in operations_by_position.items():
        stock = previous[product_id, zone_id]
        updated = update_stock(stock, event, quantity)
        quantities = (updated.available_quantity, updated.reserved_quantity)
        mutations.extend([
            ("save_stock", (product_id, zone_id, *quantities, updated.order_reserved_quantity, event.version)),
            ("save_zone_stock", (zone_id, product_id, *quantities)),
        ])
        available_changes[product_id] += updated.available_quantity - stock.available_quantity
        reserved_changes[product_id] += updated.reserved_quantity - stock.reserved_quantity
        zone_changes[zone_id] += updated.occupied - stock.occupied

    for product_id, change in available_changes.items():
        product = store.get("product", product_id)
        available = (product.total_available if product else 0) + change
        reserved = (product.total_reserved if product else 0) + reserved_changes[product_id]
        mutations.append(("save_product", (product_id, available, reserved)))

    for zone_id, change in zone_changes.items():
        zone = store.get("zone", zone_id)
        capacity = zone.capacity if zone else DEFAULT_ZONE_CAPACITY
        occupied = (zone.occupied if zone else 0) + change
        if occupied > capacity:
            raise BusinessError(f"Zone {zone_id} capacity exceeded ({occupied}/{capacity})")
        mutations.append(("save_zone", (zone_id, capacity, occupied)))

    if order_mutation is not None:
        mutations.append(order_mutation)
    return "applied", mutations
