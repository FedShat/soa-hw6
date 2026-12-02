import json
from contextlib import asynccontextmanager
from threading import Thread

from confluent_kafka import KafkaException
from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse
from prometheus_client import generate_latest

from .cassandra import CASSANDRA_ERRORS, WarehouseStore
from .monitoring import KafkaProbe, metrics_response
from .worker import Worker


@asynccontextmanager
async def lifespan(app):
    worker = Worker()
    thread = Thread(target=worker.run, name="warehouse-consumer", daemon=True)
    app.state.worker = worker
    app.state.kafka_probe = KafkaProbe()
    thread.start()
    try:
        yield
    finally:
        worker.stop.set()
        thread.join(timeout=20)
        app.state.kafka_probe.close()


app = FastAPI(title="Warehouse State", lifespan=lifespan)


def store(request: Request):
    current_store = request.app.state.worker.store
    if current_store is None:
        raise HTTPException(503, detail="Cassandra is not available")
    return current_store


async def unavailable(request, exc):
    return JSONResponse(status_code=503, content={"detail": "Cassandra is not available"})


for error in CASSANDRA_ERRORS:
    app.add_exception_handler(error, unavailable)


@app.get("/health")
def health(request: Request):
    worker = request.app.state.worker
    kafka_ready = worker.assigned.is_set()
    current_store = worker.store
    cassandra_ready = current_store is not None
    if kafka_ready:
        try:
            request.app.state.kafka_probe.partitions()
        except KafkaException:
            kafka_ready = False
    if cassandra_ready:
        try:
            current_store.get("event", "_health_probe")
        except CASSANDRA_ERRORS:
            cassandra_ready = False
    ready = kafka_ready and cassandra_ready
    return JSONResponse(
        {"status": "ok" if ready else "unavailable", "kafka": kafka_ready, "cassandra": cassandra_ready},
        status_code=200 if ready else 503,
    )


@app.get("/metrics", include_in_schema=False)
def metrics(request: Request):
    return metrics_response(request.app.state.kafka_probe.registry, prefix=generate_latest())


def required(row, detail):
    if row is None:
        raise HTTPException(404, detail=detail)
    return row


def position(row):
    return {
        "product_id": row.product_id,
        "zone_id": row.zone_id,
        "available_quantity": row.available_quantity,
        "reserved_quantity": row.reserved_quantity,
    }


@app.get("/inventory/products/{product_id}/zones/{zone_id}")
def product_in_zone(product_id: str, zone_id: str, db: WarehouseStore = Depends(store)):
    return position(required(db.get("stock", product_id, zone_id), "Inventory position not found"))


@app.get("/inventory/products/{product_id}")
def product_inventory(product_id: str, db: WarehouseStore = Depends(store)):
    summary = required(db.get("product", product_id), "Product not found")
    return {
        **summary._asdict(),
        "zones": [position(row) for row in db.rows("stock_by_product", product_id)],
    }


@app.get("/inventory/zones/{zone_id}")
def zone_inventory(zone_id: str, db: WarehouseStore = Depends(store)):
    zone = required(db.get("zone", zone_id), "Zone not found")
    return {
        **zone._asdict(),
        "products": [position(row) for row in db.rows("stock_by_zone", zone_id)],
    }


@app.get("/orders/{order_id}")
def order_status(order_id: str, db: WarehouseStore = Depends(store)):
    order = required(db.get("order", order_id), "Order not found")
    return {"order_id": order.order_id, "status": order.status, "items": json.loads(order.items)}


@app.get("/events/{event_id}")
def event_status(event_id: str, db: WarehouseStore = Depends(store)):
    event = required(db.get("event", event_id), "Event not found in Cassandra")
    return {
        "event_id": event.event_id,
        "event_type": event.event_type,
        "timestamp": event.occurred_at,
        "schema_version": event.schema_version,
        "supplier_id": event.supplier_id,
        "offset": event.kafka_offset,
        "outcome": event.outcome if event.confirmed else "pending",
    }
