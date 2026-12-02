from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Annotated
from uuid import uuid4

from confluent_kafka import KafkaException
from fastapi import Body, FastAPI, HTTPException, Query, Request, status

from .avro import SchemaRegistry, encode
from .config import MAX_EVENT_BYTES, TOPIC
from .kafka import producer_client, publish


@asynccontextmanager
async def lifespan(app):
    registry = SchemaRegistry()
    try:
        app.state.schema_ids = registry.schema_ids()
    finally:
        registry.close()
    app.state.producer = producer_client(MAX_EVENT_BYTES)
    yield


app = FastAPI(title="Warehouse WMS", lifespan=lifespan)


@app.post("/events", status_code=status.HTTP_202_ACCEPTED)
def create_event(
    request: Request,
    payload: Annotated[dict, Body()],
    schema_version: Annotated[int, Query(ge=1, le=2)] = 2,
):
    event = {
        "event_id": str(uuid4()),
        "timestamp": datetime.now(timezone.utc).isoformat(),
    } | payload
    schema_id = request.app.state.schema_ids[schema_version]
    try:
        data = encode(schema_version, schema_id, event)
        key = event["event_id"].encode()
    except (ValueError, TypeError, OverflowError) as exc:
        raise HTTPException(422, detail=f"Invalid Avro payload: {exc}") from exc
    # Reserve room for the key and Kafka batch framing.
    if len(key) + len(data) > MAX_EVENT_BYTES - 1024:
        raise HTTPException(413, detail="Event is too large")
    try:
        sent = publish(request.app.state.producer, TOPIC, key, data)
    except (KafkaException, TimeoutError, BufferError) as exc:
        raise HTTPException(503, detail="Kafka did not acknowledge the event") from exc
    return {
        "event_id": event["event_id"],
        "schema_version": schema_version,
        "partition": sent.partition(),
        "offset": sent.offset(),
    }
