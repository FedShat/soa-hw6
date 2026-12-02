import base64
import json
import logging
from datetime import datetime, timezone
from threading import Event

from confluent_kafka import KafkaException
from pydantic import ValidationError

from .avro import InvalidWireEvent, RegistryUnavailable, SchemaRegistry
from .cassandra import CASSANDRA_ERRORS, WarehouseStore, open_cluster
from .config import DLQ, KEYSPACE, TOPIC
from .events import BusinessError, validate
from .kafka import group_client, producer_client, publish
from .monitoring import EVENT_DURATION, EVENTS_PROCESSED
from .state import plan_event


LOGGER = logging.getLogger("uvicorn.error").getChild("warehouse")
RETRYABLE_ERRORS = (*CASSANDRA_ERRORS, KafkaException, RegistryUnavailable, TimeoutError, BufferError)


def base64_value(value):
    return base64.b64encode(value).decode("ascii") if value is not None else None


class Worker:
    def __init__(self):
        self.stop = Event()
        self.assigned = Event()
        self.store = None

    def run(self):
        registry = SchemaRegistry()
        producer = producer_client()
        try:
            while not self.stop.is_set():
                try:
                    with open_cluster() as cluster:
                        self.store = WarehouseStore(cluster.connect(KEYSPACE))
                        while not self.stop.is_set():
                            try:
                                self.consume(registry, producer)
                            except RETRYABLE_ERRORS as exc:
                                LOGGER.warning("Retrying Kafka consumption from committed offset: %s", exc)
                                self.stop.wait(2)
                except CASSANDRA_ERRORS as exc:
                    LOGGER.warning("Waiting for Cassandra: %s", exc)
                    self.stop.wait(2)
                finally:
                    self.store = None
        finally:
            registry.close()

    def consume(self, registry, producer):
        consumer = group_client()

        def assigned(_, partitions):
            if partitions:
                self.assigned.set()

        def revoked(_, partitions):
            self.assigned.clear()

        try:
            consumer.subscribe([TOPIC], on_assign=assigned, on_revoke=revoked, on_lost=revoked)
            while not self.stop.is_set():
                message = consumer.poll(0.5)
                if message is None:
                    continue
                if message.error() is not None:
                    raise KafkaException(message.error())
                if message.partition() != 0:
                    raise KafkaException("warehouse-events must have exactly one partition")

                self.handle(message, registry, producer)
                committed = consumer.commit(message=message, asynchronous=False)
                for partition in committed:
                    if partition.error is not None:
                        raise KafkaException(partition.error)
        finally:
            self.assigned.clear()
            consumer.close()

    def handle(self, message, registry, producer):
        original = None
        with EVENT_DURATION.time():
            try:
                version, original = registry.decode(message.value())
                event = validate(version, original)
                outcome = self.process(event, version, message.offset())
            except InvalidWireEvent as exc:
                outcome = self.dead_letter(message, producer, original, "INVALID_AVRO", str(exc))
            except ValidationError as exc:
                reason = "; ".join(
                    f"{'.'.join(map(str, failure['loc']))}: {failure['msg']}"
                    for failure in exc.errors()
                )
                outcome = self.dead_letter(message, producer, original, "VALIDATION_ERROR", reason)
            except BusinessError as exc:
                outcome = self.dead_letter(message, producer, original, "BUSINESS_RULE_VIOLATION", str(exc))

        event_fields = original or {}
        LOGGER.info(
            "event_id=%s event_type=%s partition=%s offset=%s outcome=%s",
            event_fields.get("event_id"), event_fields.get("event_type"),
            message.partition(), message.offset(), outcome,
        )

    def process(self, event, version, offset):
        journal = self.store.get("event", event.event_id)
        if journal is None:
            outcome, mutations = plan_event(self.store, event)
            journal = self.store.save_event(event, version, offset, outcome, mutations)
        if journal.confirmed:
            return "duplicate"

        self.store.apply(journal)
        if journal.outcome == "applied":
            EVENTS_PROCESSED.labels(journal.event_type).inc()
        return journal.outcome

    @staticmethod
    def dead_letter(message, producer, original, code, reason):
        metadata = {
            "topic": message.topic(),
            "partition": message.partition(),
            "offset": message.offset(),
        }
        record = {
            "original_event": original,
            "original_kafka_record": {
                "key_base64": base64_value(message.key()),
                "value_base64": base64_value(message.value()),
                "headers": [
                    {"name": name, "value_base64": base64_value(value)}
                    for name, value in (message.headers() or [])
                ],
                "timestamp_ms": message.timestamp()[1],
            },
            "error_code": code,
            "error_reason": reason,
            "failed_at": datetime.now(timezone.utc).isoformat(),
            "kafka_metadata": metadata,
        }
        key = f"{message.topic()}:{message.partition()}:{message.offset()}".encode()
        publish(producer, DLQ, key, json.dumps(record, ensure_ascii=False).encode())
        return "dlq"
