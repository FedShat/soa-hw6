from confluent_kafka import Consumer, KafkaException, Producer

from .config import GROUP, KAFKA, MAX_DLQ_BYTES


def group_client():
    return Consumer({
        "bootstrap.servers": KAFKA,
        "group.id": GROUP,
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "auto.offset.reset": "earliest",
    })


def producer_client(message_max_bytes=MAX_DLQ_BYTES):
    return Producer({
        "bootstrap.servers": KAFKA,
        "enable.idempotence": True,
        "delivery.timeout.ms": 5000,
        "message.max.bytes": message_max_bytes,
    })


def publish(producer, topic, key, value):
    deliveries = []
    producer.produce(topic, key=key, value=value, on_delivery=lambda error, msg: deliveries.append((error, msg)))
    producer.flush(6)
    if not deliveries:
        raise TimeoutError("Kafka delivery was not acknowledged")
    error, message = deliveries[0]
    if error is not None:
        raise KafkaException(error)
    return message
