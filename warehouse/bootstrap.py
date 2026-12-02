from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from .avro import SchemaRegistry
from .config import DLQ, KAFKA, MAX_DLQ_BYTES, MAX_EVENT_BYTES, TOPIC


def main():
    admin = AdminClient({"bootstrap.servers": KAFKA})
    topics = [
        NewTopic(name, num_partitions=1, replication_factor=1, config={"max.message.bytes": str(limit)})
        for name, limit in ((TOPIC, MAX_EVENT_BYTES), (DLQ, MAX_DLQ_BYTES))
    ]
    for name, future in admin.create_topics(topics, request_timeout=15).items():
        try:
            future.result()
        except KafkaException as exc:
            if exc.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
        metadata = admin.list_topics(topic=name, timeout=5).topics[name]
        if metadata.error or len(metadata.partitions) != 1:
            raise RuntimeError(f"{name} must have exactly one partition")

    registry = SchemaRegistry()
    try:
        registry.provision()
    finally:
        registry.close()


if __name__ == "__main__":
    main()
