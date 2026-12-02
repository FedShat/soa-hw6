from contextlib import asynccontextmanager

from confluent_kafka import OFFSET_INVALID, KafkaException, TopicPartition
from fastapi import FastAPI, Request, Response
from prometheus_client import CONTENT_TYPE_LATEST, CollectorRegistry, Counter, Histogram, generate_latest
from prometheus_client.core import GaugeMetricFamily

from .config import TOPIC
from .events import EVENT_TYPES
from .kafka import group_client


EVENTS_PROCESSED = Counter("events_processed_total", "Events applied to warehouse state", ("event_type",))
for event_type in EVENT_TYPES:
    EVENTS_PROCESSED.labels(event_type)
EVENT_DURATION = Histogram("event_processing_duration_seconds", "Duration per handling attempt")
CASSANDRA_WRITE_ERRORS = Counter("cassandra_write_errors_total", "Failed Cassandra write requests")


class KafkaProbe:
    def __init__(self):
        # This client reads offsets without subscribing or joining the group.
        self.client = group_client()
        self.registry = CollectorRegistry()
        self.registry.register(self)

    def close(self):
        self.client.close()

    def partitions(self):
        topic = self.client.list_topics(topic=TOPIC, timeout=1).topics[TOPIC]
        if topic.error is not None:
            raise KafkaException(topic.error)
        for partition in topic.partitions.values():
            if partition.error is not None:
                raise KafkaException(partition.error)
        return [TopicPartition(TOPIC, index) for index in sorted(topic.partitions)]

    def collect(self):
        metric = GaugeMetricFamily(
            "consumer_lag", "Kafka head minus committed consumer-group offset", labels=["partition"]
        )
        try:
            committed_offsets = self.client.committed(self.partitions(), timeout=1)
            for committed in committed_offsets:
                if committed.error is not None:
                    raise KafkaException(committed.error)
                low, high = self.client.get_watermark_offsets(committed, timeout=1)
                offset = low if committed.offset == OFFSET_INVALID else committed.offset
                metric.add_metric([str(committed.partition)], max(0, high - offset))
        except KafkaException:
            return

        yield metric


def metrics_response(registry, prefix=b""):
    return Response(prefix + generate_latest(registry), headers={"Content-Type": CONTENT_TYPE_LATEST})


@asynccontextmanager
async def exporter_lifespan(app):
    app.state.kafka_probe = KafkaProbe()
    try:
        yield
    finally:
        app.state.kafka_probe.close()


app = FastAPI(title="Warehouse Kafka Lag Exporter", lifespan=exporter_lifespan)


@app.get("/metrics", include_in_schema=False)
def metrics(request: Request):
    return metrics_response(request.app.state.kafka_probe.registry)
