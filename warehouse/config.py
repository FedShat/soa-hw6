import os
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
TOPIC = "warehouse-events"
DLQ = "warehouse-events-dlq"
GROUP = "warehouse-state-consumer"
SUBJECT = f"{TOPIC}-value"
KEYSPACE = "warehouse"
DATACENTER = "warehouse_dc"
MAX_EVENT_BYTES = 256 * 1024
MAX_DLQ_BYTES = 8 * 1024 * 1024

KAFKA = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
REGISTRY = os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081")
CASSANDRA_HOSTS = os.getenv("CASSANDRA_HOSTS", "localhost").split(",")
DEFAULT_ZONE_CAPACITY = int(os.getenv("DEFAULT_ZONE_CAPACITY", "1000000"))
