import json
from dataclasses import dataclass

from cassandra import ConsistencyLevel, DriverException
from cassandra.cluster import EXEC_PROFILE_DEFAULT, Cluster, ExecutionProfile, NoHostAvailable
from cassandra.policies import DCAwareRoundRobinPolicy, TokenAwarePolicy
from cassandra.query import BatchStatement, BatchType

from .config import CASSANDRA_HOSTS, DATACENTER, KEYSPACE
from .monitoring import CASSANDRA_WRITE_ERRORS


CASSANDRA_ERRORS = (DriverException, NoHostAvailable)
# The input partition is append-only. Later offsets always have larger CQL
# write timestamps, including after a delayed replay of a logged batch.
WRITE_EPOCH_US = 1_767_225_600_000_000


def open_cluster():
    profile = ExecutionProfile(
        load_balancing_policy=TokenAwarePolicy(DCAwareRoundRobinPolicy(local_dc=DATACENTER)),
        consistency_level=ConsistencyLevel.QUORUM,
        serial_consistency_level=ConsistencyLevel.SERIAL,
        request_timeout=4,
    )
    return Cluster(CASSANDRA_HOSTS, execution_profiles={EXEC_PROFILE_DEFAULT: profile})


@dataclass(frozen=True)
class Stock:
    available_quantity: int = 0
    reserved_quantity: int = 0
    order_reserved_quantity: int = 0
    event_version: int | None = None

    @property
    def occupied(self):
        return self.available_quantity + self.reserved_quantity


class WarehouseStore:
    def __init__(self, session):
        self.session = session
        self.statements = {
            name: session.prepare(cql)
            for name, cql in {
                "stock": """
                    SELECT * FROM inventory_by_product_zone WHERE product_id = ? AND zone_id = ?
                """,
                "stock_by_product": """
                    SELECT * FROM inventory_by_product_zone WHERE product_id = ?
                """,
                "stock_by_zone": "SELECT * FROM inventory_by_zone WHERE zone_id = ?",
                "product": "SELECT * FROM inventory_by_product WHERE product_id = ?",
                "zone": "SELECT * FROM zones WHERE zone_id = ?",
                "order": "SELECT * FROM orders_by_id WHERE order_id = ?",
                "event": "SELECT * FROM event_processing WHERE event_id = ?",
                "save_event": """
                    INSERT INTO event_processing (
                        event_id, event_type, occurred_at, schema_version, kafka_offset,
                        outcome, mutations, supplier_id, confirmed
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, false) IF NOT EXISTS
                """,
                "confirm_event": "UPDATE event_processing SET confirmed = true WHERE event_id = ?",
                "save_stock": """
                    INSERT INTO inventory_by_product_zone (
                        product_id, zone_id, available_quantity, reserved_quantity,
                        order_reserved_quantity, event_version
                    ) VALUES (?, ?, ?, ?, ?, ?) USING TIMESTAMP ?
                """,
                "save_zone_stock": """
                    INSERT INTO inventory_by_zone (
                        zone_id, product_id, available_quantity, reserved_quantity
                    ) VALUES (?, ?, ?, ?) USING TIMESTAMP ?
                """,
                "save_product": """
                    INSERT INTO inventory_by_product (product_id, total_available, total_reserved)
                    VALUES (?, ?, ?) USING TIMESTAMP ?
                """,
                "save_zone": """
                    INSERT INTO zones (zone_id, capacity, occupied)
                    VALUES (?, ?, ?) USING TIMESTAMP ?
                """,
                "save_order": """
                    INSERT INTO orders_by_id (order_id, status, items, event_version)
                    VALUES (?, ?, ?, ?) USING TIMESTAMP ?
                """,
            }.items()
        }

    def rows(self, name, *arguments):
        return self.session.execute(self.statements[name], arguments)

    def get(self, name, *arguments):
        return self.rows(name, *arguments).one()

    def stock(self, product_id, zone_id):
        row = self.get("stock", product_id, zone_id)
        if row is None:
            return Stock()
        return Stock(
            row.available_quantity, row.reserved_quantity,
            row.order_reserved_quantity, row.event_version,
        )

    def save_event(self, event, version, offset, outcome, mutations):
        arguments = (
            event.event_id, event.event_type, event.timestamp.isoformat(), version, offset,
            outcome, json.dumps(mutations), getattr(event, "supplier_id", None),
        )
        self.write(self.statements["save_event"], arguments)
        return self.get("event", event.event_id)

    def apply(self, journal):
        mutations = json.loads(journal.mutations)
        if mutations:
            batch = BatchStatement(
                batch_type=BatchType.LOGGED, consistency_level=ConsistencyLevel.QUORUM,
            )
            batch.is_idempotent = True
            timestamp = WRITE_EPOCH_US + journal.kafka_offset
            for name, arguments in mutations:
                batch.add(self.statements[name], (*arguments, timestamp))
            self.write(batch)
        self.write(self.statements["confirm_event"], (journal.event_id,))

    def write(self, statement, arguments=None):
        try:
            self.session.execute(statement, arguments)
        except CASSANDRA_ERRORS:
            CASSANDRA_WRITE_ERRORS.inc()
            raise
