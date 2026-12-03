import json
import socket

from cassandra import ConsistencyLevel
from cassandra.cluster import Cluster, ExecutionProfile, EXEC_PROFILE_DEFAULT
from cassandra.policies import DCAwareRoundRobinPolicy, FallthroughRetryPolicy, TokenAwarePolicy
from cassandra.query import BatchStatement, BatchType

from app.common import CASSANDRA_DC, CASSANDRA_HOSTS, ConnectionPending, ZONE_CAPACITY
from app.domain import Order, Stock, Total, Zone, event_id

# This logical clock orders warehouse writes by Kafka offset, including delayed batch replays.
WRITE_EPOCH_US = 1_767_225_600_000_000
OFFSETS_PER_BUCKET = 10_000
QUORUM = ConsistencyLevel.QUORUM


def cassandra_cluster():
    addresses = []
    for hostname in CASSANDRA_HOSTS:
        try:
            addresses.append(socket.gethostbyname(hostname))
        except socket.gaierror:
            continue
    if not addresses:
        raise ConnectionPending("No Cassandra contact points resolve")
    profile = ExecutionProfile(
        consistency_level=QUORUM,
        retry_policy=FallthroughRetryPolicy(),
        load_balancing_policy=TokenAwarePolicy(DCAwareRoundRobinPolicy(local_dc=CASSANDRA_DC)),
        request_timeout=5,
    )
    return Cluster(
        addresses, execution_profiles={EXEC_PROFILE_DEFAULT: profile},
        protocol_version=4, connect_timeout=4,
    )


class Warehouse:
    def __init__(self, session, write_errors):
        self.session = session
        self.write_errors = write_errors
        self.statements = {}

    def statement(self, cql):
        if cql not in self.statements:
            self.statements[cql] = self.session.prepare(cql)
        return self.statements[cql]

    def get(self, cql, params):
        return self.session.execute(self.statement(cql), params).one()

    def write(self, statement):
        try:
            return self.session.execute(statement)
        except Exception:
            self.write_errors.inc()
            raise

    def stock(self, product, zone):
        row = self.get(
            """SELECT available_quantity, reserved_quantity, order_reserved_quantity, supplier_id
               FROM warehouse.inventory_by_product_zone WHERE product_id = ? AND zone_id = ?""", (product, zone),
        )
        return Stock(*row) if row else Stock()

    def total(self, product):
        row = self.get(
            """SELECT total_available, total_reserved, last_event_us
               FROM warehouse.inventory_by_product WHERE product_id = ? LIMIT 1""", (product,),
        )
        return Total(*row) if row else Total()

    def zone(self, zone_id):
        row = self.get("SELECT capacity, occupied FROM warehouse.zones_by_id WHERE zone_id = ?", (zone_id,))
        return Zone(*row) if row else Zone(ZONE_CAPACITY)

    def order(self, order_id):
        row = self.get("SELECT status, items_json, last_event_us FROM warehouse.orders_by_id WHERE order_id = ?", (order_id,))
        return Order(row.status, json.loads(row.items_json), row.last_event_us) if row else None

    def seen_at(self, identifier):
        row = self.get("SELECT kafka_partition, kafka_offset FROM warehouse.events_by_id WHERE event_id = ?", (identifier,))
        return tuple(row) if row else None

    def existing_plan(self, partition, offset):
        row = self.get(
            """SELECT plan_json FROM warehouse.event_plans
               WHERE kafka_partition = ? AND offset_bucket = ? AND kafka_offset = ?""",
            (partition, offset // OFFSETS_PER_BUCKET, offset),
        )
        return json.loads(row.plan_json) if row else None

    def fix_plan(self, partition, offset, plan):
        statement = self.statement(
            """INSERT INTO warehouse.event_plans (kafka_partition, offset_bucket, kafka_offset, plan_json)
               VALUES (?, ?, ?, ?) IF NOT EXISTS"""
        ).bind((partition, offset // OFFSETS_PER_BUCKET, offset, json.dumps(plan, separators=(",", ":"))))
        statement.consistency_level = QUORUM
        statement.serial_consistency_level = ConsistencyLevel.SERIAL
        result = self.write(statement).one()
        return plan if result.applied else json.loads(result.plan_json)

    def apply(self, partition, offset, plan):
        event = plan["event"]
        timestamp = WRITE_EPOCH_US + offset
        batch = BatchStatement(batch_type=BatchType.LOGGED, consistency_level=QUORUM)

        def add(cql, params):
            batch.add(self.statement(cql), params)

        for stock in plan.get("stocks", ()):
            product, zone = stock["product_id"], stock["zone_id"]
            avail, reserved, supplier = stock["available"], stock["reserved"], stock["supplier_id"]
            add(
                """INSERT INTO warehouse.inventory_by_product_zone
                   (product_id, zone_id, available_quantity, reserved_quantity, order_reserved_quantity, supplier_id)
                   VALUES (?, ?, ?, ?, ?, ?) USING TIMESTAMP ?""",
                (product, zone, avail, reserved, stock["order_reserved"], supplier, timestamp),
            )
            for table in ("inventory_by_product", "inventory_by_zone"):
                add(
                    f"""INSERT INTO warehouse.{table} (product_id, zone_id, available_quantity, reserved_quantity, supplier_id)
                        VALUES (?, ?, ?, ?, ?) USING TIMESTAMP ?""",
                    (product, zone, avail, reserved, supplier, timestamp),
                )

        for product, total in plan.get("totals", {}).items():
            add(
                """UPDATE warehouse.inventory_by_product USING TIMESTAMP ?
                   SET total_available = ?, total_reserved = ?, last_event_us = ? WHERE product_id = ?""",
                (timestamp, total["available"], total["reserved"], total["last_event_us"], product),
            )

        for zone, state in plan.get("zones", {}).items():
            add(
                "INSERT INTO warehouse.zones_by_id (zone_id, capacity, occupied) VALUES (?, ?, ?) USING TIMESTAMP ?",
                (zone, state["capacity"], state["occupied"], timestamp),
            )

        order = plan.get("order")
        if order:
            add(
                """INSERT INTO warehouse.orders_by_id (order_id, status, items_json, last_event_us)
                   VALUES (?, ?, ?, ?) USING TIMESTAMP ?""",
                (order["order_id"], order["status"], json.dumps(order["items"]), order["last_event_us"], timestamp),
            )

        add(
            """INSERT INTO warehouse.events_by_id
               (event_id, event_type, event_time_us, schema_version, kafka_partition, kafka_offset, outcome,
                payload_json, supplier_id)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?) USING TIMESTAMP ?""",
            (event_id(event), event["event_type"], event["timestamp_us"], plan["schema_version"], partition,
             offset, plan["outcome"], json.dumps(event), plan["supplier_id"], timestamp),
        )
        self.write(batch)
