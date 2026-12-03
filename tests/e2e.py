import base64
import json
import sys
import time
from contextlib import closing
from urllib.error import URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from uuid import UUID, uuid4

from cassandra import ConsistencyLevel, ReadTimeout, Unavailable
from cassandra.query import SimpleStatement
from confluent_kafka import KafkaException, TopicPartition

from app.common import DLQ_TOPIC, TOPIC, kafka_consumer
from app.db import WRITE_EPOCH_US, Warehouse, cassandra_cluster
from app.domain import build_plan
from app.monitoring import WRITE_ERRORS
from app.registry import EventCodec, SUBJECT, registry_request

WMS = "http://wms:8080"
CONSUMER = "http://consumer:8001"
PROMETHEUS = "http://prometheus:9090"


def http(url, payload=None, headers=None):
    body = None if payload is None else json.dumps(payload).encode()
    request = Request(url, data=body, headers={"Content-Type": "application/json", **(headers or {})})
    with urlopen(request, timeout=8) as response:
        return response.read()


def eventually(check, description, seconds=60):
    deadline = time.monotonic() + seconds
    last_error = None
    while time.monotonic() < deadline:
        try:
            result = check()
            if result:
                return result
        except (KafkaException, URLError, TimeoutError) as exc:
            last_error = exc
        time.sleep(0.5)
    raise AssertionError(f"Timed out waiting for {description}. Last error: {last_error}")


def publish(kind, **fields):
    return json.loads(http(f"{WMS}/events", {"event_type": kind, **fields}))


def wait_commit(receipt):
    with closing(kafka_consumer()) as client:
        partition = TopicPartition(TOPIC, receipt["partition"])
        eventually(lambda: client.committed([partition], timeout=3)[0].offset > receipt["offset"],
                   f"commit after {receipt['offset']}")


def submit(kind, **fields):
    receipt = publish(kind, **fields)
    wait_commit(receipt)
    return receipt


def stock(session, product, zone, available, reserved=0):
    wanted = (available, reserved)
    for table in ("inventory_by_product_zone", "inventory_by_product", "inventory_by_zone"):
        row = session.execute(
            f"""SELECT available_quantity, reserved_quantity FROM warehouse.{table}
                WHERE product_id = %s AND zone_id = %s""", (product, zone),
        ).one()
        assert row == wanted, (table, row, wanted)


def total(session, product, available, reserved):
    rows = session.execute(
        "SELECT total_available, total_reserved FROM warehouse.inventory_by_product WHERE product_id = %s",
        (product,),
    ).all()
    assert rows and set(rows) == {(available, reserved)}, rows


def audit(session, receipt):
    return session.execute("SELECT * FROM warehouse.events_by_id WHERE event_id = %s",
                           (UUID(receipt["event_id"]),)).one()


def functional(session, run):
    eventually(lambda: http(f"{CONSUMER}/health"), "consumer readiness")
    a, b = f"{run}-A", f"{run}-B"
    product, second, order_id = (f"{run}-{suffix}" for suffix in ("basic", "second", "order"))
    submit("PRODUCT_RECEIVED", product_id=product, zone_id=a, quantity=100)
    stock(session, product, a, 100)
    total(session, product, 100, 0)
    submit("PRODUCT_RESERVED", product_id=product, zone_id=a, quantity=30)
    stock(session, product, a, 70, 30)
    submit("PRODUCT_MOVED", product_id=product, from_zone_id=a, to_zone_id=b, quantity=20)
    stock(session, product, a, 50, 30)
    stock(session, product, b, 20)
    submit("PRODUCT_SHIPPED", product_id=product, zone_id=a, quantity=10)
    stock(session, product, a, 40, 30)

    submit("PRODUCT_RECEIVED", product_id=second, zone_id=b, quantity=20)
    submit("ORDER_CREATED", order_id=order_id, items=[
        {"product_id": product, "zone_id": a, "quantity": 15},
        {"product_id": second, "zone_id": b, "quantity": 3},
    ])
    stock(session, product, a, 25, 45)
    stock(session, second, b, 17, 3)
    query = "SELECT status FROM warehouse.orders_by_id WHERE order_id = %s"
    assert session.execute(query, (order_id,)).one().status == "CREATED"
    submit("ORDER_COMPLETED", order_id=order_id)
    stock(session, product, a, 25, 30)
    stock(session, second, b, 17)
    assert session.execute(query, (order_id,)).one().status == "COMPLETED"
    submit("PRODUCT_RELEASED", product_id=product, zone_id=a, quantity=30)
    stock(session, product, a, 55)
    submit("INVENTORY_COUNTED", product_id=product, zone_id=b, counted_quantity=0)
    stock(session, product, b, 0)
    total(session, product, 55, 0)
    print("1. All eight event types, multi-SKU orders and persisted stock")

    product = f"{run}-dedup"
    event = dict(product_id=product, zone_id=a, quantity=50, event_id=str(uuid4()), timestamp_us=time.time_ns() // 1000)
    first = submit("PRODUCT_RECEIVED", **event)
    dup = submit("PRODUCT_RECEIVED", **event)
    stock(session, product, a, 50)
    assert first["offset"] < dup["offset"] and audit(session, first).kafka_offset == first["offset"]
    print("2. Identical event_id delivered at multiple offsets updates stock once")

    product = f"{run}-views"
    submit("PRODUCT_RECEIVED", product_id=product, zone_id=a, quantity=100)
    stock(session, product, a, 100)
    total(session, product, 100, 0)
    print("3. All three Cassandra projections and aggregate agree")

    product = f"{run}-stale"
    submit("PRODUCT_RECEIVED", product_id=product, zone_id=a, quantity=100, timestamp="2026-04-01T12:00:00Z")
    submit("PRODUCT_SHIPPED", product_id=product, zone_id=a, quantity=20, timestamp="2026-04-01T12:05:00Z")
    late = submit("PRODUCT_RECEIVED", product_id=product, zone_id=a, quantity=50, timestamp="2026-04-01T12:02:00Z")
    stock(session, product, a, 80)
    assert audit(session, late).outcome == "stale"
    print("4. Out-of-order receipt is ignored")

    product = f"{run}-dlq"
    with closing(kafka_consumer(group=f"{run}-dlq")) as client:
        position = TopicPartition(DLQ_TOPIC, 0)
        _, position.offset = client.get_watermark_offsets(position, timeout=4)
        client.assign([position])
        invalid = submit("PRODUCT_SHIPPED", product_id=product, zone_id=a, quantity=-5)
        record = eventually(lambda: client.poll(0.5), "DLQ record")
        assert record.error() is None, record.error()
        failure = json.loads(record.value())
        assert failure["original_event"]["event_id"] == invalid["event_id"]
        assert failure["original_event"]["quantity"] == -5
        assert failure["error_code"] == "VALIDATION_ERROR" and "-5" in failure["error_reason"]
        assert failure["kafka_metadata"]["offset"] == invalid["offset"]
    submit("PRODUCT_RECEIVED", product_id=product, zone_id=a, quantity=7)
    stock(session, product, a, 7)
    print("5. DLQ contains source event and context, followed by successful processing")

    for version, supplier in ((1, None), (2, "SUP-001"), (1, None)):
        product = f"{run}-avro-{uuid4().hex[:6]}"
        options = {} if version == 1 else {"supplier_id": supplier}
        receipt = submit("PRODUCT_RECEIVED", product_id=product, zone_id=a, quantity=12, schema_version=version, **options)
        assert audit(session, receipt).schema_version == version
        assert audit(session, receipt).supplier_id == supplier
        row = session.execute(
            "SELECT supplier_id FROM warehouse.inventory_by_product_zone WHERE product_id = %s AND zone_id = %s",
            (product, a),
        ).one()
        assert row.supplier_id == supplier
    assert registry_request("GET", f"/subjects/{SUBJECT}/versions")[:2] == [1, 2]
    assert registry_request("GET", f"/config/{SUBJECT}")["compatibilityLevel"] == "BACKWARD"
    print("8. Mixed Avro V1/V2 traffic and nullable supplier")


def seed_failover(session, run):
    submit("PRODUCT_RECEIVED", product_id=f"{run}-failover", zone_id=f"{run}-A", quantity=200)
    stock(session, f"{run}-failover", f"{run}-A", 200)


def failover(session, run):
    product, zone = f"{run}-failover", f"{run}-A"
    submit("PRODUCT_SHIPPED", product_id=product, zone_id=zone, quantity=50)
    stock(session, product, zone, 150)
    query = """SELECT available_quantity FROM warehouse.inventory_by_product_zone
               WHERE product_id = %s AND zone_id = %s"""
    for level in (ConsistencyLevel.ONE, ConsistencyLevel.QUORUM):
        row = session.execute(SimpleStatement(query, consistency_level=level), (product, zone)).one()
        print(f"6. {ConsistencyLevel.value_to_name[level]} with one node down: {row.available_quantity}")
    try:
        session.execute(SimpleStatement(query, consistency_level=ConsistencyLevel.ALL), (product, zone))
    except (Unavailable, ReadTimeout) as error:
        print(f"6. ALL with one node down: {type(error).__name__}")
    else:
        raise AssertionError("ALL must require the third node")
    assert all(json.loads(http(f"{CONSUMER}/health")).values())


def stage_partial_batch(session, run):
    product, zone = f"{run}-replay", f"{run}-A"
    kind = "PRODUCT_RECEIVED"
    fields = {"event_id": str(uuid4()), "product_id": product, "zone_id": zone, "quantity": 13}
    receipt = publish(kind, **fields)
    codec = EventCodec()
    event, version = codec.decode(codec.encode({"event_type": kind, "timestamp_us": receipt["timestamp_us"], **fields}, 2))
    partition, offset = receipt["partition"], receipt["offset"]
    store = Warehouse(session, WRITE_ERRORS)
    store.fix_plan(partition, offset, build_plan(store, event, version))
    # Reproduce one visible mutation of a logged batch with the Kafka offset still uncommitted.
    session.execute(
        """INSERT INTO warehouse.events_by_id (event_id, kafka_partition, kafka_offset)
           VALUES (%s, %s, %s) USING TIMESTAMP %s""",
        (UUID(event["event_id"]), partition, offset, WRITE_EPOCH_US + offset),
    )
    assert store.stock(product, zone).available == 0


def replay(session, run):
    eventually(lambda: http(f"{CONSUMER}/health"), "consumer restart")
    finish = submit("PRODUCT_RECEIVED", product_id=f"{run}-replay", zone_id=f"{run}-A", quantity=2)
    assert finish["offset"] >= 1
    stock(session, f"{run}-replay", f"{run}-A", 15)
    total(session, f"{run}-replay", 15, 0)
    print("Replay. Saved mutations repair a partial batch even when the audit row is already visible")


def prometheus(query):
    response = json.loads(http(f"{PROMETHEUS}/api/v1/query?" + urlencode({"query": query})))
    return [float(sample["value"][1]) for sample in response["data"]["result"]]


def publish_backlog(run):
    product, zone = f"{run}-lag", f"{run}-A"
    for _ in range(2):
        for kind, units in (("PRODUCT_RECEIVED", 20), ("PRODUCT_RESERVED", 3), ("PRODUCT_RELEASED", 3),
                            ("PRODUCT_SHIPPED", 2), ("PRODUCT_RECEIVED", 1)):
            publish(kind, product_id=product, zone_id=zone, quantity=units)


def alert():
    eventually(lambda: max(prometheus('consumer_lag{job="warehouse-lag"}'), default=0) >= 10, "lag >= 10")
    eventually(lambda: prometheus('ALERTS{alertname="WarehouseConsumerLagHigh",alertstate="firing"}'),
               "firing WarehouseConsumerLagHigh")
    print("7. Exporter reports lag >= 10 and Prometheus fires alert with consumer stopped")


def metrics(session, run):
    eventually(lambda: http(f"{CONSUMER}/health"), "restarted consumer")
    eventually(lambda: prometheus('consumer_lag{job="warehouse-lag"}') == [0], "backlog fully committed")
    eventually(lambda: not prometheus('ALERTS{alertname="WarehouseConsumerLagHigh",alertstate="firing"}'),
               "resolved lag alert")
    eventually(lambda: max(prometheus('sum(events_processed_total{job="warehouse-consumer"})'), default=0) >= 10,
               "10 processed events after restart")
    payload = http(f"{CONSUMER}/metrics").decode()
    for metric in ("events_processed_total", "event_processing_duration_seconds_bucket",
                   "cassandra_write_errors_total", "consumer_lag"):
        assert f"\n{metric}" in payload, metric
    stock(session, f"{run}-lag", f"{run}-A", 38)
    auth = "Basic " + base64.b64encode(b"admin:warehouse").decode()
    dashboard = json.loads(http("http://grafana:3000/api/dashboards/uid/smart-warehouse", headers={"Authorization": auth}))
    assert len(dashboard["dashboard"]["panels"]) >= 3
    print("7. Lag falls to zero, alert resolves, metrics and provisioned Grafana dashboard are present")


if __name__ == "__main__":
    command, run_id = sys.argv[1:]
    if command == "alert":
        alert()
    elif command == "publish_backlog":
        publish_backlog(run_id)
    else:
        operations = {
            "functional": functional, "seed_failover": seed_failover, "failover": failover,
            "stage_partial_batch": stage_partial_batch, "replay": replay, "metrics": metrics,
        }
        with cassandra_cluster() as cluster:
            operations[command](cluster.connect(), run_id)
