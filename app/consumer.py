import base64
import logging
import signal
from datetime import datetime, timezone
from threading import Event, Thread

from cassandra import OperationTimedOut, RequestExecutionException
from cassandra.cluster import NoHostAvailable
from cassandra.connection import ConnectionException
from cassandra.query import SimpleStatement
from confluent_kafka import KafkaException

from app.common import (
    ConnectionPending, DLQ_TOPIC, EventError, TOPIC, configure_logging,
    json_bytes, kafka_admin, kafka_consumer, kafka_producer, send,
)
from app.db import QUORUM, Warehouse, cassandra_cluster
from app.domain import build_plan, event_id
from app.monitoring import DURATION, EVENTS_PROCESSED, READY, WRITE_ERRORS, metrics_server
from app.registry import EventCodec

LOG = logging.getLogger(__name__)
TRANSIENT = (
    ConnectionPending, KafkaException, BufferError, NoHostAvailable,
    ConnectionException, OperationTimedOut, RequestExecutionException,
)


def b64(data):
    return None if data is None else base64.b64encode(data).decode()


def publish_dlq(producer, message, event, failure):
    entry = {
        "original_event": event,
        "raw_value_base64": b64(message.value()),
        "error_reason": str(failure),
        "error_code": failure.code,
        "failed_at": datetime.now(timezone.utc).isoformat(),
        "kafka_metadata": {
            "topic": message.topic(),
            "partition": message.partition(),
            "offset": message.offset(),
            "timestamp_ms": message.timestamp()[1],
            "key_base64": b64(message.key()),
            "headers": [{"key": key, "value_base64": b64(value)} for key, value in (message.headers() or [])],
        },
    }
    key = f"{message.topic()}:{message.partition()}:{message.offset()}"
    send(producer, DLQ_TOPIC, key=key.encode(), value=json_bytes(entry))


def plan_for(store, event, version, partition, offset):
    identifier = event_id(event)
    plan = store.existing_plan(partition, offset)
    if plan is not None:
        return plan
    seen_at = store.seen_at(identifier)
    if seen_at is not None:
        if seen_at != (partition, offset):
            return None
        # An earlier owner wrote this offset while the new owner was reading.
        plan = store.existing_plan(partition, offset)
        if plan is None:
            raise ConnectionPending(f"Write plan for {partition}:{offset} is temporarily unavailable")
        return plan
    try:
        candidate = build_plan(store, event, version)
    except EventError:
        plan = store.existing_plan(partition, offset)
        if plan is None:
            raise
        return plan
    return store.fix_plan(partition, offset, candidate)


def process(message, codec, store, producer):
    event = None
    partition, offset = message.partition(), message.offset()
    try:
        event, version = codec.decode(message.value())
        plan = plan_for(store, event, version, partition, offset)
    except EventError as exc:
        publish_dlq(producer, message, event, exc)
        LOG.warning("DLQ partition=%s offset=%s code=%s reason=%s", partition, offset, exc.code, exc)
        return event or {}, "dlq"
    if plan is None:
        return event, "duplicate"
    # A timed-out batch may expose the audit row first. Replay the saved absolute
    # mutations at the same timestamp before committing this particular offset.
    store.apply(partition, offset, plan)
    return event, plan["outcome"]


def consume(client, codec, store, producer, stopping):
    while not stopping.is_set():
        message = client.poll(0.8)
        if message is None:
            continue
        if message.error() is not None:
            raise KafkaException(message.error())
        with DURATION.time():
            event, outcome = process(message, codec, store, producer)
            for committed in client.commit(message=message, asynchronous=False):
                if committed.error is not None:
                    raise KafkaException(committed.error)
        if outcome == "applied":
            EVENTS_PROCESSED.labels(event["event_type"]).inc()
        LOG.info("event_id=%s event_type=%s partition=%s offset=%s outcome=%s",
                 event.get("event_id"), event.get("event_type"), message.partition(), message.offset(), outcome)


class Readiness:
    def __init__(self, stopping):
        self.stopping = stopping
        self.session = None
        self.assigned = Event()
        self.admin = kafka_admin()
        self.status = {"kafka": False, "cassandra": False}

    def on_assign(self, _consumer, partitions):
        if partitions:
            self.assigned.set()

    def on_revoke(self, _consumer, _partitions):
        self.assigned.clear()

    def get(self):
        return self.status

    def refresh(self):
        check = SimpleStatement(
            "SELECT zone_id FROM warehouse.zones_by_id WHERE zone_id = '__health__'",
            consistency_level=QUORUM,
        )
        while not self.stopping.is_set():
            kafka_ok = False
            cassandra_ok = False
            try:
                topic = self.admin.list_topics(TOPIC, timeout=1).topics.get(TOPIC)
                kafka_ok = (
                    self.assigned.is_set() and topic is not None and topic.error is None
                    and bool(topic.partitions) and all(p.leader >= 0 for p in topic.partitions.values())
                )
            except KafkaException:
                pass
            session = self.session
            if session is not None:
                try:
                    session.execute(check, timeout=1.5)
                    cassandra_ok = True
                except (*TRANSIENT, RuntimeError):
                    pass
            self.status = {"kafka": kafka_ok, "cassandra": cassandra_ok}
            READY.set(int(kafka_ok and cassandra_ok))
            self.stopping.wait(1)


def run(stopping, readiness):
    # Keep the driver and its live connections while rejoining the Kafka group on a failed offset.
    while not stopping.is_set():
        try:
            with cassandra_cluster() as cluster:
                session = cluster.connect()
                store = Warehouse(session, WRITE_ERRORS)
                readiness.session = session
                codec = EventCodec()
                producer = kafka_producer()
                while not stopping.is_set():
                    client = kafka_consumer()
                    try:
                        client.subscribe([TOPIC], on_assign=readiness.on_assign,
                                         on_revoke=readiness.on_revoke, on_lost=readiness.on_revoke)
                        LOG.info("Consuming %s with manual offset commits", TOPIC)
                        consume(client, codec, store, producer, stopping)
                    except TRANSIENT as exc:
                        LOG.warning("Processing interrupted, resuming from committed offset: %s", exc)
                    finally:
                        readiness.assigned.clear()
                        client.close()
                    stopping.wait(2)
        except TRANSIENT as exc:
            LOG.warning("Consumer connections unavailable: %s", exc)
            stopping.wait(2)
        finally:
            readiness.session = None


def main():
    configure_logging()
    stopping = Event()
    signal.signal(signal.SIGINT, lambda *_: stopping.set())
    signal.signal(signal.SIGTERM, lambda *_: stopping.set())
    readiness = Readiness(stopping)
    Thread(target=readiness.refresh, daemon=True).start()
    with metrics_server(8001, stopping, health=readiness.get) as server:
        Thread(target=server.serve_forever, daemon=True).start()
        try:
            run(stopping, readiness)
        finally:
            server.shutdown()


if __name__ == "__main__":
    main()
